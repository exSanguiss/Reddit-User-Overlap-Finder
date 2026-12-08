#!/usr/bin/env python3
"""
Reddit Overlap Finder
=====================
Find Reddit users who posted or commented in EVERY subreddit you enter, using the
public Arctic Shift archive. No installs, no API keys: Python 3.8+ standard library only.

    python reddit_overlap.py            (opens http://127.0.0.1:8765 in your browser)

How it is fast
  * Authors of a subreddit come from Arctic Shift's *aggregate* endpoint: one request
    returns every author with a count (no paging through 100 records at a time).
  * The smallest subreddit is scanned first; every other subreddit is then checked with
    ONE lookup per candidate author (all subreddits at once).
  * Requests run in parallel with automatic back-off on rate limits.
  * Completed months are cached in a local SQLite file, so repeat searches are near-instant.

It finds public post/comment authors, not silent subscribers (Reddit does not publish those).
"""
import csv
import io
import json
import os
import re
import socket
import sqlite3
import ssl
import sys
import threading
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
import zlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

APP_NAME = "Reddit Overlap Finder"
VERSION = "1.0"
BASE_URL = os.environ.get("ARCTIC_SHIFT_BASE", "https://arctic-shift.photon-reddit.com").rstrip("/")
APP_DIR = Path(__file__).resolve().parent
CACHE_PATH = Path(os.environ.get("OVERLAP_CACHE", APP_DIR / "cache" / "overlap_cache.sqlite3"))
USER_AGENT = f"RedditOverlapFinder/{VERSION} (public archive research tool)"
SLEEP_SCALE = float(os.environ.get("OVERLAP_SLEEP_SCALE", "1"))  # tests set this low

MAX_SUBREDDITS = 8
LOOKUP_MAX_CANDIDATES = 5000   # above this many candidates, scan the next subreddit instead of looking up
START_WORKERS = 6              # starting parallelism; adapts between 1 and MAX_WORKERS
MAX_WORKERS = 12
UTC = timezone.utc
IGNORED_AUTHORS = {"[deleted]", "automoderator"}
SUB_RE = re.compile(r"^[A-Za-z0-9_]{2,21}$")


# --------------------------------------------------------------------------- errors
class ApiError(RuntimeError):
    pass


class ApiTimeout(ApiError):
    """The archive timed out on this query even after retries (query too heavy)."""


class RequestRejected(ApiError):
    """HTTP 400/422 that is not a timeout: retrying will not help."""


class FormatError(ApiError):
    """The API answered in a shape this program does not understand."""


class Cancelled(Exception):
    pass


# --------------------------------------------------------------------------- helpers
def month_start(ts):
    d = datetime.fromtimestamp(ts, UTC)
    return int(datetime(d.year, d.month, 1, tzinfo=UTC).timestamp())


def next_month(ts):
    d = datetime.fromtimestamp(ts, UTC)
    y, m = (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)
    return int(datetime(y, m, 1, tzinfo=UTC).timestamp())


def month_slices(start_ts, end_ts):
    """[(lo, hi, cacheable)] calendar-month slices. Only completed months are cacheable."""
    out, lo = [], start_ts
    while lo < end_ts:
        nxt = next_month(lo)
        out.append((lo, min(nxt, end_ts), nxt <= end_ts))
        lo = nxt
    return out


def name_and_count(item):
    """Tolerant parser for aggregate rows such as {"key": "name", "doc_count": 5}."""
    if isinstance(item, dict):
        name = item.get("key") or item.get("author") or item.get("subreddit") or item.get("name")
        count = item.get("doc_count", item.get("count"))
    elif isinstance(item, (list, tuple)) and len(item) >= 2:
        name, count = item[0], item[1]
    else:
        return None, 0
    try:
        return (str(name) if name else None), int(count)
    except (TypeError, ValueError):
        return None, 0


def clean_subreddit(raw):
    s = str(raw).strip()
    s = re.sub(r"^https?://(www\.|old\.|new\.)?reddit\.com", "", s, flags=re.I)
    s = re.sub(r"^/?r/", "", s, flags=re.I)
    s = s.split("/")[0].strip()
    return s if SUB_RE.match(s) else None


# --------------------------------------------------------------------------- cache
class Cache:
    """Small SQLite cache: author counts per (kind, subreddit, month) and per-author lookups."""

    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript(
                "CREATE TABLE IF NOT EXISTS slices(key TEXT PRIMARY KEY, data BLOB);"
                "CREATE TABLE IF NOT EXISTS lookups(key TEXT PRIMARY KEY, value INTEGER);"
            )
            self.db.commit()

    def has_slice(self, key):
        with self.lock:
            return self.db.execute("SELECT 1 FROM slices WHERE key=?", (key,)).fetchone() is not None

    def get_slice(self, key):
        with self.lock:
            row = self.db.execute("SELECT data FROM slices WHERE key=?", (key,)).fetchone()
        if not row:
            return None
        try:
            return json.loads(zlib.decompress(row[0]).decode("utf-8"))
        except (zlib.error, ValueError):
            return None

    def put_slice(self, key, counts):
        blob = zlib.compress(json.dumps(counts, ensure_ascii=False).encode("utf-8"), 6)
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO slices(key, data) VALUES(?, ?)", (key, blob))
            self.db.commit()

    def get_lookups(self, keys):
        out, keys = {}, list(keys)
        with self.lock:
            for i in range(0, len(keys), 500):
                part = keys[i:i + 500]
                q = "SELECT key, value FROM lookups WHERE key IN (%s)" % ",".join("?" * len(part))
                for k, v in self.db.execute(q, part):
                    out[k] = v
        return out

    def put_lookups(self, items):
        if not items:
            return
        with self.lock:
            self.db.executemany("INSERT OR REPLACE INTO lookups(key, value) VALUES(?, ?)", list(items.items()))
            self.db.commit()


_cache = None
_cache_lock = threading.Lock()


def get_cache():
    global _cache
    with _cache_lock:
        if _cache is None:
            _cache = Cache(CACHE_PATH)
        return _cache


# --------------------------------------------------------------------------- adaptive concurrency
class Limiter:
    """Concurrency limit that halves on HTTP 429 and creeps back up while requests succeed."""

    def __init__(self, start=START_WORKERS, lo=1, hi=MAX_WORKERS):
        self.limit, self.lo, self.hi = start, lo, hi
        self.active, self.streak, self.cool = 0, 0, 0.0
        self.cv = threading.Condition()

    def acquire(self):
        with self.cv:
            while self.active >= self.limit:
                self.cv.wait(0.5)
            self.active += 1

    def release(self, outcome):
        with self.cv:
            self.active -= 1
            if outcome == "throttled":
                if time.time() > self.cool:
                    self.limit = max(self.lo, self.limit // 2)
                    self.cool = time.time() + 5
                self.streak = 0
            elif outcome == "ok":
                self.streak += 1
                if self.streak >= 25 and self.limit < self.hi:
                    self.limit += 1
                    self.streak = 0
            self.cv.notify_all()


# --------------------------------------------------------------------------- the search job
class Job:
    def __init__(self, subs, days, force):
        self.id = uuid.uuid4().hex[:12]
        self.subs, self.days, self.force = subs, days, force
        self.cache = get_cache()
        self.limiter = Limiter()
        self.cancel = threading.Event()
        self.lock = threading.Lock()
        self.pause_until = 0.0
        self.started = time.time()
        self.ended = None
        self.running = True
        self.phase, self.message, self.progress = "planning", "Starting…", 0.0
        self.stats = {"requests": 0, "throttled": 0, "cache_hits": 0}
        self.subs_state = [{"name": s, "status": "pending", "detail": "", "authors": None} for s in subs]
        self.log, self.warnings, self.error = [], [], None
        self.result = None
        self.window_label = ""
        self.thread = threading.Thread(target=self._main, daemon=True)

    # -- state helpers
    def say(self, text):
        with self.lock:
            self.log.append("%s  %s" % (time.strftime("%H:%M:%S"), text))

    def set(self, **kw):
        with self.lock:
            for k, v in kw.items():
                setattr(self, k, v)

    def sub_set(self, name, **kw):
        with self.lock:
            for s in self.subs_state:
                if s["name"] == name:
                    s.update(kw)

    def bump(self, key, n=1):
        with self.lock:
            self.stats[key] += n

    def snapshot(self, since=0):
        with self.lock:
            end = self.ended or time.time()
            elapsed = end - self.started
            snap = {
                "id": self.id, "phase": self.phase, "message": self.message,
                "progress": round(min(1.0, max(0.0, self.progress)), 4), "running": self.running,
                "elapsed": round(elapsed, 1), "window": self.window_label,
                "stats": dict(self.stats, workers=self.limiter.limit,
                              rps=round(self.stats["requests"] / elapsed, 1) if elapsed > 1 else 0),
                "subs": [dict(s) for s in self.subs_state], "warnings": list(self.warnings),
                "error": self.error, "log": self.log[since:], "log_next": len(self.log),
            }
            if self.phase == "done" and self.result:
                snap["result"] = self.result["public"]
            return snap

    def check(self):
        if self.cancel.is_set():
            raise Cancelled()

    def sleep(self, seconds):
        end = time.time() + seconds * SLEEP_SCALE
        while True:
            self.check()
            left = end - time.time()
            if left <= 0:
                return
            time.sleep(min(0.25, left))

    # -- HTTP
    def _raw_get(self, url):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.status, resp.read().decode("utf-8", "replace"), resp.headers
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode("utf-8", "replace")[:400], exc.headers

    def http_get(self, path, params, retries=4):
        url = "%s%s?%s" % (BASE_URL, path, urllib.parse.urlencode(params))
        last, timed_out = None, False
        for attempt in range(retries):
            self.check()
            wait = self.pause_until - time.time()
            if wait > 0:
                self.sleep(wait / SLEEP_SCALE if SLEEP_SCALE else 0)
            self.limiter.acquire()
            outcome, delay = "other", 0
            try:
                status, body, headers = self._raw_get(url)
                self.bump("requests")
                if status == 429:
                    outcome = "throttled"
                    self.bump("throttled")
                    reset = headers.get("X-RateLimit-Reset") or headers.get("Retry-After") or 3
                    try:
                        wait_s = int(float(reset))
                    except (TypeError, ValueError):
                        wait_s = 3
                    self.pause_until = max(self.pause_until, time.time() + min(60, max(1, wait_s)) * SLEEP_SCALE)
                    last, timed_out = "HTTP 429 (rate limited)", False
                elif status in (400, 422, 500, 502, 503, 504) and "timeout" in body.lower():
                    timed_out, last = True, "HTTP %s timeout" % status
                    delay = min(10, 2 * (attempt + 1))
                elif status in (400, 422):
                    raise RequestRejected("HTTP %s on %s | %s" % (status, path, body[:200]))
                elif status >= 400:
                    timed_out, last, delay = False, "HTTP %s" % status, 2 ** attempt
                else:
                    payload = json.loads(body)
                    if not isinstance(payload, dict) or payload.get("data") is None:
                        raise FormatError("Unexpected response format from Arctic Shift.")
                    outcome = "ok"
                    return payload["data"]
            except (RequestRejected, FormatError, Cancelled):
                raise
            except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError,
                    ssl.SSLError, json.JSONDecodeError, OSError) as exc:
                last, timed_out, delay = exc, False, 2 ** attempt
            finally:
                self.limiter.release(outcome)
            if delay:
                self.sleep(delay)
        if timed_out:
            raise ApiTimeout(str(last))
        if isinstance(last, OSError):
            raise ApiError("Could not reach the Arctic Shift archive (%s). Check your internet connection, "
                           "or try again in a minute." % (getattr(last, "reason", None) or last))
        raise ApiError("Arctic Shift request failed: %s" % last)

    # -- scanning (aggregate endpoint)
    def agg_counts(self, kind, sub, lo, hi, min_span=6 * 3600):
        """{author: count} for posts or comments in [lo, hi] using one aggregate request; splits on timeout."""
        try:
            data = self.http_get("/api/%s/search/aggregate" % kind,
                                 {"aggregate": "author", "subreddit": sub, "after": int(lo),
                                  "before": int(hi), "limit": ""}, retries=6)
        except ApiTimeout:
            if hi - lo <= min_span:
                raise
            mid = (lo + hi) // 2
            merged = Counter(self.agg_counts(kind, sub, mid, hi, min_span))
            merged.update(self.agg_counts(kind, sub, lo, mid, min_span))
            return merged
        if not isinstance(data, list):
            raise FormatError("Unexpected aggregate format: %s" % str(data)[:200])
        counts = Counter()
        for item in data:
            name, n = name_and_count(item)
            if name is None:
                raise FormatError("Unrecognised aggregate row: %s" % str(item)[:200])
            counts[name] += n
        return counts

    def slice_key(self, kind, sub, lo, hi):
        return "%s|%s|%d|%d" % (kind, sub.casefold(), lo, hi)

    def slice_counts(self, kind, sub, lo, hi, cacheable):
        key = self.slice_key(kind, sub, lo, hi)
        if cacheable and not self.force:
            hit = self.cache.get_slice(key)
            if hit is not None:
                self.bump("cache_hits")
                return hit
        counts = dict(self.agg_counts(kind, sub, lo, hi))
        if cacheable:
            self.cache.put_slice(key, counts)
        return counts

    def missing_slices(self, sub, slices):
        n = 0
        for lo, hi, cacheable in slices:
            if cacheable:
                for kind in ("comments", "posts"):
                    if not self.cache.has_slice(self.slice_key(kind, sub, lo, hi)):
                        n += 1
        return n

    def scan_sub(self, sub, slices, base, total_subs):
        """Returns {casefolded author: {"n": name, "p": posts, "c": comments}} for the whole window."""
        jobs = [(kind, lo, hi, c) for lo, hi, c in slices for kind in ("comments", "posts")]
        totals = {"posts": Counter(), "comments": Counter()}
        done = 0
        self.sub_set(sub, status="scanning", detail="0 / %d requests" % len(jobs))
        self.set(phase="scanning", message="Scanning r/%s…" % sub)
        pool = ThreadPoolExecutor(max_workers=MAX_WORKERS)
        futs = {}
        try:
            futs = {pool.submit(self.slice_counts, kind, sub, lo, hi, c): kind for kind, lo, hi, c in jobs}
            for fut in as_completed(futs):
                totals[futs[fut]].update(fut.result())
                done += 1
                self.sub_set(sub, detail="%d / %d requests" % (done, len(jobs)))
                self.set(progress=(base + done / len(jobs)) / total_subs)
        except BaseException:
            for f in futs:
                f.cancel()
            raise
        finally:
            pool.shutdown(wait=True)
        users = {}
        for kind, key in (("posts", "p"), ("comments", "c")):
            for author, n in totals[kind].items():
                if str(author).lower() in IGNORED_AUTHORS:
                    continue
                row = users.setdefault(author.casefold(), {"n": author, "p": 0, "c": 0})
                row[key] += n
        self.sub_set(sub, authors=len(users))
        return users

    def estimate(self, sub, start_ts):
        """Rough yearly volume (2 requests). Only used to decide which subreddit to scan first."""
        now, total = int(time.time()), 0.0
        for path in ("/api/comments/search", "/api/posts/search"):
            data = self.http_get(path, {"subreddit": sub, "limit": 100, "sort": "desc",
                                        "fields": "created_utc", "after": int(start_ts)}, retries=2)
            stamps = []
            for item in data:
                try:
                    stamps.append(int(item.get("created_utc")))
                except (TypeError, ValueError):
                    pass
            if len(data) < 100:
                total += len(data)
            elif stamps:
                total += 100 * (now - start_ts) / max(now - min(stamps), 3600)
        return total

    # -- per-author lookups
    def author_subs(self, author, start_ts):
        data = self.http_get("/api/users/interactions/subreddits",
                             {"author": author, "after": int(start_ts), "limit": ""}, retries=6)
        if not isinstance(data, list):
            raise FormatError("Unexpected interactions format")
        out = {}
        for item in data:
            sub, n = name_and_count(item)
            if sub is None:
                raise FormatError("Unrecognised interactions row: %s" % str(item)[:200])
            out[sub.casefold()] = out.get(sub.casefold(), 0) + n
        return out

    def probe_window(self, author, sub, lo, hi, min_span=2 * 86400):
        """Direct check (author + subreddit). Splits the window when the server times out on heavy authors."""
        try:
            total = 0
            for path in ("/api/comments/search", "/api/posts/search"):
                data = self.http_get(path, {"author": author, "subreddit": sub, "limit": 100, "sort": "desc",
                                            "fields": "id", "after": int(lo), "before": int(hi)}, retries=3)
                total += len(data)
            return total
        except ApiTimeout:
            if hi - lo <= min_span:
                raise
        mid, total, err = (int(lo) + int(hi)) // 2, 0, None
        for a, b in ((mid, hi), (lo, mid)):  # recent half first
            try:
                n = self.probe_window(author, sub, a, b, min_span)
            except ApiTimeout as exc:
                err = exc
                continue
            total += n
            if n:
                return total  # existence proven; the count is then a lower bound
        if err is not None and not total:
            raise err
        return total

    def lookup_author(self, author, targets, start_ts):
        """{casefolded target: count (0 = not active) or None (could not be verified)}."""
        try:
            counts = self.author_subs(author, start_ts)
            return {t.casefold(): counts.get(t.casefold(), 0) for t in targets}
        except (ApiTimeout, FormatError, RequestRejected):
            out = {}
            for t in targets:
                try:
                    out[t.casefold()] = self.probe_window(author, t, start_ts, int(time.time()) + 60)
                except ApiError as exc:
                    out[t.casefold()] = None
                    self.note_failure(author, t, exc)
            return out

    def note_failure(self, author, sub, exc):
        with self.lock:
            self.failures = getattr(self, "failures", 0) + 1
            first = self.failures <= 5
        if first:
            self.say("Could not verify u/%s in r/%s: %s" % (author, sub, str(exc)[:160]))

    def lookup_all(self, targets, candidates, start_ts, start_date, base, total_subs):
        """Check every candidate against all target subreddits. Returns {target: {cf: count}}."""
        tcf = {t: t.casefold() for t in targets}
        keys = {(cf, t): "%s|%s|%s" % (cf, tcf[t], start_date) for cf in candidates for t in targets}
        cached = {} if self.force else self.cache.get_lookups(keys.values())
        results = {t: {} for t in targets}
        todo = []
        for cf, name in candidates.items():
            if all(keys[(cf, t)] in cached for t in targets):
                for t in targets:
                    results[t][cf] = cached[keys[(cf, t)]]
            else:
                todo.append((cf, name))
        for t in targets:
            self.sub_set(t, status="lookup", detail="checking %d authors" % len(candidates))
        self.set(phase="lookup", message="Checking %d candidate authors in %d subreddit(s)…"
                                         % (len(candidates), len(targets)))
        self.say("Lookup: %d candidates, %d already saved" % (len(candidates), len(candidates) - len(todo)))
        unverified = {t: [] for t in targets}
        fresh, done, bad = {}, 0, set()
        if todo:
            pool = ThreadPoolExecutor(max_workers=MAX_WORKERS)
            futs = {}
            try:
                futs = {pool.submit(self.lookup_author, name, targets, start_ts): (cf, name) for cf, name in todo}
                for fut in as_completed(futs):
                    cf, name = futs[fut]
                    res = fut.result()
                    for t in targets:
                        val = res[tcf[t]]
                        if val is None:
                            unverified[t].append(name)
                            bad.add(cf)
                        else:
                            results[t][cf] = val
                            fresh[keys[(cf, t)]] = val
                    done += 1
                    if done % 25 == 0 or done == len(todo):
                        self.set(progress=(base + done / len(todo) * len(targets)) / total_subs)
                        for t in targets:
                            self.sub_set(t, detail="checked %d / %d" % (done, len(todo)))
                    if len(fresh) >= 400:
                        self.cache.put_lookups(fresh)
                        fresh = {}
            except BaseException:
                for f in futs:
                    f.cancel()
                raise
            finally:
                pool.shutdown(wait=True)
                self.cache.put_lookups(fresh)
        if len(bad) > max(10, len(candidates) // 5):
            raise ApiError("%d of %d candidate authors could not be verified (server timeouts or rejections). "
                           "The archive looks overloaded; try again later. Verified results are saved."
                           % (len(bad), len(candidates)))
        if bad:
            names = sorted({n for lst in unverified.values() for n in lst}, key=str.lower)
            self.warn("%d author(s) could not be checked because the archive timed out on them (usually very "
                      "active accounts or bots). They are NOT in the results and will be retried next run: %s%s"
                      % (len(bad), ", ".join(names[:15]), " …" if len(names) > 15 else ""))
        for t in targets:
            found = sum(1 for v in results[t].values() if v > 0)
            self.sub_set(t, status="checked", detail="%d of %d candidates active" % (found, len(candidates)), authors=found)
        return results

    def warn(self, text):
        with self.lock:
            self.warnings.append(text)

    # -- orchestration
    def _main(self):
        try:
            self._run()
        except Cancelled:
            self.set(phase="cancelled", message="Cancelled.")
            self.say("Cancelled")
        except Exception as exc:  # shown to the user
            msg = str(exc) or exc.__class__.__name__
            self.set(phase="error", error=msg[:600], message="The search stopped.")
            self.say("Error: %s" % msg[:300])
        finally:
            with self.lock:
                self.running = False
                self.ended = time.time()

    def _run(self):
        now = int(time.time())
        start_ts = month_start(now - self.days * 86400)
        start_date = datetime.fromtimestamp(start_ts, UTC).strftime("%Y-%m-%d")
        slices = month_slices(start_ts, now)
        n = len(self.subs)
        self.set(window_label="%s to today" % start_date)
        self.say("Window: %s to today (%d month slices)" % (start_date, len(slices)))

        missing = {s: self.missing_slices(s, slices) for s in self.subs}
        ready = [s for s in self.subs if missing[s] == 0 and not self.force]
        todo = [s for s in self.subs if s not in ready]
        est = {}
        if len(todo) > 1:
            self.set(phase="planning", message="Estimating subreddit sizes to start with the smallest…")
            for s in todo:
                self.sub_set(s, status="estimating", detail="sizing up")
                try:
                    est[s] = self.estimate(s, start_ts)
                except ApiError:
                    est[s] = float("inf")
                self.sub_set(s, status="pending", detail="~%s items/yr" % ("?" if est[s] == float("inf") else "{:,}".format(int(est[s]))))
            todo.sort(key=lambda s: est.get(s, 0.0))
            self.say("Order: " + " -> ".join("r/" + s for s in ready + todo))

        activity, candidates, done_subs = {}, None, 0

        def narrow(cands, users):
            return {cf: u["n"] for cf, u in users.items()} if cands is None else {cf: nm for cf, nm in cands.items() if cf in users}

        for s in ready:
            users = self.scan_sub(s, slices, done_subs, n)
            activity[s] = {cf: u["p"] + u["c"] for cf, u in users.items()}
            candidates = narrow(candidates, users)
            self.sub_set(s, status="cached", detail="saved months + latest month", authors=len(users))
            done_subs += 1

        while todo:
            if candidates is not None and not candidates:
                for s in todo:
                    self.sub_set(s, status="skipped", detail="no candidates left")
                break
            if candidates is None or len(candidates) > LOOKUP_MAX_CANDIDATES:
                s = todo.pop(0)
                users = self.scan_sub(s, slices, done_subs, n)
                activity[s] = {cf: u["p"] + u["c"] for cf, u in users.items()}
                candidates = narrow(candidates, users)
                self.sub_set(s, status="scanned", detail="full scan", authors=len(users))
                self.say("r/%s: %d authors, %d candidates remain" % (s, len(users), len(candidates)))
                done_subs += 1
            else:
                targets, todo = todo, []
                looked = self.lookup_all(targets, candidates, start_ts, start_date, done_subs, n)
                for t in targets:
                    activity[t] = looked[t]
                    candidates = {cf: nm for cf, nm in candidates.items() if looked[t].get(cf, 0) > 0}
                    self.say("r/%s: %d candidates remain" % (t, len(candidates)))
                done_subs += len(targets)
            self.set(progress=done_subs / n)

        rows = []
        for cf, name in (candidates or {}).items():
            per = {s: int(activity[s].get(cf, 0)) for s in self.subs if s in activity}
            rows.append({"u": name, "t": sum(per.values()), "s": per})
        rows.sort(key=lambda r: (-r["t"], r["u"].lower()))
        cap = 5000
        self.result = {"rows": rows, "public": {
            "columns": list(self.subs), "total": len(rows), "shown": min(len(rows), cap),
            "rows": rows[:cap], "single": n == 1}}
        self.set(phase="done", progress=1.0, message="Found %d user(s) active in all %d subreddit(s)." % (len(rows), n))
        self.say("Done: %d matching users" % len(rows))

    def csv_bytes(self):
        out = io.StringIO()
        w = csv.writer(out)
        cols = self.subs
        w.writerow(["username"] + ["activity_in_r/" + c for c in cols] + ["total_activity", "profile_url"])
        for r in (self.result or {}).get("rows", []):
            w.writerow([r["u"]] + [r["s"].get(c, 0) for c in cols] +
                       [r["t"], "https://www.reddit.com/user/%s/" % r["u"]])
        return ("\ufeff" + out.getvalue()).encode("utf-8")


# --------------------------------------------------------------------------- web server
JOBS = {}
JOBS_LOCK = threading.Lock()
PORT = 8765


def start_job(subs, days, force):
    with JOBS_LOCK:
        for j in JOBS.values():
            if j.running:
                j.cancel.set()
        job = Job(subs, days, force)
        JOBS[job.id] = job
        for old in list(JOBS)[:-5]:
            if not JOBS[old].running:
                JOBS.pop(old, None)
    job.thread.start()
    return job


class Handler(BaseHTTPRequestHandler):
    server_version = "RedditOverlap/" + VERSION

    def log_message(self, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False))

    def _origin_ok(self):
        origin = self.headers.get("Origin")
        return origin is None or origin in ("http://127.0.0.1:%d" % PORT, "http://localhost:%d" % PORT)

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(url.query)
        if url.path in ("/", "/index.html"):
            return self._send(200, INDEX_HTML, "text/html; charset=utf-8")
        job = JOBS.get((q.get("job") or [""])[0])
        if url.path == "/api/status":
            if not job:
                return self._json(404, {"error": "Unknown job"})
            try:
                since = int((q.get("since") or ["0"])[0])
            except ValueError:
                since = 0
            return self._json(200, job.snapshot(since))
        if url.path == "/api/csv":
            if not job or not job.result:
                return self._json(404, {"error": "No results"})
            return self._send(200, job.csv_bytes(), "text/csv; charset=utf-8",
                              {"Content-Disposition": 'attachment; filename="reddit_overlap_%s.csv"' % job.id})
        self._json(404, {"error": "Not found"})

    def do_POST(self):
        if not self._origin_ok():
            return self._json(403, {"error": "Forbidden"})
        url = urllib.parse.urlparse(self.path)
        try:
            length = min(int(self.headers.get("Content-Length") or 0), 20000)
            body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        except (ValueError, UnicodeDecodeError):
            return self._json(400, {"error": "Invalid request"})
        if url.path == "/api/start":
            subs, seen = [], set()
            for raw in body.get("subreddits") or []:
                name = clean_subreddit(raw)
                if name and name.casefold() not in seen:
                    subs.append(name)
                    seen.add(name.casefold())
            if not subs:
                return self._json(400, {"error": "Enter at least one valid subreddit name."})
            if len(subs) > MAX_SUBREDDITS:
                return self._json(400, {"error": "Please use at most %d subreddits." % MAX_SUBREDDITS})
            try:
                days = max(7, min(1100, int(body.get("days") or 365)))
            except (TypeError, ValueError):
                days = 365
            job = start_job(subs, days, bool(body.get("force")))
            return self._json(200, {"job": job.id, "subreddits": subs})
        if url.path == "/api/cancel":
            job = JOBS.get(str(body.get("job")))
            if job:
                job.cancel.set()
            return self._json(200, {"ok": True})
        self._json(404, {"error": "Not found"})


def find_port(preferred):
    for port in range(preferred, preferred + 20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", port)) != 0:
                return port
    raise SystemExit("No free port found near %d." % preferred)


def main():
    global PORT
    args = sys.argv[1:]
    PORT = find_port(int(os.environ.get("PORT", "8765")))
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    server.daemon_threads = True
    url = "http://127.0.0.1:%d" % PORT
    print("%s %s" % (APP_NAME, VERSION))
    print("Running at %s  (press Ctrl+C to stop)" % url)
    if "--no-browser" not in args:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nBye.")
    finally:
        server.server_close()


# --------------------------------------------------------------------------- the page
INDEX_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Reddit Overlap Finder</title>
<style>
:root{--bg:#f5f6f8;--card:#fff;--ink:#12151a;--muted:#5f6a7a;--line:#e3e7ee;--accent:#ff4500;--accent2:#ff6a33;--chip:#eef1f6;--ok:#0f8a5f;--warn:#9a5b00;--warnbg:#fff4e0;--bad:#c0262d;--badbg:#fdeceb;--track:#e9edf3;--shadow:0 1px 2px rgba(16,24,40,.05),0 10px 30px rgba(16,24,40,.07)}
@media (prefers-color-scheme:dark){:root{--bg:#0d1015;--card:#161a21;--ink:#eef1f6;--muted:#9aa5b5;--line:#262d38;--chip:#212835;--ok:#3ccf91;--warn:#f2b04a;--warnbg:#2b2113;--bad:#ff7b7b;--badbg:#2d1719;--track:#242b36;--shadow:none}}
*{box-sizing:border-box}html,body{margin:0}
body{background:var(--bg);color:var(--ink);font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;-webkit-font-smoothing:antialiased}
.wrap{max-width:980px;margin:0 auto;padding:28px 18px 60px}
header{display:flex;align-items:center;gap:14px;margin-bottom:22px}
.logo{width:46px;height:46px;border-radius:14px;background:linear-gradient(135deg,var(--accent),#ff9a3d);display:grid;place-items:center;box-shadow:0 6px 18px rgba(255,69,0,.35)}
.logo svg{width:26px;height:26px}
h1{font-size:23px;margin:0;letter-spacing:-.02em}
.sub{color:var(--muted);margin:2px 0 0;font-size:14px}
.card{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:22px;box-shadow:var(--shadow);margin-bottom:18px}
.card h2{font-size:13px;text-transform:uppercase;letter-spacing:.08em;color:var(--muted);margin:0 0 12px;font-weight:650}
.field{display:flex;flex-wrap:wrap;gap:8px;align-items:center;padding:10px;border:1.5px solid var(--line);border-radius:14px;background:var(--bg);cursor:text;transition:border-color .15s,box-shadow .15s}
.field:focus-within{border-color:var(--accent);box-shadow:0 0 0 4px rgba(255,69,0,.14)}
.field.shake{animation:shake .35s}
@keyframes shake{25%{transform:translateX(-5px)}75%{transform:translateX(5px)}}
.chip{display:inline-flex;align-items:center;gap:6px;background:var(--chip);border-radius:999px;padding:5px 6px 5px 12px;font-weight:600;font-size:14px}
.chip button{border:0;background:transparent;color:var(--muted);cursor:pointer;width:22px;height:22px;border-radius:50%;font-size:16px;line-height:1}
.chip button:hover{background:var(--line);color:var(--ink)}
.field input{flex:1;min-width:180px;border:0;outline:0;background:transparent;color:var(--ink);font:inherit;padding:6px 4px}
.hint{color:var(--muted);font-size:13px;margin:8px 2px 0}
.hint a,.link{color:var(--accent);cursor:pointer;text-decoration:none;font-weight:600;background:none;border:0;padding:0;font:inherit;font-weight:600}
.row{display:flex;flex-wrap:wrap;gap:16px;align-items:end;justify-content:space-between;margin-top:20px}
.seg{display:inline-flex;background:var(--chip);border-radius:12px;padding:4px;gap:2px;flex-wrap:wrap}
.seg button{border:0;background:transparent;color:var(--muted);padding:7px 13px;border-radius:9px;font:inherit;font-weight:600;font-size:14px;cursor:pointer}
.seg button[aria-pressed=true]{background:var(--card);color:var(--ink);box-shadow:0 1px 3px rgba(0,0,0,.14)}
.lbl{font-size:13px;color:var(--muted);margin-bottom:6px;font-weight:600}
.btn{border:0;border-radius:12px;font:inherit;font-weight:700;padding:12px 22px;cursor:pointer;display:inline-flex;align-items:center;gap:8px;transition:transform .08s,filter .15s}
.btn.primary{background:linear-gradient(135deg,var(--accent),var(--accent2));color:#fff;box-shadow:0 6px 16px rgba(255,69,0,.3)}
.btn.primary:hover{filter:brightness(1.06)}.btn:active{transform:translateY(1px)}
.btn.ghost{background:var(--chip);color:var(--ink)}.btn[disabled]{opacity:.55;cursor:not-allowed}
details.adv{margin-top:14px;color:var(--muted);font-size:14px}details.adv summary{cursor:pointer;font-weight:600}
details.adv label{display:flex;gap:8px;align-items:center;margin-top:8px;cursor:pointer}
.bar{height:10px;background:var(--track);border-radius:99px;overflow:hidden;margin:14px 0 6px}
.bar>i{display:block;height:100%;width:0;background:linear-gradient(90deg,var(--accent),#ffa24d);border-radius:99px;transition:width .4s ease}
.bar.indet>i{width:35%!important;animation:slide 1.2s infinite ease-in-out}
@keyframes slide{0%{margin-left:-35%}100%{margin-left:100%}}
.msg{display:flex;justify-content:space-between;gap:10px;font-weight:600}.msg span:last-child{color:var(--muted);font-variant-numeric:tabular-nums;font-weight:500}
.subs{display:grid;gap:8px;margin-top:14px}
.subrow{display:flex;align-items:center;gap:10px;padding:10px 12px;border:1px solid var(--line);border-radius:12px}
.subrow b{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.subrow .d{color:var(--muted);font-size:13px;margin-left:auto;text-align:right}
.badge{font-size:12px;font-weight:700;border-radius:99px;padding:3px 10px;background:var(--chip);color:var(--muted);white-space:nowrap}
.badge.go{background:rgba(255,69,0,.14);color:var(--accent)}.badge.ok{background:rgba(15,138,95,.15);color:var(--ok)}.badge.bad{background:var(--badbg);color:var(--bad)}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin-top:14px}
.tile{background:var(--bg);border-radius:12px;padding:10px 12px}.tile small{display:block;color:var(--muted);font-size:12px}.tile b{font-size:18px;font-variant-numeric:tabular-nums}
.alert{border-radius:12px;padding:12px 14px;margin-top:14px;font-size:14px}.alert.warn{background:var(--warnbg);color:var(--warn)}.alert.err{background:var(--badbg);color:var(--bad);font-weight:600}
pre.log{background:var(--bg);border-radius:12px;padding:12px;max-height:200px;overflow:auto;font-size:12px;color:var(--muted);white-space:pre-wrap;margin:10px 0 0}
.metrics{display:flex;gap:28px;flex-wrap:wrap;margin-bottom:16px}.metrics div b{display:block;font-size:34px;letter-spacing:-.03em;line-height:1.1}.metrics div span{color:var(--muted);font-size:13px}
.toolbar{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-bottom:12px}
.toolbar input{flex:1;min-width:180px;padding:10px 12px;border-radius:11px;border:1.5px solid var(--line);background:var(--bg);color:var(--ink);font:inherit;outline:0}.toolbar input:focus{border-color:var(--accent)}
.tw{overflow:auto;border:1px solid var(--line);border-radius:12px;max-height:560px}
table{border-collapse:collapse;width:100%;font-size:14px;font-variant-numeric:tabular-nums}
th,td{padding:9px 12px;text-align:left;border-bottom:1px solid var(--line);white-space:nowrap}
th{position:sticky;top:0;background:var(--card);cursor:pointer;user-select:none;font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted)}
th.num,td.num{text-align:right}tr:last-child td{border-bottom:0}tbody tr:hover{background:var(--bg)}
td a{color:var(--ink);font-weight:650;text-decoration:none}td a:hover{color:var(--accent);text-decoration:underline}
.empty{text-align:center;padding:30px 10px;color:var(--muted)}.empty b{display:block;color:var(--ink);font-size:17px;margin-bottom:4px}
footer{color:var(--muted);font-size:13px;margin-top:8px}footer p{margin:4px 0}
.spin{width:15px;height:15px;border:2.5px solid rgba(255,255,255,.4);border-top-color:#fff;border-radius:50%;animation:rot .7s linear infinite}@keyframes rot{to{transform:rotate(360deg)}}
.hidden{display:none!important}
</style>
</head>
<body>
<div class="wrap">
<header>
  <div class="logo" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2.2" stroke-linecap="round"><circle cx="9" cy="12" r="6"/><circle cx="15" cy="12" r="6"/></svg></div>
  <div><h1>Reddit Overlap Finder</h1><p class="sub">Find people who are active in <b>every</b> subreddit you enter. Fast, private, runs on your computer.</p></div>
</header>

<section class="card">
  <h2>Subreddits</h2>
  <div class="field" id="field"><div id="chips" style="display:contents"></div><input id="in" placeholder="Type a subreddit and press Enter (e.g. QOTSA)" autocomplete="off" spellcheck="false" aria-label="Add subreddit"></div>
  <p class="hint">Paste several at once, separated by commas, spaces or new lines. Up to 8. <button class="link" id="example" type="button">Try an example</button></p>
  <div class="row">
    <div><div class="lbl">Look back</div>
      <div class="seg" id="seg" role="group" aria-label="Look back">
        <button type="button" data-d="30">30 days</button><button type="button" data-d="90">3 months</button><button type="button" data-d="180">6 months</button><button type="button" data-d="365" aria-pressed="true">1 year</button><button type="button" data-d="730">2 years</button>
      </div></div>
    <div style="display:flex;gap:10px"><button class="btn ghost hidden" id="cancel" type="button">Cancel</button><button class="btn primary" id="go" type="button"><span id="gotxt">Find overlapping users</span></button></div>
  </div>
  <details class="adv"><summary>Advanced</summary><label><input type="checkbox" id="force"> Ignore saved data and fetch everything again</label></details>
  <div class="alert err hidden" id="formerr"></div>
</section>

<section class="card hidden" id="progress">
  <h2 id="ptitle">Working</h2>
  <div class="msg"><span id="pmsg">Starting…</span><span id="ppct">0%</span></div>
  <div class="bar" id="pbar"><i></i></div>
  <div class="subs" id="subs"></div>
  <div class="tiles">
    <div class="tile"><small>Elapsed</small><b id="t_el">0:00</b></div>
    <div class="tile"><small>Requests</small><b id="t_rq">0</b></div>
    <div class="tile"><small>Requests / sec</small><b id="t_rps">0</b></div>
    <div class="tile"><small>Parallel workers</small><b id="t_w">0</b></div>
    <div class="tile"><small>Saved months used</small><b id="t_c">0</b></div>
  </div>
  <div id="warns"></div>
  <div class="alert err hidden" id="perr"></div>
  <details class="adv"><summary>Activity log</summary><pre class="log" id="log"></pre></details>
</section>

<section class="card hidden" id="results">
  <h2 id="rtitle">Results</h2>
  <div class="metrics"><div><b id="m_n">0</b><span id="m_l">users in every subreddit</span></div><div><b id="m_s">0</b><span>subreddits</span></div><div><b id="m_t">0:00</b><span>time taken</span></div></div>
  <div class="toolbar"><input id="filter" placeholder="Filter usernames…" aria-label="Filter usernames"><button class="btn ghost" id="copy" type="button">Copy usernames</button><a class="btn primary" id="csv" href="#" style="text-decoration:none">Download CSV</a></div>
  <div class="tw"><table><thead id="thead"></thead><tbody id="tbody"></tbody></table></div>
  <p class="hint" id="more"></p>
  <div class="empty hidden" id="none"><b>No one is active in all of them</b>Try a longer look-back, or remove the most niche subreddit.</div>
</section>

<footer>
  <p>Matches public post and comment authors from the Arctic Shift archive. Reddit does not publish subscriber lists, so silent members cannot be found.</p>
  <p>The archive can be incomplete or delayed. Deleted accounts and AutoModerator are ignored. Window starts at the beginning of the first month in range.</p>
</footer>
</div>

<script>
const $=id=>document.getElementById(id);
let subs=[],days=365,job=null,since=0,timer=null,rows=[],cols=[],sortKey='t',sortDir=-1,shown=200;
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>Number(n).toLocaleString();
const clock=s=>{s=Math.floor(s);const m=Math.floor(s/60),h=Math.floor(m/60);return h?`${h}:${String(m%60).padStart(2,'0')}:${String(s%60).padStart(2,'0')}`:`${m}:${String(s%60).padStart(2,'0')}`};
function norm(s){s=s.trim().replace(/^https?:\/\/(www\.|old\.|new\.)?reddit\.com/i,'').replace(/^\/?r\//i,'').replace(/\/.*$/,'');return /^[A-Za-z0-9_]{2,21}$/.test(s)?s:null}
function showErr(t){const e=$('formerr');e.textContent=t;e.classList.toggle('hidden',!t)}
function renderChips(){$('chips').innerHTML=subs.map((s,i)=>`<span class="chip">r/${esc(s)}<button type="button" data-i="${i}" aria-label="Remove ${esc(s)}">&times;</button></span>`).join('')}
function addFrom(text){let bad=[];text.split(/[\s,;]+/).filter(Boolean).forEach(t=>{const n=norm(t);if(!n){bad.push(t);return}if(!subs.some(x=>x.toLowerCase()===n.toLowerCase())&&subs.length<8)subs.push(n)});renderChips();if(bad.length){$('field').classList.remove('shake');void $('field').offsetWidth;$('field').classList.add('shake');showErr('Not a valid subreddit name: '+bad.join(', '))}else showErr('')}
$('field').addEventListener('click',()=>$('in').focus());
$('chips').addEventListener('click',e=>{const b=e.target.closest('button');if(b){subs.splice(+b.dataset.i,1);renderChips()}});
$('in').addEventListener('keydown',e=>{if(['Enter',',',' '].includes(e.key)&&$('in').value.trim()){e.preventDefault();addFrom($('in').value);$('in').value=''}else if(e.key==='Enter'&&!$('in').value.trim()){e.preventDefault();start()}else if(e.key==='Backspace'&&!$('in').value&&subs.length){subs.pop();renderChips()}});
$('in').addEventListener('paste',e=>{const t=(e.clipboardData||window.clipboardData).getData('text');if(/[\s,;]/.test(t.trim())){e.preventDefault();addFrom(t)}});
$('in').addEventListener('blur',()=>{if($('in').value.trim()){addFrom($('in').value);$('in').value=''}});
$('example').addEventListener('click',()=>{subs=[];addFrom('vampires TattooArtists');});
$('seg').addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;days=+b.dataset.d;[...$('seg').children].forEach(x=>x.setAttribute('aria-pressed',x===b))});
$('go').addEventListener('click',start);
$('cancel').addEventListener('click',async()=>{if(job)await post('/api/cancel',{job});});

async function post(url,body){const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const j=await r.json().catch(()=>({}));if(!r.ok)throw new Error(j.error||'Request failed');return j}
async function start(){
  if($('in').value.trim()){addFrom($('in').value);$('in').value=''}
  if(!subs.length){showErr('Add at least one subreddit first.');return}
  showErr('');
  try{const j=await post('/api/start',{subreddits:subs,days,force:$('force').checked});job=j.job;since=0;$('log').textContent='';
    $('progress').classList.remove('hidden');$('results').classList.add('hidden');$('perr').classList.add('hidden');$('warns').innerHTML='';
    setRunning(true);$('progress').scrollIntoView({behavior:'smooth',block:'start'});poll();}
  catch(e){showErr(e.message)}
}
function setRunning(on){$('go').disabled=on;$('cancel').classList.toggle('hidden',!on);$('gotxt').innerHTML=on?'<span class="spin"></span> Searching…':'Find overlapping users'}
const BADGE={pending:['Waiting',''],estimating:['Sizing up','go'],scanning:['Scanning','go'],scanned:['Scanned','ok'],cached:['Saved data','ok'],lookup:['Checking','go'],checked:['Checked','ok'],skipped:['Skipped',''],error:['Error','bad']};
async function poll(){
  clearTimeout(timer);
  let s;try{const r=await fetch(`/api/status?job=${job}&since=${since}`);s=await r.json()}catch(e){timer=setTimeout(poll,1500);return}
  if(s.error&&!s.phase){return}
  render(s);
  if(s.running)timer=setTimeout(poll,600);else finish(s);
}
function render(s){
  const pct=Math.round(s.progress*100);
  $('ptitle').textContent=s.window?`Searching ${s.window}`:'Working';
  $('pmsg').textContent=s.message;$('ppct').textContent=pct+'%';
  $('pbar').classList.toggle('indet',s.running&&pct===0);$('pbar').firstElementChild.style.width=pct+'%';
  $('subs').innerHTML=s.subs.map(x=>{const b=BADGE[x.status]||['',''];return `<div class="subrow"><b>r/${esc(x.name)}</b><span class="badge ${b[1]}">${b[0]}</span><span class="d">${esc(x.detail||'')}${x.authors!=null&&x.status!=='checked'?` · ${fmt(x.authors)} authors`:''}</span></div>`}).join('');
  $('t_el').textContent=clock(s.elapsed);$('t_rq').textContent=fmt(s.stats.requests);$('t_rps').textContent=s.stats.rps;$('t_w').textContent=s.stats.workers;$('t_c').textContent=fmt(s.stats.cache_hits);
  $('warns').innerHTML=s.warnings.map(w=>`<div class="alert warn">${esc(w)}</div>`).join('');
  if(s.log.length){const l=$('log');l.textContent+=s.log.join('\n')+'\n';l.scrollTop=l.scrollHeight;since=s.log_next}
}
function finish(s){
  setRunning(false);
  if(s.phase==='error'){$('perr').textContent=s.error;$('perr').classList.remove('hidden');return}
  if(s.phase==='cancelled'){$('pmsg').textContent='Cancelled.';return}
  if(s.phase!=='done'||!s.result)return;
  const r=s.result;rows=r.rows;cols=r.columns;sortKey='t';sortDir=-1;shown=200;$('filter').value='';
  $('results').classList.remove('hidden');
  $('rtitle').textContent=r.single?`Most active authors in r/${cols[0]}`:'Matching users';
  $('m_n').textContent=fmt(r.total);$('m_l').textContent=r.single?'authors':'users in every subreddit';$('m_s').textContent=cols.length;$('m_t').textContent=clock(s.elapsed);
  $('csv').href=`/api/csv?job=${job}`;
  $('none').classList.toggle('hidden',r.total>0);
  $('more').dataset.total=r.total;$('more').dataset.cap=r.shown;
  drawTable();$('results').scrollIntoView({behavior:'smooth',block:'start'});
}
function drawTable(){
  const q=$('filter').value.trim().toLowerCase();
  let list=rows.filter(r=>!q||r.u.toLowerCase().includes(q));
  list.sort((a,b)=>{const av=sortKey==='u'?a.u.toLowerCase():sortKey==='t'?a.t:(a.s[sortKey]||0),bv=sortKey==='u'?b.u.toLowerCase():sortKey==='t'?b.t:(b.s[sortKey]||0);return (av<bv?-1:av>bv?1:0)*sortDir});
  const arrow=k=>sortKey===k?(sortDir<0?' ▼':' ▲'):'';
  $('thead').innerHTML=`<tr><th data-k="u">User${arrow('u')}</th>${cols.map(c=>`<th class="num" data-k="${esc(c)}">r/${esc(c)}${arrow(c)}</th>`).join('')}<th class="num" data-k="t">Total${arrow('t')}</th></tr>`;
  $('tbody').innerHTML=list.slice(0,shown).map(r=>`<tr><td><a href="https://www.reddit.com/user/${encodeURIComponent(r.u)}/" target="_blank" rel="noopener">u/${esc(r.u)}</a></td>${cols.map(c=>`<td class="num">${fmt(r.s[c]||0)}</td>`).join('')}<td class="num"><b>${fmt(r.t)}</b></td></tr>`).join('');
  const total=+$('more').dataset.total,cap=+$('more').dataset.cap;
  let t=`Showing ${Math.min(shown,list.length)} of ${fmt(list.length)}`+(q?' matching your filter':'')+'.';
  if(list.length>shown)t+=' <button class="link" id="showmore" type="button">Show more</button>';
  if(total>cap)t+=` The table holds the top ${fmt(cap)}; the CSV has all ${fmt(total)}.`;
  $('more').innerHTML=list.length?t:'';
}
$('thead').addEventListener('click',e=>{const th=e.target.closest('th');if(!th)return;const k=th.dataset.k;if(sortKey===k)sortDir*=-1;else{sortKey=k;sortDir=k==='u'?1:-1}drawTable()});
$('filter').addEventListener('input',()=>{shown=200;drawTable()});
$('more').addEventListener('click',e=>{if(e.target.id==='showmore'){shown+=300;drawTable()}});
$('copy').addEventListener('click',async()=>{const t=rows.map(r=>r.u).join('\n');try{await navigator.clipboard.writeText(t)}catch(e){const a=document.createElement('textarea');a.value=t;document.body.appendChild(a);a.select();document.execCommand('copy');a.remove()}$('copy').textContent='Copied!';setTimeout(()=>$('copy').textContent='Copy usernames',1400)});
renderChips();
</script>
</body>
</html>
"""

if __name__ == "__main__":
    main()

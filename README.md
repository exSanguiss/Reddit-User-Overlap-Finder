
# Reddit Overlap Finder

**Discover users who participate across multiple Reddit communities.**

Reddit Overlap Finder is a Python application that identifies Reddit users who have publicly participated in every subreddit selected by the user.

It uses the Arctic Shift API to retrieve publicly archived Reddit activity, with parallel processing and persistent SQLite caching to make searches more efficient.

The application provides a local web interface where you can configure searches, monitor progress, explore matching users, and export results to CSV.

## Screenshots

### Main Interface
![Main Interface](docs/screenshots/main-interface.png)

### Search Results
![Search Results](docs/screenshots/search-results.png)


## Technology Stack

- **Python** – Core application logic
- **SQLite** – Persistent local caching
- **Arctic Shift API** – Public Reddit archive data retrieval
- **HTML / CSS / JavaScript** – Local web interface
- **Threading / Concurrent Processing** – Parallel API requests
- **CSV** – Data export


## Run it
- **Windows:** double-click `Start.bat`
- **macOS / Linux:** double-click `start.command` (or run `./start.command`)
- **Anywhere:** `python reddit_overlap.py`

Your browser opens at http://127.0.0.1:8765. Stop with Ctrl+C. Use `--no-browser` to skip opening the browser.
Everything runs locally; the only network traffic is to the Arctic Shift API.

## How it works
1. Authors of a subreddit come from Arctic Shift's *aggregate* endpoint: one request returns every author with a count.
2. The smallest subreddit is scanned first. Each other subreddit is checked with one lookup per candidate author.
3. Requests run in parallel (up to 12) and back off automatically when the API rate-limits.
4. Very active authors (bots) that make the server time out are checked in smaller time windows. Anyone who still
   cannot be checked is listed in a warning, left out of the results, and retried next run.
5. Completed months are cached in `cache/overlap_cache.sqlite3`, so repeat searches are near-instant.

The look-back window starts at the beginning of the first month in range (so "1 year" covers 12 to 13 months).

## Limits
- It finds public post/comment authors, not silent subscribers. Reddit does not publish subscriber lists.
- Arctic Shift is an independent archive; coverage can be incomplete or delayed.
- Subreddits checked by lookup show a combined activity count (posts and comments together).
- Up to 8 subreddits per search. Deleted accounts and AutoModerator are ignored.

## Settings (top of `reddit_overlap.py`)
`START_WORKERS`, `MAX_WORKERS` (parallelism) and `LOOKUP_MAX_CANDIDATES` (above this many candidates the next
subreddit is scanned instead of looked up).

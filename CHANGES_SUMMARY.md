# IDSA Changes Summary

## Files Modified

### 1. **scraper.py**
- ✅ Kept all existing scraping logic (URLs, headers, parsing, Snowflake integration)
- ✅ Added `flask` import
- ✅ Created `scrape_all_targets()` function that:
  - Returns `(rows, log_lines)` tuple
  - Handles Snowflake connection, truncation, scraping, and insertion
  - Returns detailed logs for the API response
- ✅ Created `create_flask_app()` to define two endpoints:
  - `GET /health` → Returns `{"status": "ok"}`
  - `POST /refresh` → Calls `scrape_all_targets()`, returns JSON with results
- ✅ Replaced `main()` with two functions:
  - `main_standalone()` → Original behavior (runs once, exits)
  - `main_serve()` → Starts Flask server on `localhost:8000`
- ✅ Updated `if __name__ == "__main__"`:
  - `python scraper.py` → Runs standalone (existing behavior)
  - `python scraper.py --serve` → Starts Flask server

### 2. **streamlit_app.py**
- ✅ Added `SCRAPER_WEBHOOK_URL` constant (line ~205):
  ```python
  SCRAPER_WEBHOOK_URL = ""  # e.g., "https://abc123.ngrok.io"
  ```
  User sets this to their ngrok URL before deploying.

- ✅ Added `check_scraper_health()` function:
  - Calls `GET {SCRAPER_WEBHOOK_URL}/health` with 5s timeout
  - Cached for 60 seconds
  - Returns True if online, False if offline

- ✅ Rewrote `refresh_knowledge_base()` function:
  - Removed inline scraping (no more `scrape_all_targets()` call)
  - Removed Snowflake truncate/insert logic
  - Now calls `POST {SCRAPER_WEBHOOK_URL}/refresh`
  - 120-second timeout (accounts for slow vendor sites)
  - Detailed error handling:
    - Timeout → "Make sure scraper.py --serve is running"
    - Connection error → "Check ngrok and SCRAPER_WEBHOOK_URL"
    - HTTP errors → Shows error details
  - Returns formatted log string

- ✅ Updated sidebar "🔄 Knowledge Base" section:
  - Shows 🟢 or 🔴 status indicator
  - Disables button if `SCRAPER_WEBHOOK_URL` not configured
  - Displays warning if webhook URL is empty
  - Removed inline scraping UI spinner

### 3. **requirements.txt**
- ✅ Added complete dependency list:
  - `streamlit>=1.32.0`
  - `requests>=2.31.0`
  - `beautifulsoup4>=4.12.0`
  - `pandas>=2.0.0`
  - `snowflake-snowpark-python>=1.0.0`
  - `python-dotenv>=1.0.0`
  - `flask>=2.3.0` (NEW)

---

## Key Design Decisions

1. **No inline scraping in Snowflake app:** Removed the `scrape_all_targets()` call from Streamlit app. Web scraping in Snowflake is unreliable.

2. **Backward compatible scraper:** `python scraper.py` still works (no `--serve` flag needed) — runs once and exits as before.

3. **Flask on localhost:8000:** Simple, lightweight server. ngrok handles the public tunneling.

4. **Health check with caching:** Sidebar status indicator doesn't spam the webhook; checks cached for 60s.

5. **Detailed error messages:** If something fails, user knows whether to check:
   - Is scraper running?
   - Is ngrok running?
   - Is the URL configured?

6. **No changes to scraping logic:** All the URL targets, parsing, Snowflake insert logic remain identical.

---

## Quick Start

**On your Mac:**
```bash
# Terminal 1: Start scraper server
python scraper.py --serve

# Terminal 2: Start ngrok tunnel
ngrok http 8000
```

**In Streamlit app:**
1. Set `SCRAPER_WEBHOOK_URL = "https://abc123.ngrok.io"` (your ngrok URL)
2. Redeploy app
3. Click 🔄 Refresh Data

---

## What Users Need to Do

1. Install Flask: `pip install flask`
2. Start scraper server on Mac: `python scraper.py --serve`
3. Start ngrok: `ngrok http 8000`
4. Set `SCRAPER_WEBHOOK_URL` in streamlit_app.py
5. Redeploy streamlit_app.py to Snowflake
6. Click button and monitor logs

See **WEBHOOK_SETUP.md** for detailed walkthrough.

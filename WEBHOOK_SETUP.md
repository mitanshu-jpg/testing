# IDSA Webhook Setup Guide

## Overview
The Streamlit app now triggers the scraper remotely via a Flask webhook on your local Mac, instead of trying to run the scraper inline (which was unreliable).

**Architecture:**
```
Streamlit App (in Snowflake)
    ↓ HTTPS
  ngrok tunnel (public URL)
    ↓
  Flask server (localhost:8000)
    ↓
  scraper.py (web scraping + Snowflake insert)
```

---

## Step 1: Install Flask

Add Flask to your Mac environment:

```bash
cd ~/Desktop/files
pip install flask
```

Or update everything:

```bash
pip install -r requirements.txt
```

---

## Step 2: Start Scraper Server

In a terminal on your Mac:

```bash
cd ~/Desktop/files
python scraper.py --serve
```

**Expected output:**
```
🚀 Starting Flask server on http://localhost:8000
   POST  /refresh → Trigger scrape + insert
   GET   /health  → Health check
 * Running on http://127.0.0.1:8000
```

Leave this terminal window **open and running**.

---

## Step 3: Start ngrok Tunnel

Open a **new terminal** on your Mac and run:

```bash
ngrok http 8000
```

**Expected output:**
```
ngrok by @inconshiglovern
Session Status                online
Account                       you@example.com
Version                       3.X.X
Region                        us
Forwarding                    https://abc123.ngrok.io -> http://127.0.0.1:8000
```

Copy the **Forwarding URL** (e.g., `https://abc123.ngrok.io`).  
This is your public webhook URL. Leave this terminal **open and running** too.

---

## Step 4: Configure Streamlit App

Edit `streamlit_app.py` and set the `SCRAPER_WEBHOOK_URL` constant near the top:

**Before:**
```python
SCRAPER_WEBHOOK_URL = ""  # e.g., "https://abc123.ngrok.io"
```

**After (use YOUR ngrok URL):**
```python
SCRAPER_WEBHOOK_URL = "https://abc123.ngrok.io"  # Replace with your ngrok URL
```

> ⚠️ **Important:** If ngrok restarts or you restart it, you get a new URL.  
> You'll need to update `SCRAPER_WEBHOOK_URL` in the Streamlit app again.

---

## Step 5: Deploy & Test

1. **Upload** the updated `streamlit_app.py` to Snowflake (via Streamlit in Snowflake UI)
2. **Open** the Streamlit app in Snowflake
3. Look for the status indicator in the sidebar:
   - 🟢 **Scraper online** — Ready to refresh
   - 🔴 **Scraper offline** — Check Mac terminals, ngrok, or `SCRAPER_WEBHOOK_URL`

4. Click **🔄 Refresh Data** button
5. Monitor the progress and log in the expander

---

## Troubleshooting

### Button is disabled / shows "SCRAPER_WEBHOOK_URL not configured"
- Verify `SCRAPER_WEBHOOK_URL` is set in `streamlit_app.py` (not empty)
- Redeploy the Streamlit app after editing

### 🔴 Scraper offline indicator
- Verify `python scraper.py --serve` is running on your Mac
- Verify ngrok is running: `ngrok http 8000`
- Check that `SCRAPER_WEBHOOK_URL` matches your current ngrok URL

### Timeout during refresh
- The scraper needs time to fetch ~14 URLs; this may take 2–3 minutes
- The timeout is set to 120 seconds; if you have network latency, it may fail
- Check the **Last Refresh Log** for details

### "Could not reach scraper" error
- Make sure both terminals are still running:
  - `python scraper.py --serve`
  - `ngrok http 8000`
- Verify the ngrok URL hasn't changed (ngrok generates a new one on restart)
- Check that your `.env` file on the Mac has valid Snowflake credentials

### Refresh succeeded but no data was inserted
- Check the **Last Refresh Log** for scraping errors
- Verify Snowflake table `RAW_ETL_KNOWLEDGE` exists and is accessible
- Check your Snowflake credentials in `.env`

---

## API Endpoints

Your Flask server provides two endpoints:

### GET /health
Health check — returns `{"status": "ok"}` if the server is running.

```bash
curl https://YOUR-NGROK-URL/health
```

### POST /refresh
Trigger a full scrape cycle:
1. Truncate `RAW_ETL_KNOWLEDGE`
2. Scrape all target URLs
3. Insert rows into Snowflake
4. Return results as JSON

```bash
curl -X POST https://YOUR-NGROK-URL/refresh \
  -H "Content-Type: application/json" \
  -d '{}'
```

**Response:**
```json
{
  "status": "success",
  "rows_inserted": 245,
  "log": [
    "✓ Connected to Snowflake",
    "✓ Truncated RAW_ETL_KNOWLEDGE",
    "✓ [Snowflake] Inserted 18 rows",
    ...
  ]
}
```

---

## Running Scraper in Standalone Mode (No Server)

If you just want to run the scraper once as before, no server needed:

```bash
python scraper.py
```

This runs the scraper once and exits (original behavior).

---

## Notes

- **ngrok URL changes on restart:** Each time you restart ngrok, it generates a new public URL. You'll need to update `SCRAPER_WEBHOOK_URL` and redeploy the Streamlit app.
- **Free ngrok plan:** Has rate limits and session timeout. For continuous operation, consider a paid ngrok account.
- **.env file:** The scraper reads Snowflake credentials from `.env` on your Mac. Make sure it's present and valid.
- **Slow scraping:** Some vendor sites may be slow or block requests. The scraper includes `DELAY_BETWEEN_PAGES = 2` seconds for polite crawling.

---

## Quick Checklist

- [ ] Flask installed: `pip install flask`
- [ ] `.env` file exists with Snowflake credentials
- [ ] `python scraper.py --serve` is running (Mac terminal 1)
- [ ] `ngrok http 8000` is running (Mac terminal 2)
- [ ] `SCRAPER_WEBHOOK_URL` is set to your ngrok URL in `streamlit_app.py`
- [ ] Streamlit app is redeployed with updated `SCRAPER_WEBHOOK_URL`
- [ ] Sidebar shows 🟢 or 🔴 status indicator
- [ ] Click 🔄 Refresh Data and monitor the log

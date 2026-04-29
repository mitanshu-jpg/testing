# IDSA Webhook — Quick Start Commands

Copy-paste these commands into your Mac terminal to get running.

---

## Step 1: Install Flask

```bash
pip install flask
```

Or to install all updated dependencies:

```bash
cd ~/Desktop/files
pip install -r requirements.txt
```

---

## Step 2: Start Scraper Server (Terminal 1)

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
 * Debug mode: off
```

**⚠️ Leave this terminal open and running.**

---

## Step 3: Start ngrok Tunnel (Terminal 2)

Open a new terminal and run:

```bash
ngrok http 8000
```

**Expected output:**
```
ngrok by @inconshiglovern                                                       (Ctrl+C to quit)

Session Status                online
Account                       you@example.com
Version                       3.X.X
Ngrok Version                 3.X.X
Region                        us
Forwarding                    https://abc123def45.ngrok.io -> http://127.0.0.1:8000
Forwarding                    http://abc123def45.ngrok.io -> http://127.0.0.1:8000

Connections                   ttl     opn     rt1     rt5     p50     p95
                              0       0       0.00    0.00    0.00    0.00
```

**⚠️ Copy the HTTPS forwarding URL** (e.g., `https://abc123def45.ngrok.io`)  
**⚠️ Leave this terminal open and running.**

---

## Step 4: Configure Streamlit App

Edit `streamlit_app.py` and find this line (around line 205):

```python
SCRAPER_WEBHOOK_URL = ""  # e.g., "https://abc123.ngrok.io"
```

Replace it with your ngrok URL:

```python
SCRAPER_WEBHOOK_URL = "https://abc123def45.ngrok.io"  # Paste your ngrok URL here
```

**💡 Tip:** In most editors, use Ctrl+G to go to line 205, or search for `SCRAPER_WEBHOOK_URL`.

---

## Step 5: Deploy Streamlit App

1. Open the Snowflake UI and go to your Streamlit in Snowflake app
2. Upload or paste the updated `streamlit_app.py`
3. Reload the app in your browser

---

## Step 6: Test the Webhook

In the sidebar, you should see a status indicator:

- **🟢 Scraper online** — Great! The webhook is reachable.
- **🔴 Scraper offline** — Check that both terminals (scraper and ngrok) are still running.

Click **🔄 Refresh Data** to test:

```
Expected flow:
1. Button shows "Refreshing knowledge base — this may take 2–3 minutes…"
2. Sidebar shows progress updates
3. After ~30-180 seconds, you see "Last Refresh Log" with details
```

---

## Optional: Test Webhook Manually (curl)

In a new terminal, test your webhook directly:

```bash
# Health check
curl https://abc123def45.ngrok.io/health

# Trigger refresh
curl -X POST https://abc123def45.ngrok.io/refresh \
  -H "Content-Type: application/json" \
  -d '{}'
```

Replace `abc123def45.ngrok.io` with your ngrok URL.

---

## If Something Goes Wrong

### Button is disabled / "SCRAPER_WEBHOOK_URL not configured"
```bash
# Check that streamlit_app.py has your URL set
grep SCRAPER_WEBHOOK_URL ~/Desktop/files/streamlit_app.py
# Should show: SCRAPER_WEBHOOK_URL = "https://abc123def45.ngrok.io"
```

### 🔴 Scraper offline
```bash
# Check Terminal 1 is still running
ps aux | grep "scraper.py --serve"

# Check Terminal 2 is still running
ps aux | grep "ngrok"

# Check ngrok URL (it changes on restart!)
# Look at Terminal 2 and copy the new forwarding URL
```

### Refresh times out / connection error
```bash
# Check Snowflake credentials in .env
cat ~/.env | grep SNOWFLAKE

# Test scraper runs standalone (no server)
python ~/Desktop/files/scraper.py

# If that works but webhook doesn't, check ngrok is running
```

---

## Running Scraper in Standalone Mode (Original Behavior)

If you just need to run the scraper once without the server:

```bash
cd ~/Desktop/files
python scraper.py
```

This scrapes all URLs, truncates the Snowflake table, inserts rows, and exits.  
(This is the same as the original behavior before webhook changes.)

---

## Useful Links

- **ngrok sign up:** https://dashboard.ngrok.com/signup
- **ngrok download:** https://ngrok.com/download
- **Snowflake Streamlit docs:** https://docs.snowflake.com/en/user-guide/ui-snowsight/streamlit

---

## Checklist

- [ ] Flask installed
- [ ] `python scraper.py --serve` running in Terminal 1
- [ ] `ngrok http 8000` running in Terminal 2
- [ ] `SCRAPER_WEBHOOK_URL` set in streamlit_app.py
- [ ] streamlit_app.py redeployed to Snowflake
- [ ] Sidebar shows 🟢 Scraper online
- [ ] Click 🔄 Refresh Data and watch the logs

Done! 🎉

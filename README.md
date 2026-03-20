# 🚀 Alert Engine — Render Deployment Guide
## Free, permanent hosting — step by step

---

## PART 1 — Upload files to GitHub (5 min)

### Step 1.1 — Create a GitHub account
If you don't have one:
- Go to **github.com** → Sign Up → free account

### Step 1.2 — Create a new repository
1. Click the **+** icon (top right) → **New repository**
2. Repository name: `alert-engine`
3. Set to **Private** ← important, your stock list is personal
4. Leave everything else as default
5. Click **Create repository**

### Step 1.3 — Upload your files
1. On the empty repo page, click **"uploading an existing file"** (small link below the heading)
2. Drag and drop ALL these files at once:
   - `alert_engine.py`
   - `requirements.txt`
   - `render.yaml`
   - `stocks.txt`
3. Scroll down → click **Commit changes**

---

## PART 2 — Deploy on Render (5 min)

### Step 2.1 — Create Render account
- Go to **render.com** → Sign Up → **Sign up with GitHub** (easiest)

### Step 2.2 — Create new Web Service
1. On Render dashboard → click **New +** → **Web Service**
2. Click **Connect a repository**
3. If you don't see your repo → click **"Configure account"** and give Render access to your GitHub
4. Select your `alert-engine` repo → click **Connect**

### Step 2.3 — Configure the service
Fill in these fields (most are auto-filled from render.yaml):

| Field | Value |
|---|---|
| Name | `alert-engine` |
| Region | **Singapore** ← closest to India |
| Branch | `main` |
| Runtime | `Python 3` |
| Build Command | `pip install -r requirements.txt` |
| Start Command | `gunicorn --bind 0.0.0.0:$PORT --workers 1 --worker-class gthread --threads 8 --timeout 0 alert_engine:app` |
| Instance Type | **Free** |

### Step 2.4 — Deploy
- Scroll down → click **Create Web Service**
- Render starts building — takes **3–5 minutes** first time
- You'll see logs scrolling — wait for `Deployed` ✅

### Step 2.5 — Get your URL
- At the top of the page you'll see a URL like:
  `https://alert-engine-xxxx.onrender.com`
- Click it — your dashboard is live! 🎉

---

## PART 3 — Stop it from sleeping (5 min)

Render's free tier sleeps after 15 min of no traffic.
Fix: use cron-job.org to ping it every 10 minutes (free).

### Step 3.1
- Go to **cron-job.org** → Sign Up (free)

### Step 3.2
- Dashboard → **Create cronjob**
- Fill in:
  - **Title:** Alert Engine Ping
  - **URL:** `https://your-app-name.onrender.com/health`
    (replace with your actual Render URL)
  - **Execution schedule:** Every **10 minutes**
- Click **Create**

That's it — your app now runs 24/7 for free.

---

## PART 4 — Open on any device

Your dashboard URL works on:
- **Any laptop browser** — just open the URL
- **Phone browser** (Chrome on Android, Safari on iPhone)
- **Share with anyone** — just send them the URL

To get browser notifications on each device:
- Open the URL on that device
- Click **🔔 Enable Alerts** once
- Done — you'll get native notifications on that device

---

## How to add/remove stocks (no redeploy needed)

Open your dashboard URL → right side panel:
- **Add:** type ticker (e.g. `RELIANCE.NS`) + Groww URL → click Add
- **Remove:** click ✕ next to any stock

Changes are instant and survive restarts.

---

## How to update code later

1. Edit files on github.com (click file → pencil icon)
2. Commit the change
3. Render **auto-redeploys** in ~2 minutes

---

## Troubleshooting

| Problem | Fix |
|---|---|
| Build failed | Check Logs tab in Render — usually a package issue |
| App sleeping | Set up cron-job.org ping (Part 3) |
| Stocks not showing | Make sure `stocks.txt` is in your GitHub repo |
| URL not loading | Wait 5 min after first deploy — build takes time |
| `/health` returns error | Check Render logs for Python errors |

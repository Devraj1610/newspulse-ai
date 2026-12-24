# Deploying News Pulse (Vercel + Render + Turso — Free Tier)

This project supports **Vercel** (frontend `index.html` + `/api/*` rewrite proxy) + **Render** (free Docker backend) + **Turso** (free persistent libSQL database & WebP avatar storage).

> When `TURSO_DATABASE_URL` and `TURSO_AUTH_TOKEN` are **not** set locally, the app automatically falls back to local SQLite (`news.db`).

## Step 1: Create a Free Turso Database
1. Sign up at [https://turso.tech](https://turso.tech) (no credit card required).
2. Create a database (e.g. `news-pulse`).
3. Copy two values:
   - **`TURSO_DATABASE_URL`** (e.g. `libsql://news-pulse-<org>.turso.io`)
   - **`TURSO_AUTH_TOKEN`** (create a read/write token in the Turso dashboard)

> All tables (headlines, crypto prices, trends, users, sessions, notifications) and resized `256×256` WebP **profile photos** (`avatar_data` BLOB) are created and migrated automatically on startup.

## Step 2: Deploy the Backend on Render (Free Plan)
1. Push your committed repository to GitHub/GitLab (never commit `.env`, `news.db*`, `bot_events.json`, `uploads/`, or `NewsSystemTemplate_*.txt`).
   - Make sure `db_adapter.py`, `vercel.json`, `render.yaml`, `Dockerfile`, and all `.py` + `index.html` files are committed.
2. In Render, choose **New → Blueprint** and select your repo (uses `render.yaml`, `plan: free`).
3. Fill in these environment variables:
   - `TURSO_DATABASE_URL` = your Turso URL
   - `TURSO_AUTH_TOKEN` = your Turso token
   - `GEMINI_API_KEY` = your Gemini API key *(optional)*
   - `COSMITUDE_USERNAME` / `COSMITUDE_PASSWORD` = your bot credentials *(optional; also set `ENABLE_BOT=true` if used)*
   - Leave `APP_BASE_URL`, `TRUSTED_ORIGINS`, and `PUBLIC_SSE_BASE_URL` blank for a moment until Step 3 gives you the Vercel URL.
4. After deploy finishes, copy your Render URL (e.g. `https://news-pulse-api.onrender.com`).
5. Verify health: open `https://<your-render-url>/api/health` → should show `"gateway": "ok"` and check `https://<your-render-url>/api/config` → `"db_mode": "turso"`.

## Step 3: Deploy the Frontend on Vercel (with `/api/*` Proxy)
1. Edit [vercel.json](vercel.json) and replace `https://REPLACE_WITH_YOUR_RENDER_SERVICE.onrender.com` with your real Render URL, then commit and push.
   - `vercel.json` copies **only** `index.html` into `public/` so no Python source files are ever exposed publicly on Vercel.
   - All `/api/*` requests proxy through Vercel so login cookies stay **same-origin** (`HttpOnly; SameSite=Lax; Secure`).
2. In [Vercel](https://vercel.com), click **Add New → Project**, import the same Git repo, keep defaults (no framework), and click **Deploy**.
3. Copy your Vercel URL (e.g. `https://news-pulse.vercel.app`).

## Step 4: Connect Vercel URL & Direct SSE Back on Render
In Render → your service → **Environment**, set:
- `APP_BASE_URL` = `https://news-pulse.vercel.app`
- `TRUSTED_ORIGINS` = `https://news-pulse.vercel.app`
- `PUBLIC_SSE_BASE_URL` = `https://news-pulse-api.onrender.com` *(lets the browser open `/api/headlines/stream` and `/api/crypto/stream` directly on Render so Vercel proxy timeouts don't kill live updates; if unreachable, the UI automatically falls back to 30s polling)*

Click **Save Changes** (Render redeploys automatically).

## Free-Tier Notes
- **Render free plan** sleeps after ~15 minutes of inactivity (first request takes ~30–60s to wake up).
- **Turso free plan** gives 5 GB storage, 500M reads/mo, and 10M writes/mo. With `CRYPTO_POLL_SECONDS=60` and `CRYPTO_RETENTION_DAYS=7` (set in `render.yaml`), usage stays well within free limits.
- **Keep 1 instance** on Render.

## Local Docker Compose Check (Optional)
```bash
cp .env.example .env
# Set COOKIE_SECURE=false only for plain http://localhost:8080 testing
docker compose up --build -d
```

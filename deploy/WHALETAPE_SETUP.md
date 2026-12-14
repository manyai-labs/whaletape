# WhaleTape — Production Deployment, Telegram Alerts & LLM Setup

This guide covers connecting **LLM API keys**, setting up **Telegram automated confluence & whale alerts**, connecting external **MCP** clients, and deploying **WhaleTape** to a VPS with Docker Compose + nginx + TLS.

---

## 1. Local Dev Quickstart (`.env`)

`./dev-local serve` sources `.env.dev`, which loads `.env` from the repo root (both `.env` and `.env.dev` are gitignored — never commit secrets).

You can configure **Claude (Anthropic)**, **OpenAI**, **OpenRouter**, and **Venice AI** (plus Gemini/Ollama) **side-by-side** in `.env` and switch between them live inside the Whales **`AI`** drawer (or leave on `Auto` for automatic failover across all configured keys):

```bash
# --- Telegram Bot (from @BotFather) ---
TRADOOR_TELEGRAM_TOKEN="123456789:AA..."

# --- Default LLM Provider: auto | anthropic | openai | openrouter | venice | gemini | ollama ---
TRADOOR_LLM_PROVIDER="auto"

# Claude (Anthropic) — also accepts ANTHROPIC_API_KEY
TRADOOR_ANTHROPIC_API_KEY="sk-ant-..."
# TRADOOR_ANTHROPIC_MODEL="claude-sonnet-5-5"

# OpenAI — also accepts OPENAI_API_KEY
TRADOOR_OPENAI_API_KEY="sk-..."
# TRADOOR_OPENAI_MODEL="gpt-6.2-sol"
# TRADOOR_OPENAI_REASONING_EFFORT="medium"

# OpenRouter — also accepts OPENROUTER_API_KEY
TRADOOR_OPENROUTER_API_KEY="sk-or-v1-..."
# TRADOOR_OPENROUTER_MODEL="anthropic/claude-sonnet-4"

# Venice AI (https://api.venice.ai/api/v1) — also accepts VENICE_API_KEY
TRADOOR_VENICE_API_KEY="..."
# TRADOOR_VENICE_MODEL="deepseek-v4-1-flash-1017-uncensored"

# Minimum minutes between automated confluence alerts per coin (bypassed on bias flip)
TRADOOR_CONFLUENCE_COOLDOWN_MIN="15"
```

> **Using local Ollama (zero API key)?** Set:
> ```bash
> TRADOOR_OLLAMA_BASE_URL="http://127.0.0.1:11434/v1"
> TRADOOR_OLLAMA_MODEL="llama3.1:8b"
> ```

Restart the local dev service to apply changes:

```bash
systemctl --user restart tradoor-dev.service
```

Verify readiness (no secrets are ever returned):

```bash
curl -s http://127.0.0.1:8082/api/whales/ai/status | jq
```

---

## 2. Connect Telegram Bot (No Public Webhook Needed)

WhaleTape uses Telegram **long polling**, so Telegram alerts work identically on a local workstation and a production VPS with zero inbound port forwarding.

1. Open **@BotFather** in Telegram and run `/newbot`.
2. Copy the bot token (`123456789:AA...`) into `TRADOOR_TELEGRAM_TOKEN` in `.env.dev` (local) or `/var/www/tradoor/.env` (VPS) and restart the server.
3. Open WhaleTape in your browser → **Settings → Telegram** → click **Link Telegram** → press **Start** in the Telegram chat that opens.
4. Open the **Whales** panel:
   - Click the **Filter** icon → set a **Telegram Whale Alert** threshold (e.g. `≥ $250K`) for BTC / ETH / SOL to opt each coin into both **single mega-whale alerts** and **automated multi-pillar Confluence Alerts**.
   - Open the **`AI`** tab in the Whales panel and click **`Test Alert`** to send an immediate `[TEST]` confluence brief (with AI read if an LLM key is set) directly to your Telegram chat.

---

## 3. Connect External LLM Clients via Native MCP (`/api/mcp`)

WhaleTape exposes a strictly **read-only Streamable HTTP MCP JSON-RPC 2.0** server at `/api/mcp` with **12 tools**:
- Whale &amp; orderflow: `get_market_brief`, `scan_confluence`, `list_active_slicers`, `get_whale_levels`, `get_oi_nlns`, `get_funding_and_liq_map`, `get_recent_whale_events`
- Desk &amp; intelligence: `get_news_radar`, `get_paper_trades`, `get_ai_trader`, `get_market_maker`, `get_daily_report`

On proxied public hosts, `/api/mcp` requires operator authentication (`Authorization: Bearer <TRADOOR_DECISION_ADMIN_TOKEN or TRADOOR_ADMIN_KEY>` or a linked session). Localhost loopback clients work without extra headers:

```json
{
  "mcpServers": {
    "tradoor-whales": {
      "type": "http",
      "url": "http://127.0.0.1:8082/api/mcp"
    }
  }
}
```

You can also click **Copy MCP URL** in the Whales panel **`CTX`** drawer.

---

## 4. Production VPS Deployment (Docker Compose + nginx + TLS)

### Prerequisites
- Ubuntu/Debian VPS (2+ vCPU, 4+ GB RAM, Docker + Compose plugin, nginx + `libnginx-mod-http-brotli-static`, Certbot)

### Steps
1. **Prepare `/var/www/tradoor`:**
   ```bash
   sudo mkdir -p /var/www/tradoor
   cp deploy/compose.yml /var/www/tradoor/compose.yml
   cp deploy/env.example /var/www/tradoor/.env
   chmod 600 /var/www/tradoor/.env
   ```
2. **Edit `/var/www/tradoor/.env`:**
   - Generate secrets: `openssl rand -hex 24` for `POSTGRES_PASSWORD`, `openssl rand -hex 32` for `TRADOOR_ADMIN_KEY`.
   - Set `TRADOOR_SITE_URL=https://your-domain.com` (adds clickable chart deep-links in Telegram alerts).
   - Set `TRADOOR_TELEGRAM_TOKEN=...`, optional `TRADOOR_LLM_*` keys, and optional System-1 Decision API settings (`TRADOOR_DECISION_MODE=shadow`, `TRADOOR_JEV_API_KEY=...`, `TRADOOR_DECISION_ADMIN_TOKEN=...`).
   - Set `TRADOOR_PRIVATE_DESK=true` if you want read-only desk panels (`/api/ai-trader`, `/api/market-maker`, `/api/paper-trades`, `/api/news/status`) gated behind operator auth on public hosts.
   - Linked Telegram chats support interactive Q&A plus `/brief`, `/scan`, `/levels`, `/eval` (alias `/stats`), `/mm`, `/ai`, `/watch`, `/model`, `/kill`, `/clear`, and `/help`.
3. **Build & start containers:**
   ```bash
   docker build -t tradoor:latest .
   cd /var/www/tradoor
   docker compose up -d
   ```
   - `postgres` runs PostgreSQL 18 on the internal Compose network only.
   - `server` applies all SQL migrations automatically on startup (`V1..V67`, including `whale_decision_eval`, News Radar, AI Trader, Paper Risk, and Market Maker tables) and binds `127.0.0.1:8080`.
   - `web` copies the precompressed static frontend (`br` + `gz`) into `/var/www/tradoor/web` for nginx.
   - Backups: install `deploy/systemd/tradoor-backup.service` and `deploy/systemd/tradoor-backup.timer` (powered by `scripts/backup-postgres.sh`, supporting both local `pg_dump` and Docker Compose backups + `--restore <file>`).
   - Live execution (`TRADOOR_LIVE_EXEC`): defaults to `off` (strictly paper-only). Only enable `dry_run`, `testnet`, or `live` (requires `TRADOOR_LIVE_CONFIRM=I_ACCEPT_REAL_LOSSES` plus explicit strategy allowlist and notional/daily-loss caps) once paper metrics justify micro-capital deployment. Use `POST /api/live-exec/kill` or Telegram `/kill` as an immediate emergency stop.
4. **Configure nginx + Cloudflare origin lock-down + TLS:**
   ```bash
   sudo cp deploy/nginx/tradoor.conf /etc/nginx/sites-available/tradoor
   sudo cp deploy/nginx/security-headers.conf /etc/nginx/snippets/tradoor-security-headers.conf
   sudo cp deploy/nginx/cloudflare-only.conf /etc/nginx/snippets/tradoor-cloudflare-only.conf
   sudo cp deploy/nginx/http.conf /etc/nginx/conf.d/tradoor.conf
   sudo sed -i 's/tradoor.example.com/your-domain.com/g' /etc/nginx/sites-available/tradoor
   sudo ln -sf /etc/nginx/sites-available/tradoor /etc/nginx/sites-enabled/tradoor
   sudo nginx -t && sudo systemctl reload nginx
   sudo certbot --nginx -d your-domain.com
   ```
   - `deploy/nginx/cloudflare-only.conf` restricts origin access to Cloudflare's published IPv4/IPv6 ranges plus loopback (`deny all`), preventing direct-origin `CF-Connecting-IP` spoofing. Refresh periodically via `sudo ./deploy/nginx/update-cloudflare-ips.sh` (or a weekly systemd timer / cron).
   - `deploy/nginx/tradoor.conf` includes unbuffered proxy rules for `/api/whales/live` SSE, `/api/relay/ws` WebSockets, and `/api/mcp`.
   - **Security note:** If you are **not** behind Cloudflare, remove `include snippets/tradoor-cloudflare-only.conf;` and stop forwarding `CF-Connecting-IP`. On public hosts, `PATCH /api/whales/decisions/mode` requires either `TRADOOR_DECISION_ADMIN_TOKEN` (`Authorization: Bearer ...`) or a linked Telegram/Discord owner account. Consider gating `/api/mcp` with Cloudflare Access or IP allowlisting.
5. **Verify production health:**
   ```bash
   curl -fsS https://your-domain.com/api/health
   curl -fsS https://your-domain.com/api/whales/ai/status
   curl -fsS https://your-domain.com/api/whales/decisions/eval?hours=72
   ```

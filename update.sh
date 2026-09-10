#!/bin/bash
# Sync Item dashboard from Databricks Workspace — DATA/CODE SEPARATED (KP 보안 정책).
#   - 데이터(item_data.json.gz): /api/ingest → KP Postgres (레포에 커밋 안 함)
#   - 코드(index.html, 데이터 0): KP 레포 commit → auto-deploy
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
cd /Users/kim_yeong/my-project/pubgm-jp-item

WS_DIR="/Workspace/PUBGM JP Services Dept/05. PUBGM JP Item"
WS_DATA="$WS_DIR/item_data.json.gz"
WS_HTML="$WS_DIR/index.html.gz"       # code-only (gzipped)
DATA_GZ="dist/item_data.json.gz"
HTML_GZ="dist/index.html.gz"
HTML_OUT="dist/index.html"
LAST_SYNC=".last_sync_mtime"
LOCK_FILE="/tmp/pubgm-jp-item-running.lock"
KP_REPO="/Users/kim_yeong/my-project/kp-repos/pubgm-jp-item-v2"
DASH_KEY="item"

[ -f .ingest.env ] && . ./.ingest.env

if [ -f "$LOCK_FILE" ]; then
  OLD_PID=$(cat "$LOCK_FILE"); if kill -0 "$OLD_PID" 2>/dev/null; then exit 0; fi; rm -f "$LOCK_FILE"
fi
echo $$ > "$LOCK_FILE"; trap "rm -f $LOCK_FILE" EXIT

if ! curl -sf --max-time 5 "https://krafton-hq.cloud.databricks.com" -o /dev/null 2>/dev/null; then exit 0; fi

unset DATABRICKS_TOKEN
CUR_WS=$(databricks workspace get-status "$WS_DATA" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('modified_at',0))" 2>/dev/null)
LAST_WS=$(cat "$LAST_SYNC" 2>/dev/null || echo 0)
if [ -z "$CUR_WS" ] || [ "$CUR_WS" = "0" ]; then echo "$(date): Cannot get workspace mtime, skipping."; exit 0; fi
if [ "$CUR_WS" = "$LAST_WS" ]; then exit 0; fi

mkdir -p dist
echo "$(date): Workspace data updated ($LAST_WS -> $CUR_WS), fetching..."
databricks workspace export "$WS_DATA" --file "$DATA_GZ" --format AUTO
databricks workspace export "$WS_HTML" --file "$HTML_GZ" --format AUTO
if [ ! -s "$DATA_GZ" ]; then echo "$(date): ERROR — data download failed"; exit 1; fi

# ── 1) 데이터: /api/ingest 업로드 (gzip 원시 바이트, 시크릿 인증) ──
if [ -z "$APP_URL" ] || [ -z "$INGEST_SECRET" ]; then
  echo "$(date): WARN — APP_URL/INGEST_SECRET 미설정. 데이터 업로드 건너뜀."
else
  CODE=$(curl -sS -o /tmp/item_ingest_resp.txt -w '%{http_code}' --max-time 120 -X POST \
    "$APP_URL/api/ingest?key=$DASH_KEY" \
    -H "x-ingest-secret: $INGEST_SECRET" -H "Content-Type: application/octet-stream" \
    --data-binary "@$DATA_GZ")
  if [ "$CODE" = "200" ]; then
    echo "$(date): Data ingested → Postgres ($(wc -c < $DATA_GZ) bytes gz). $(cat /tmp/item_ingest_resp.txt)"
  else
    echo "$(date): ERROR — ingest failed HTTP $CODE: $(cat /tmp/item_ingest_resp.txt)"; exit 1
  fi
fi

# ── 2) 코드(index.html, 데이터 없음): 변경 시에만 KP 레포 commit ──
if [ -s "$HTML_GZ" ]; then
  gunzip -f -c "$HTML_GZ" > "$HTML_OUT"
  if grep -qE '"item_id"|ITEM_DATA = \[' "$HTML_OUT"; then
    echo "$(date): SECURITY ABORT — index.html 에 데이터 누출 감지, 중단"; exit 1
  fi
  if [ -d "$KP_REPO/.git" ]; then
    cp "$HTML_OUT" "$KP_REPO/public/index.html"
    git -C "$KP_REPO" add public/index.html
    if git -C "$KP_REPO" diff --cached --quiet; then
      echo "$(date): KP repo code unchanged, skipping push."
    else
      git -C "$KP_REPO" commit -q -m "Update dashboard code $(date +%F)" \
        && git -C "$KP_REPO" push -q origin main \
        && echo "$(date): Pushed code to KP repo → auto-deploy." \
        || echo "$(date): ERROR — KP commit/push failed."
    fi
  fi
fi

echo "$CUR_WS" > "$LAST_SYNC"

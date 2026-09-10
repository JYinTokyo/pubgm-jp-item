# Codex Handoff — pubgm-jp-item current dashboard state

Updated: 2026-06-12 JST

## JY.md check

Read `/Users/kim_yeong/my-project/JY.md` before updating this file.

Important current context from `JY.md`:

- Current Work is now **4 dashboards migrated from Cloudflare Workers to Databricks Workspace hosting**.
- Cloudflare Workers were deleted for security reasons. Do **not** restore or redeploy Cloudflare assets unless the user explicitly asks.
- Item dashboard workspace folder:
  - `/Workspace/PUBGM JP Services Dept/05. PUBGM JP Item`
- Item Databricks Job ID:
  - `1021548763641022`
- Job schedule:
  - monthly, day 1, 09:00 JST
- Current operating model:
  - Databricks Job runs notebook and writes workspace `index.html.gz`.
  - Local Mac `update.sh` only checks workspace mtime and downloads/gunzips the latest `index.html.gz` when changed.
  - Local `generate.py` / `template.html` remain source-of-truth inputs that should be pushed to Workspace by Claude Code when ready.
- Future change flow per project context:
  1. Edit local `generate.py` / `template.html` / support files.
  2. Push to Databricks Workspace with `databricks workspace import ... --overwrite`.
  3. Run Job ID `1021548763641022` or wait for next schedule.
  4. Local cron fetches workspace output to `dist/index.html`.

## User instruction

- User originally asked Codex to fix the two bugs in `CODEX_HANDOFF_item_acq_bugs.md`.
- User later reported: "모든 버튼이 안먹혀".
- User explicitly said: "배포하지마, 다 내렸어".
- Given current `JY.md`, "deploy" should not mean Cloudflare. Cloudflare is gone. Any publication path is Databricks Workspace push/job run, and should be handled only if user explicitly asks.

## Current filesystem state observed by Codex

`pubgm-jp-item` no longer contains the old Cloudflare files:

- `worker.js` deleted
- `wrangler.toml` deleted

New/changed migration-related files exist:

- `item_notebook.py`
- `.last_sync_mtime`
- `dist/index.html.gz`
- `update.sh` now syncs from Databricks Workspace instead of running `python3 generate.py` / `wrangler deploy`

Current local dirty status at handoff time:

```text
 M dist/index.html
 M generate.py
 M template.html
 M update.sh
 D worker.js
 D wrangler.toml
?? .last_sync_mtime
?? "5.13 Item.xlsx"
?? Spin.xlsx
?? dist/index.html.gz
?? item_notebook.py
?? CODEX_HANDOFF_current_item_dashboard.md
```

Do not revert the migration-related deletions/changes unless user explicitly asks.

## Codex fixes still present in local files

Verified by `rg` after reading `JY.md`:

### Item acquisition / crate mapping bug

In `generate.py`:

- `SQL_BOX_ITEM_FLOW` and `SQL_BOX_DEPOT_MAP` contain `AND CAST(duration AS INT) <= 30`.
- Recent itemflow acquisition queries are batched:
  - `Querying recent all-sale acquisitions (itemflow, batched by launch month)...`
  - `Querying recent all-sale acquisitions cur-month (itemflow, batched by launch month)...`
- Existing resale spin candidates are reused:
  - `Reusing resale spin candidates from existing dashboard (...)`
- `ITEM_CRATE_QUICK` is still generated.

In `template.html`:

- `ITEM_CRATE_QUICK` is used only as final fallback when no sale history exists.
- Bad fallback from missing item acquisition data to crate buyer counts was removed from first-sale acquisition logic.
- `CRATE_LV_HIST` remains available for crate buyer / UC context, but should not be treated as item acquirer data.

Original verification from Codex local generation:

```json
{
  "ITEM_CRATE_QUICK[1406020]": {
    "crate": "Masters CRATE",
    "launch": "2026-03-14"
  },
  "ITEM_HISTORY[1406020]": [
    {
      "crate": "Masters CRATE",
      "start": "2026-03-14",
      "duration": 48,
      "score": 4.36,
      "end_date": "2026-05-01"
    }
  ],
  "prevTotal": 87,
  "curTotal": 96,
  "has42Quick": false,
  "has42History": false
}
```

This means the previous fake `4.2周年庆宝箱` mapping and crate-buyer fallback values are no longer expected.

### Button freeze / all buttons not working

Root cause found by Codex:

- `ITEM_DATA` grew to about `26,265` rows.
- Tab 1 tried to render every matching row into DOM on initial load.
- This blocked the browser main thread and made the page appear frozen / buttons unresponsive.

Fixes in `template.html` and current `dist/index.html`:

- Added:
  - `MAX_ITEM_RENDER_ROWS = 500`
  - `isSpinRow = d => d.lv_uc == null`
- Tab 1 still filters/sorts full data, but renders only first 500 rows.
- Count text now shows total + rendered count, e.g.:
  - `총 26,265건 · 500건 표시`
- Fixed spin filter detection from old `crate.startsWith('Spin-')` to `lv_uc == null`.
- Fixed item ID search by using `String(d.item_id || '').toLowerCase()`.

Browser verification done by Codex with local headless Chrome:

```json
{
  "rows": 500,
  "countText": "총 26,265건 · 500건 표시",
  "tabClick": true,
  "langClick": "Item Popularity",
  "spinClick": "rgb(108, 99, 255)",
  "gradeClick": "bold"
}
```

## Migration-specific follow-up needed

Because `JY.md` says Databricks Workspace is now production, Claude Code should check whether the local fixes need to be pushed into Workspace:

- `generate.py`
- `template.html`
- possibly `item_notebook.py` if wrapper needs to reference updated paths/env vars

Recommended Claude Code review checklist:

1. Confirm local `template.html` 500-row cap is acceptable, or replace with pagination/virtual scrolling.
2. Confirm `generate.py` shortcuts are acceptable in Databricks Serverless notebook mode:
   - existing `dist/index.html` const reuse
   - existing resale spin candidate reuse
   - hidden gold ownership reuse
3. Confirm env override support works with `item_notebook.py`:
   - `ITEM_OWNERS_CACHE`
   - `ITEM_SPIN_XLSX`
   - `ITEM_ITEM_XLSX`
   - `ITEM_TEMPLATE`
   - `ITEM_DIST_DIR`
4. Confirm `dist/index.html.gz` in local workspace is from Databricks sync and should not be manually edited as source of truth.
5. If user wants the fix live in Databricks, push source files to Workspace and run Job `1021548763641022`.

## Do not do

- Do not run `npx wrangler deploy`.
- Do not recreate `worker.js` / `wrangler.toml`.
- Do not update `JY.md` automatically unless user explicitly asks.
- Do not overwrite migration work in `update.sh`.


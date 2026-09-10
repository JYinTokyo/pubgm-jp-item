#!/usr/bin/env python3
import json, os, sys, urllib.request, urllib.error, http.client, time, ssl, calendar, re, gzip
from datetime import datetime, timedelta

DATABRICKS_HOST = "https://krafton-hq.cloud.databricks.com"
WAREHOUSE_ID    = "e87bfc435cb9ad4e"

def get_token():
    env_file = os.path.join(os.path.dirname(__file__), '.env')
    if os.path.exists(env_file):
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if line.startswith('DATABRICKS_TOKEN='):
                    return line.split('=', 1)[1].strip().strip('"\'')
    return os.environ.get('DATABRICKS_TOKEN', '')

CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE

def api(token, path, method='GET', body=None):
    req = urllib.request.Request(
        f'{DATABRICKS_HOST}/api/2.0/sql/{path}',
        data=json.dumps(body).encode() if body else None,
        headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'},
        method=method
    )
    try:
        with urllib.request.urlopen(req, context=CTX) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        print(f"HTTP {e.code}: {e.read().decode()}", file=sys.stderr); raise

MAX_POLL_SECONDS = 7200  # 2시간 초과 시 재시도

def run_query(token, sql, retries=5):
    for attempt in range(retries):
        try:
            result = api(token, 'statements', 'POST', {'statement': sql, 'warehouse_id': WAREHOUSE_ID, 'wait_timeout': '0s'})
            stmt_id = result['statement_id']
            poll_errors = 0
            poll_start = time.time()
            timed_out = False
            while result.get('status', {}).get('state') in ('PENDING', 'RUNNING'):
                if time.time() - poll_start > MAX_POLL_SECONDS:
                    try:
                        api(token, f'statements/{stmt_id}/cancel', 'POST', {})
                    except Exception:
                        pass
                    timed_out = True
                    break
                time.sleep(5)
                try:
                    result = api(token, f'statements/{stmt_id}')
                    poll_errors = 0
                except (urllib.error.HTTPError, urllib.error.URLError, OSError, http.client.IncompleteRead) as pe:
                    poll_errors += 1
                    if poll_errors <= 10:
                        print(f"Poll error ({poll_errors}/10): {pe} — 재시도...", file=sys.stderr)
                        time.sleep(30 if isinstance(pe, http.client.IncompleteRead) else 10)
                    else:
                        raise
            if timed_out:
                if attempt < retries - 1:
                    wait = 30 * (attempt + 1)
                    print(f"Query timeout ({MAX_POLL_SECONDS}s) — {wait}초 후 재시도 ({attempt+1}/{retries})...", file=sys.stderr)
                    time.sleep(wait)
                    continue
                else:
                    print(f"Query timeout: {retries}회 재시도 모두 실패", file=sys.stderr); sys.exit(1)
            state = result.get('status', {}).get('state')
            if state == 'SUCCEEDED':
                cols = [c['name'] for c in result['manifest']['schema']['columns']]
                return [dict(zip(cols, row)) for row in result.get('result', {}).get('data_array', [])]
            elif state == 'CLOSED' and attempt < retries - 1:
                wait = 20 * (attempt + 1)
                print(f"Statement CLOSED — {wait}초 후 재시도 ({attempt+1}/{retries})...", file=sys.stderr)
                time.sleep(wait)
                continue
            else:
                print(f"Query failed: {result.get('status')}", file=sys.stderr); sys.exit(1)
        except (urllib.error.HTTPError, urllib.error.URLError, OSError, http.client.IncompleteRead) as e:
            code = getattr(e, 'code', 0)
            is_retryable = (code in (500, 502, 503, 504)
                            or isinstance(e, (urllib.error.URLError, OSError, http.client.IncompleteRead)))
            if is_retryable and attempt < retries - 1:
                wait = 20 * (attempt + 1)
                print(f"연결 오류 ({e}) — {wait}초 후 재시도 ({attempt+1}/{retries})...", file=sys.stderr)
                time.sleep(wait)
            else:
                raise

# ── SQL 1-A: 상자 인기 아이템 — main.pubgm_bi.pubgm_economy_gacha_popularity_daily 의 pop_score_i 사용
# banner_id = ChestID (crate). 다수결 매핑은 그대로 유지 (crate 이름 ↔ ChestID 브릿지).
SQL_CRATE_ITEMS = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date, duration, total_amount, total_user, std_dt,
    lv1_amount, lv2_amount, lv3_amount, lv4_amount, lv5_amount, lv6_amount, lv7_amount,
    popular1_item, popular2_item, popular3_item
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP'
    AND crate NOT LIKE '%KR'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
chest_map AS (
  -- Authoritative banner_id(ChestID) -> crate name mapping injected from `Crate id.xlsx`
  -- (物品id = banner_id, 商品名称 = crate). Replaces the old heuristic (popular-item majority
  -- vote over interesting_item) that mis-assigned items (e.g. 1407618 -> wrong 跑车宝箱).
  SELECT crate, CAST(ChestID AS BIGINT) AS ChestID
  FROM (VALUES {CHEST_MAP_VALUES}) AS t(ChestID, crate)
),
pop AS (
  SELECT banner_id AS ChestID, item_id,
    MAX(pop_score_i) AS pop_score,
    MAX(unique_users_i) AS item_users
  FROM main.pubgm_bi.pubgm_economy_gacha_popularity_daily
  WHERE banner_type = 'crate'
  GROUP BY banner_id, item_id
)
SELECT p.item_id, cm.crate AS crate_name, CAST(cm.launch_chest_date AS STRING) AS launch_chest_date, cm.duration,
  COALESCE(pi.japanese, mi.item_name_jp, '') AS japanese,
  COALESCE(pi.korean,   mi.item_name_kr, '') AS korean,
  COALESCE(pi.english,  mi.item_name_en, '') AS english,
  COALESCE(CAST(pi.grade AS STRING), CAST(mi.item_color_level AS STRING), '') AS grade,
  p.pop_score AS popular_score,
  p.pop_score / NULLIF(cm.duration, 0) AS score_daily,
  cm.total_amount AS total_sales_uc,
  COALESCE(p.item_users, cm.total_user) AS total_user,
  CAST(cm.std_dt AS STRING) AS last_dt,
  COALESCE(cm.lv1_amount,0) AS lv1_uc, COALESCE(cm.lv2_amount,0) AS lv2_uc,
  COALESCE(cm.lv3_amount,0) AS lv3_uc, COALESCE(cm.lv4_amount,0) AS lv4_uc,
  COALESCE(cm.lv5_amount,0) AS lv5_uc, COALESCE(cm.lv6_amount,0) AS lv6_uc,
  COALESCE(cm.lv7_amount,0) AS lv7_uc
FROM pop p
JOIN chest_map chm ON chm.ChestID = p.ChestID
JOIN crate_meta cm ON cm.crate = chm.crate
-- pubgm_item은 커버리지 누락(예: 1407618 세트) 있음 → LEFT JOIN + meta_item(완전한 메타)로 grade/이름 fallback
LEFT JOIN pubgm_mart.pubgm_item pi ON pi.itemid = p.item_id
LEFT JOIN (
  SELECT item_id,
    MAX(item_name_jp) AS item_name_jp, MAX(item_name_kr) AS item_name_kr,
    MAX(item_name_en) AS item_name_en, MAX(item_color_level) AS item_color_level
  FROM log_pubgm_meta.meta_item GROUP BY item_id
) mi ON mi.item_id = p.item_id
WHERE TRY_CAST(COALESCE(CAST(pi.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%トークン%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%コイン%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%かけら%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%塗装液%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%ビーズ%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%銃器部品%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%銃器クレート%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%スプレー%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%ドン勝メダル%'
  AND COALESCE(pi.japanese, mi.item_name_jp, '') NOT LIKE '%パラシュートスモーク%'
  AND COALESCE(pi.english, mi.item_name_en, '') NOT LIKE '%batch%'
  AND COALESCE(pi.english, mi.item_name_en, '') NOT LIKE '%Spray%'
  AND p.pop_score IS NOT NULL
ORDER BY p.pop_score DESC
"""

# ── SQL 1-A2: 상자별 과금 레벨 구매 유저수 (판매 직전 캘린더 월 기준, user_use_uc_info) ──
# Monthly KPI 와 동일 방식: SUM(pay_amt_Today) over previous calendar month → bucket
SQL_CRATE_LV_HIST = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date,
    DATE_FORMAT(ADD_MONTHS(launch_chest_date, -1), 'yyyy-MM') AS prev_month_str
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP'
    AND crate NOT LIKE '%KR'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
purchases AS (
  SELECT u.product, u.vopenid, SUM(CAST(u.amount AS BIGINT)) AS uc
  FROM pubgm_mart.user_use_uc_info u
  JOIN crate_meta cm ON u.product = cm.crate
    AND u.std_dt >= cm.launch_chest_date AND u.std_dt <= cm.end_date
  WHERE u.country = 'JP'
  GROUP BY u.product, u.vopenid
),
prev_calendar_pay AS (
  SELECT p.vopenid, cm.crate,
    SUM(COALESCE(p.pay_amt_Today, 0)) AS prev_month_revenue
  FROM pubgm_mart.purchasing_power_user p
  JOIN crate_meta cm ON SUBSTR(p.std_dt, 1, 7) = cm.prev_month_str
  WHERE p.country = 'JP'
  GROUP BY p.vopenid, cm.crate
)
SELECT pu.product AS crate,
  CASE
    WHEN COALESCE(pcp.prev_month_revenue, 0) <= 0  THEN 'Non-Paid'
    WHEN pcp.prev_month_revenue <= 1200  THEN 'Lv_1'
    WHEN pcp.prev_month_revenue <= 3000  THEN 'Lv_2'
    WHEN pcp.prev_month_revenue <= 6000  THEN 'Lv_3'
    WHEN pcp.prev_month_revenue <= 18000 THEN 'Lv_4'
    WHEN pcp.prev_month_revenue <= 30000 THEN 'Lv_5'
    WHEN pcp.prev_month_revenue <= 60000 THEN 'Lv_6'
    ELSE 'Lv_7'
  END AS pay_level,
  COUNT(DISTINCT pu.vopenid) AS acquirers,
  SUM(pu.uc) AS total_uc
FROM purchases pu
LEFT JOIN prev_calendar_pay pcp ON pu.vopenid = pcp.vopenid AND pu.product = pcp.crate
GROUP BY pu.product, pay_level
ORDER BY pu.product, pay_level
"""

# ── SQL 1-A2b: 상자별 과금 레벨 구매 유저수 (판매 당월 캘린더 기준) ──────────────────
SQL_CRATE_LV_HIST_CUR = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date,
    DATE_FORMAT(launch_chest_date, 'yyyy-MM') AS cur_month_str
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP'
    AND crate NOT LIKE '%KR'
    AND launch_chest_date >= DATE_SUB(CURRENT_DATE(), 730)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
purchases AS (
  SELECT u.product, u.vopenid
  FROM pubgm_mart.user_use_uc_info u
  JOIN crate_meta cm ON u.product = cm.crate
    AND u.std_dt >= cm.launch_chest_date AND u.std_dt <= cm.end_date
  WHERE u.country = 'JP'
  GROUP BY u.product, u.vopenid
),
cur_calendar_pay AS (
  SELECT p.vopenid, cm.crate,
    SUM(COALESCE(p.pay_amt_Today, 0)) AS cur_month_revenue
  FROM pubgm_mart.purchasing_power_user p
  JOIN crate_meta cm ON SUBSTR(p.std_dt, 1, 7) = cm.cur_month_str
  WHERE p.country = 'JP'
  GROUP BY p.vopenid, cm.crate
)
SELECT pu.product AS crate,
  CASE
    WHEN COALESCE(ccp.cur_month_revenue, 0) <= 0  THEN 'Non-Paid'
    WHEN ccp.cur_month_revenue <= 1200  THEN 'Lv_1'
    WHEN ccp.cur_month_revenue <= 3000  THEN 'Lv_2'
    WHEN ccp.cur_month_revenue <= 6000  THEN 'Lv_3'
    WHEN ccp.cur_month_revenue <= 18000 THEN 'Lv_4'
    WHEN ccp.cur_month_revenue <= 30000 THEN 'Lv_5'
    WHEN ccp.cur_month_revenue <= 60000 THEN 'Lv_6'
    ELSE 'Lv_7'
  END AS pay_level,
  COUNT(DISTINCT pu.vopenid) AS acquirers
FROM purchases pu
LEFT JOIN cur_calendar_pay ccp ON pu.vopenid = ccp.vopenid AND pu.product = ccp.crate
GROUP BY pu.product, pay_level
ORDER BY pu.product, pay_level
"""

# ── SQL 1-A3: 스핀별 과금 레벨 유저수 (spin_kpi_stat, JP 기준, 평생 과금 레벨) ────────
SQL_SPIN_LV_HIST = """
SELECT spin_contents, spin_type, launch_spin_date AS launch,
  lv1_user, lv1_amount, lv2_user, lv2_amount, lv3_user, lv3_amount,
  lv4_user, lv4_amount, lv5_user, lv5_amount, lv6_user, lv6_amount,
  lv7_user, lv7_amount
FROM pubgm_mart.spin_kpi_stat
WHERE country = 'JP'
QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
ORDER BY launch_spin_date
"""

# ── SQL 1-A5b: 스핀별 과금레벨 유저수 (판매 직전 캘린더 월 기준) ─────────────────────
# Monthly KPI 와 동일: SUM(pay_amt_Today) over previous calendar month → bucket
SQL_SPIN_LV_HIST_PREV = """
WITH spin_meta AS (
  SELECT CAST(spin_contents AS STRING) AS spin_id,
    spin_type,
    launch_spin_date AS launch,
    DATE_ADD(launch_spin_date, CAST(duration AS INT)) AS end_date,
    DATE_FORMAT(ADD_MONTHS(launch_spin_date, -1), 'yyyy-MM') AS prev_month_str
  FROM pubgm_mart.spin_kpi_stat
  WHERE country = 'JP'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
),
spin_txns AS (
  SELECT sm.spin_id, sm.spin_type, sm.launch, sm.prev_month_str,
    CAST(s.vopenid AS STRING) AS vopenid,
    ABS(COALESCE(CAST(s.realchg AS DOUBLE), 0)) AS uc_used
  FROM pubgm_mart.user_uc_chg_subreason_info s
  JOIN spin_meta sm ON CAST(s.subreason AS BIGINT) = CAST(sm.spin_id AS BIGINT)
    AND s.std_dt >= sm.launch AND s.std_dt <= sm.end_date
  WHERE s.addorreduce = 0
),
prev_calendar_pay AS (
  SELECT CAST(p.vopenid AS STRING) AS vopenid, sm.spin_id,
    SUM(COALESCE(p.pay_amt_Today, 0)) AS prev_month_revenue
  FROM pubgm_mart.purchasing_power_user p
  JOIN spin_meta sm ON SUBSTR(p.std_dt, 1, 7) = sm.prev_month_str
  WHERE p.country = 'JP'
  GROUP BY p.vopenid, sm.spin_id
)
SELECT t.spin_id AS spin_contents, t.spin_type, t.launch,
  CASE
    WHEN COALESCE(pcp.prev_month_revenue, 0) <= 0  THEN 'Non-Paid'
    WHEN pcp.prev_month_revenue <= 1200  THEN 'Lv_1'
    WHEN pcp.prev_month_revenue <= 3000  THEN 'Lv_2'
    WHEN pcp.prev_month_revenue <= 6000  THEN 'Lv_3'
    WHEN pcp.prev_month_revenue <= 18000 THEN 'Lv_4'
    WHEN pcp.prev_month_revenue <= 30000 THEN 'Lv_5'
    WHEN pcp.prev_month_revenue <= 60000 THEN 'Lv_6'
    ELSE 'Lv_7'
  END AS pay_level,
  COUNT(DISTINCT t.vopenid) AS users,
  CAST(SUM(t.uc_used) AS BIGINT) AS total_uc
FROM spin_txns t
LEFT JOIN prev_calendar_pay pcp ON t.vopenid = pcp.vopenid AND t.spin_id = pcp.spin_id
GROUP BY t.spin_id, t.spin_type, t.launch, pay_level
ORDER BY t.launch, t.spin_id
"""

# ── SQL 1-A4: 상자별 과금 레벨 유저수 (crate_kpi_info, JP 기준, 평생 과금 레벨) ────────
# SQL_CRATE_LV_HIST에서 user_use_uc_info 데이터가 없는 오래된 상자 보완용
SQL_BOX_LV_HIST = """
WITH box_latest AS (
  SELECT crate,
    lv1_user, lv1_amount, lv2_user, lv2_amount, lv3_user, lv3_amount,
    lv4_user, lv4_amount, lv5_user, lv5_amount, lv6_user, lv6_amount,
    lv7_user, lv7_amount
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP'
    AND crate NOT LIKE '%KR'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
)
SELECT crate,
  lv1_user, lv1_amount, lv2_user, lv2_amount,
  lv3_user, lv3_amount, lv4_user, lv4_amount,
  lv5_user, lv5_amount, lv6_user, lv6_amount,
  lv7_user, lv7_amount
FROM box_latest
ORDER BY crate
"""

# ── SQL 1-B: 스핀 인기 아이템 — main.pubgm_bi.pubgm_economy_gacha_popularity_daily 의 pop_score_i 사용
# banner_id = spin_id (spin_contents).
SQL_SPIN_ITEMS = """
WITH spin_latest AS (
  SELECT spin_contents, spin_type, launch_spin_date, total_amount, total_user
  FROM pubgm_mart.spin_kpi_stat
  WHERE country = 'JP'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
),
pop AS (
  SELECT CAST(banner_id AS STRING) AS spin_id, item_id,
    MAX(pop_score_i) AS pop_score,
    MAX(unique_users_i) AS item_users
  FROM main.pubgm_bi.pubgm_economy_gacha_popularity_daily
  WHERE banner_type = 'spin'
  GROUP BY banner_id, item_id
)
SELECT p.item_id,
  sl.spin_contents AS spin_id,
  sl.spin_type,
  CONCAT('Spin-', CAST(sl.spin_type AS STRING), ' (', CAST(sl.launch_spin_date AS STRING), ')') AS crate_name,
  CAST(sl.launch_spin_date AS STRING) AS launch_chest_date,
  0 AS duration,
  COALESCE(pi.japanese, mi.item_name_jp, '') AS japanese,
  COALESCE(pi.korean,   mi.item_name_kr, '') AS korean,
  COALESCE(pi.english,  mi.item_name_en, '') AS english,
  COALESCE(CAST(pi.grade AS STRING), CAST(mi.item_color_level AS STRING), '') AS grade,
  p.pop_score AS popular_score,
  sl.total_amount AS total_sales_uc,
  COALESCE(p.item_users, sl.total_user) AS total_user
FROM pop p
JOIN spin_latest sl ON CAST(sl.spin_contents AS STRING) = p.spin_id
LEFT JOIN pubgm_mart.pubgm_item pi ON p.item_id = pi.itemid
LEFT JOIN (
  SELECT item_id,
    MAX(item_name_jp) AS item_name_jp, MAX(item_name_kr) AS item_name_kr,
    MAX(item_name_en) AS item_name_en, MAX(item_color_level) AS item_color_level
  FROM log_pubgm_meta.meta_item GROUP BY item_id
) mi ON mi.item_id = p.item_id
WHERE p.pop_score IS NOT NULL AND p.pop_score > 0
  AND TRY_CAST(COALESCE(CAST(pi.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
ORDER BY p.pop_score DESC
"""

# ── SQL 1-C: 아이템별 최근 획득일 (itemflow 전수 기준) ────────────────────────
# crate_kpi_info는 top3만 추적 → 비인기 아이템 최근 판매 누락 보완
SQL_LAST_SEEN = """
SELECT igoodsid, MAX(event_date) as last_seen
FROM log_pubgm_ingame_live.itemflow
LEFT JOIN pubgm_mart.pubgm_item pi ON igoodsid = pi.itemid
LEFT JOIN (
  SELECT item_id, MAX(item_color_level) AS item_color_level
  FROM log_pubgm_meta.meta_item GROUP BY item_id
) mi ON mi.item_id = igoodsid
WHERE reason IN (4,129,16803,16804,16805)
  AND event_date >= '2020-01-01'
  AND TRY_CAST(COALESCE(CAST(pi.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
GROUP BY igoodsid
"""

# ── SQL 1-D: 기타 아이템 취득 유저수 (itemflow 기준, JP) ─────────────────────────
# user_pay: 직전 3개 완성 캘린더 월 총 충전량 / 3 (Method A)
# pay_level: 월평균 UC 임계값으로 분류 → Non-Paid/Lv_1~Lv_7
SQL_ITEM_OWNERS = """
WITH jp_users AS (
  SELECT DISTINCT CAST(vopenid AS STRING) AS vopenid
  FROM pubgm_mart.purchasing_power_user
  WHERE country = 'JP'
    AND std_dt = LAST_DAY(ADD_MONTHS(CURRENT_DATE(), -1))
),
user_pay AS (
  SELECT CAST(u.vopenid AS STRING) AS vopenid,
    SUM(COALESCE(u.PaidChgAmount, 0)) / 3.0 AS avg_monthly_uc
  FROM pubgm_mart.ucpurchase_individual u
  INNER JOIN jp_users j ON CAST(u.vopenid AS STRING) = j.vopenid
  WHERE u.date >= DATE_TRUNC('month', ADD_MONTHS(CURRENT_DATE(), -3))
    AND u.date < DATE_TRUNC('month', CURRENT_DATE())
  GROUP BY u.vopenid
),
payers_with_level AS (
  SELECT
    vopenid,
    CASE
      WHEN COALESCE(avg_monthly_uc, 0) = 0 THEN 'Non-Paid'
      WHEN avg_monthly_uc <= 1200  THEN 'Lv_1'
      WHEN avg_monthly_uc <= 3000  THEN 'Lv_2'
      WHEN avg_monthly_uc <= 6000  THEN 'Lv_3'
      WHEN avg_monthly_uc <= 18000 THEN 'Lv_4'
      WHEN avg_monthly_uc <= 30000 THEN 'Lv_5'
      WHEN avg_monthly_uc <= 60000 THEN 'Lv_6'
      ELSE 'Lv_7'
    END AS pay_level
  FROM user_pay
),
jp_inventory AS (
  SELECT vopenid, CAST(TRIM(item_id_str) AS BIGINT) AS item_id
  FROM (
    SELECT vopenid, highvalueitems
    FROM log_pubgm_ingame_live.depothighvalueitem
    WHERE country = '日本'
      AND event_date >= date_add(current_date(), -90)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY vopenid ORDER BY event_date DESC) = 1
  ) latest
  LATERAL VIEW explode(split(highvalueitems, ',')) t AS item_id_str
  WHERE TRY_CAST(TRIM(item_id_str) AS BIGINT) IS NOT NULL
)
SELECT CAST(i.item_id AS STRING) AS item_id,
  p.pay_level,
  COUNT(DISTINCT p.vopenid) AS holders,
  MAX(pitem.japanese) AS japanese,
  MAX(pitem.english) AS english,
  MAX(CAST(pitem.grade AS STRING)) AS grade
FROM payers_with_level p
INNER JOIN jp_inventory i ON p.vopenid = i.vopenid
LEFT JOIN pubgm_mart.pubgm_item pitem ON i.item_id = pitem.itemid
GROUP BY i.item_id, p.pay_level
ORDER BY item_id, pay_level
"""

# ── SQL 1-E: 직전 3개월 과금 유저수 (소지율 분모) ────────────────────────────────
# SQL_ITEM_OWNERS와 동일 기준: 직전 3개 캘린더 월 총 충전량/3 → 임계값 분류 (Method A)
SQL_LV_TOTALS = """
WITH jp_users AS (
  SELECT DISTINCT CAST(vopenid AS STRING) AS vopenid
  FROM pubgm_mart.purchasing_power_user
  WHERE country = 'JP'
    AND std_dt = LAST_DAY(ADD_MONTHS(CURRENT_DATE(), -1))
),
user_pay AS (
  SELECT CAST(u.vopenid AS STRING) AS vopenid,
    SUM(COALESCE(u.PaidChgAmount, 0)) / 3.0 AS avg_monthly_uc
  FROM pubgm_mart.ucpurchase_individual u
  INNER JOIN jp_users j ON CAST(u.vopenid AS STRING) = j.vopenid
  WHERE u.date >= DATE_TRUNC('month', ADD_MONTHS(CURRENT_DATE(), -3))
    AND u.date < DATE_TRUNC('month', CURRENT_DATE())
  GROUP BY u.vopenid
),
payers_with_level AS (
  SELECT
    vopenid,
    CASE
      WHEN COALESCE(avg_monthly_uc, 0) = 0 THEN 'Non-Paid'
      WHEN avg_monthly_uc <= 1200  THEN 'Lv_1'
      WHEN avg_monthly_uc <= 3000  THEN 'Lv_2'
      WHEN avg_monthly_uc <= 6000  THEN 'Lv_3'
      WHEN avg_monthly_uc <= 18000 THEN 'Lv_4'
      WHEN avg_monthly_uc <= 30000 THEN 'Lv_5'
      WHEN avg_monthly_uc <= 60000 THEN 'Lv_6'
      ELSE 'Lv_7'
    END AS pay_level
  FROM user_pay
)
SELECT pay_level, COUNT(DISTINCT vopenid) AS total_users
FROM payers_with_level
GROUP BY pay_level
"""

# ── SQL 2: Gold skin ownership by pay level ──────────────────────────────────
SQL_GOLD = """
WITH ranked AS (
  SELECT
    h.pay_amt_DuringLast30days_tag as pay_level, h.itemid,
    p.japanese, p.english,
    SUM(h.item_count) as holders,
    ROW_NUMBER() OVER (PARTITION BY h.pay_amt_DuringLast30days_tag ORDER BY SUM(h.item_count) DESC) as rn
  FROM pubgm_bi.gold_skin_cohort_pay_level h
  LEFT JOIN pubgm_mart.pubgm_item p ON CAST(h.itemid AS STRING) = p.itemid
  WHERE h.country = 'JP'
    AND h.std_dt = (SELECT MAX(std_dt) FROM pubgm_bi.gold_skin_cohort_pay_level WHERE country='JP')
    AND h.pay_amt_DuringLast30days_tag IN ('Lv_1','Lv_2','Lv_3','Lv_4','Lv_5','Lv_6','Lv_7')
    AND p.japanese IS NOT NULL
    AND p.japanese NOT LIKE '%アバタ%'
    AND h.itemid != 2001026
  GROUP BY h.pay_amt_DuringLast30days_tag, h.itemid, p.japanese, p.english
)
SELECT pay_level, itemid, japanese, english, holders FROM ranked WHERE rn <= 10
ORDER BY pay_level, holders DESC
"""

# ── SQL 4: Item ownership by pay level (gold skins only) ─────────────────────
SQL_OWNERSHIP = """
WITH ppu_latest AS (
  SELECT vopenid, pay_amt_duringLast30days_tag
  FROM pubgm_mart.purchasing_power_user
  WHERE country = 'JP'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY vopenid ORDER BY std_dt DESC) = 1
),
gold_owners AS (
  SELECT g.itemid, g.vopenid, p.pay_amt_duringLast30days_tag AS pay_level
  FROM pubgm_mart.gold_skin_info g
  JOIN ppu_latest p ON g.vopenid = p.vopenid
  WHERE g.std_dt = (SELECT MAX(std_dt) FROM pubgm_mart.gold_skin_info)
    AND g.itemid != 2001026
),
login_flags AS (
  SELECT vopenid,
    MAX(CASE WHEN (year=2026 AND month IN (2,3)) THEN 1 ELSE 0 END) AS l1m,
    MAX(CASE WHEN (year=2025 AND month=12) OR year=2026 THEN 1 ELSE 0 END) AS l3m,
    MAX(CASE WHEN (year=2025 AND month>=10) OR year=2026 THEN 1 ELSE 0 END) AS l6m
  FROM pubgm_mart.monthly_login_user
  WHERE flogin_country = 'JP'
    AND ((year=2025 AND month>=10) OR year=2026)
  GROUP BY vopenid
)
SELECT
  o.itemid, o.pay_level,
  COUNT(DISTINCT o.vopenid)                                     AS holders_all,
  COUNT(DISTINCT CASE WHEN l.l1m=1 THEN o.vopenid END)         AS holders_1m,
  COUNT(DISTINCT CASE WHEN l.l3m=1 THEN o.vopenid END)         AS holders_3m,
  COUNT(DISTINCT CASE WHEN l.l6m=1 THEN o.vopenid END)         AS holders_6m
FROM gold_owners o
LEFT JOIN login_flags l ON o.vopenid = l.vopenid
GROUP BY o.itemid, o.pay_level
ORDER BY o.itemid, o.pay_level
"""

# ── SQL 3: 과금 레벨별 선호 상품 (모든 상품 통합, 구매 발생 기준) ──────────────────
# 분류: 구매월 직전 캘린더 월 SUM(pay_amt_Today) → 임계값 버킷 (Monthly KPI 동일)
# 상품 카테고리: box (crate_kpi_info), spin (spin_kpi_stat), other (나머지 — RP, BP, 패키지 등)
# UC 소비: raw 단위
# 출력: std_ym, pay_level, product_id, product_type ('box'|'spin'|'other'), uc, buys, users
SQL_PRODUCT_PREFER = """
WITH box_meta AS (
  SELECT DISTINCT crate AS product_id, 'box' AS product_type
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP' AND crate NOT LIKE '%KR'
),
spin_meta AS (
  SELECT DISTINCT CAST(spin_contents AS STRING) AS product_id, 'spin' AS product_type
  FROM pubgm_mart.spin_kpi_stat
  WHERE country = 'JP'
),
box_txns AS (
  SELECT CAST(u.std_dt AS STRING) AS std_dt,
    CAST(u.vopenid AS STRING) AS vopenid,
    u.product AS product_id,
    'box' AS product_type,
    SUM(CAST(u.amount AS BIGINT)) AS uc
  FROM pubgm_mart.user_use_uc_info u
  JOIN box_meta bm ON u.product = bm.product_id
  WHERE u.country = 'JP'
    AND u.std_dt >= '2024-01-01'
  GROUP BY u.std_dt, u.vopenid, u.product
),
spin_txns AS (
  SELECT CAST(s.std_dt AS STRING) AS std_dt,
    CAST(s.vopenid AS STRING) AS vopenid,
    sm.product_id,
    'spin' AS product_type,
    SUM(ABS(COALESCE(CAST(s.realchg AS DOUBLE), 0))) AS uc
  FROM pubgm_mart.user_uc_chg_subreason_info s
  JOIN spin_meta sm ON CAST(s.subreason AS BIGINT) = CAST(sm.product_id AS BIGINT)
  WHERE s.addorreduce = 0
    AND s.std_dt >= '2024-01-01'
  GROUP BY s.std_dt, s.vopenid, sm.product_id
),
other_txns AS (
  SELECT CAST(u.std_dt AS STRING) AS std_dt,
    CAST(u.vopenid AS STRING) AS vopenid,
    u.product AS product_id,
    'other' AS product_type,
    SUM(CAST(u.amount AS BIGINT)) AS uc
  FROM pubgm_mart.user_use_uc_info u
  LEFT JOIN box_meta bm ON u.product = bm.product_id
  WHERE u.country = 'JP'
    AND u.std_dt >= '2024-01-01'
    AND bm.product_id IS NULL
    AND u.product IS NOT NULL
    AND u.product NOT LIKE 'UC_Change_reason%'
    AND u.product NOT LIKE '%KR'
  GROUP BY u.std_dt, u.vopenid, u.product
),
all_txns AS (
  SELECT std_dt, vopenid, product_id, product_type, uc,
    DATE_FORMAT(ADD_MONTHS(std_dt, -1), 'yyyy-MM') AS prev_month_str
  FROM box_txns
  UNION ALL
  SELECT std_dt, vopenid, product_id, product_type, uc,
    DATE_FORMAT(ADD_MONTHS(std_dt, -1), 'yyyy-MM') AS prev_month_str
  FROM spin_txns
  UNION ALL
  SELECT std_dt, vopenid, product_id, product_type, uc,
    DATE_FORMAT(ADD_MONTHS(std_dt, -1), 'yyyy-MM') AS prev_month_str
  FROM other_txns
),
buyer_prev_month AS (
  SELECT DISTINCT vopenid, prev_month_str FROM all_txns
),
user_pay AS (
  SELECT bp.vopenid, bp.prev_month_str,
    SUM(COALESCE(p.pay_amt_Today, 0)) AS pay_uc
  FROM buyer_prev_month bp
  JOIN pubgm_mart.purchasing_power_user p
    ON CAST(p.vopenid AS STRING) = bp.vopenid
    AND SUBSTR(p.std_dt, 1, 7) = bp.prev_month_str
  WHERE p.country = 'JP'
  GROUP BY bp.vopenid, bp.prev_month_str
),
-- 평생 누적 분류: 직전월 마지막 std_dt 의 pay_amt_total_tag 사용
user_lifetime AS (
  SELECT vopenid, prev_month_str, lifetime_tag FROM (
    SELECT CAST(p.vopenid AS STRING) AS vopenid,
      SUBSTR(p.std_dt, 1, 7) AS prev_month_str,
      CASE WHEN COALESCE(p.pay_amt_total_tag, 'Lv_0') IN ('Lv_0','Non-Paid') THEN 'Non-Paid'
           ELSE p.pay_amt_total_tag END AS lifetime_tag,
      ROW_NUMBER() OVER (PARTITION BY p.vopenid, SUBSTR(p.std_dt, 1, 7) ORDER BY p.std_dt DESC) AS rn
    FROM pubgm_mart.purchasing_power_user p
    JOIN buyer_prev_month bp
      ON CAST(p.vopenid AS STRING) = bp.vopenid
      AND SUBSTR(p.std_dt, 1, 7) = bp.prev_month_str
    WHERE p.country = 'JP'
  ) WHERE rn = 1
),
classified AS (
  SELECT t.std_dt, t.product_id, t.product_type, t.vopenid, t.uc,
    CASE
      WHEN COALESCE(up.pay_uc, 0) <= 0  THEN 'Non-Paid'
      WHEN up.pay_uc <= 1200  THEN 'Lv_1'
      WHEN up.pay_uc <= 3000  THEN 'Lv_2'
      WHEN up.pay_uc <= 6000  THEN 'Lv_3'
      WHEN up.pay_uc <= 18000 THEN 'Lv_4'
      WHEN up.pay_uc <= 30000 THEN 'Lv_5'
      WHEN up.pay_uc <= 60000 THEN 'Lv_6'
      ELSE 'Lv_7'
    END AS lv_month,
    COALESCE(ul.lifetime_tag, 'Non-Paid') AS lv_lifetime
  FROM all_txns t
  LEFT JOIN user_pay up ON up.vopenid = t.vopenid AND up.prev_month_str = t.prev_month_str
  LEFT JOIN user_lifetime ul ON ul.vopenid = t.vopenid AND ul.prev_month_str = t.prev_month_str
)
SELECT SUBSTR(std_dt, 1, 7) AS std_ym,
  'month'    AS method, lv_month    AS pay_level, product_id, product_type,
  CAST(SUM(uc) AS BIGINT) AS uc, COUNT(*) AS buys, COUNT(DISTINCT vopenid) AS users
FROM classified
GROUP BY SUBSTR(std_dt, 1, 7), lv_month, product_id, product_type
UNION ALL
SELECT SUBSTR(std_dt, 1, 7) AS std_ym,
  'lifetime' AS method, lv_lifetime AS pay_level, product_id, product_type,
  CAST(SUM(uc) AS BIGINT) AS uc, COUNT(*) AS buys, COUNT(DISTINCT vopenid) AS users
FROM classified
GROUP BY SUBSTR(std_dt, 1, 7), lv_lifetime, product_id, product_type
ORDER BY method, std_ym, product_type, product_id, pay_level
"""

# ── SQL 4-X: 스핀 아이템→스핀 매핑 전체 (날짜·점수 필터 없음, Tab4 판매기록용) ──
SQL_BOX_CRATE_MAP = """
WITH
crate_jp AS (
  -- Unified KR exclusion (matches crate_meta in other queries): keep JP-sold crates
  -- (country='JP' → KR-only crates with no JP row are naturally hidden), exclude KR-named.
  -- Previous logic excluded any crate whose name also had a KR row, wrongly dropping
  -- legit JP,KR crates (e.g. 3.9冰木乃伊宝箱) and causing item mis-mapping.
  -- Dedup to latest std_dt per crate (1 row/crate) — prior DISTINCT over varying
  -- total_amount produced many rows/crate, which with the broadened set caused OOM.
  SELECT crate, launch, duration, total_amount FROM (
    SELECT c.crate, CAST(c.launch_chest_date AS STRING) AS launch,
      c.duration, CAST(c.total_amount AS BIGINT) AS total_amount,
      ROW_NUMBER() OVER (PARTITION BY c.crate ORDER BY c.std_dt DESC) AS rn
    FROM pubgm_mart.crate_kpi_info c
    WHERE c.country = 'JP' AND c.crate NOT LIKE '%KR'
  ) WHERE rn = 1
),
popular_map AS (
  SELECT crate, popular1_item AS item_id FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND popular1_item IS NOT NULL
  UNION ALL
  SELECT crate, popular2_item FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND popular2_item IS NOT NULL
  UNION ALL
  SELECT crate, popular3_item FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND popular3_item IS NOT NULL
),
chest_best AS (
  -- Authoritative ChestID(banner_id) -> crate from `Crate id.xlsx` (replaces heuristic bridge).
  SELECT crate, CAST(ChestID AS BIGINT) AS ChestID FROM (VALUES {CHEST_MAP_VALUES}) AS t(ChestID, crate)
),
chest_crate_map AS (
  SELECT cj.crate, cj.launch, cj.duration, cj.total_amount, cb.ChestID
  FROM chest_best cb
  JOIN crate_jp cj ON cj.crate = cb.crate
)
SELECT DISTINCT CAST(ii.item_id AS STRING) AS item_id,
  cm.crate AS crate_name, cm.launch, cm.duration, cm.total_amount
FROM pubgm_mart.interesting_item ii
JOIN chest_crate_map cm ON ii.ChestID = cm.ChestID
WHERE ii.country = 'JP'
"""

# ── SQL 4-Y: 상자 아이템→상자 매핑 (itemflow 직접 기반, interesting_item 컷오프 이후 신규 포함) ──
# 같은날 JP 상자 구매(user_use_uc_info) × G5+ 아이템 획득(itemflow) 교집합으로 상자→아이템 추론
SQL_BOX_ITEM_FLOW = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date,
    CAST(duration AS INT) AS duration,
    CAST(total_amount AS BIGINT) AS total_amount,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP' AND crate NOT LIKE '%KR'
    AND launch_chest_date >= DATE_SUB(CURRENT_DATE(), 730)
    AND CAST(duration AS INT) <= 30
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
box_buyers AS (
  SELECT CAST(u.vopenid AS STRING) AS vopenid,
    u.product AS crate,
    u.std_dt AS buy_date
  FROM pubgm_mart.user_use_uc_info u
  INNER JOIN crate_meta cm ON u.product = cm.crate
    AND u.std_dt >= cm.launch_chest_date
    AND u.std_dt <= cm.end_date
  WHERE u.country = 'JP'
),
item_acq AS (
  SELECT CAST(f.vopenid AS STRING) AS vopenid,
    CAST(CAST(f.igoodsid AS BIGINT) AS STRING) AS item_id,
    f.event_date
  FROM log_pubgm_ingame_live.itemflow f
  LEFT JOIN pubgm_mart.pubgm_item p ON f.igoodsid = p.itemid
  LEFT JOIN (
    SELECT item_id,
      MAX(item_name_jp) AS item_name_jp, MAX(item_name_en) AS item_name_en,
      MAX(item_color_level) AS item_color_level
    FROM log_pubgm_meta.meta_item GROUP BY item_id
  ) mi ON mi.item_id = f.igoodsid
  WHERE f.reason IN (4,129,16803,16804,16805)
    AND f.event_date >= DATE_SUB(CURRENT_DATE(), 730)
    AND TRY_CAST(COALESCE(CAST(p.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%トークン%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%コイン%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%かけら%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%塗装液%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ビーズ%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%銃器部品%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%銃器クレート%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%スプレー%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ジェム%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ドン勝メダル%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%パラシュートスモーク%'
    AND COALESCE(p.english, mi.item_name_en, '') NOT LIKE '%batch%'
    AND COALESCE(p.english, mi.item_name_en, '') NOT LIKE '%Spray%'
)
SELECT CAST(ia.item_id AS STRING) AS item_id,
  bb.crate AS crate_name,
  CAST(cm.launch_chest_date AS STRING) AS launch,
  cm.duration,
  cm.total_amount,
  COUNT(DISTINCT bb.vopenid) AS acq_count
FROM box_buyers bb
JOIN item_acq ia ON bb.vopenid = ia.vopenid AND bb.buy_date = ia.event_date
JOIN crate_meta cm ON bb.crate = cm.crate
GROUP BY ia.item_id, bb.crate, cm.launch_chest_date, cm.duration, cm.total_amount
HAVING COUNT(DISTINCT bb.vopenid) >= 5
ORDER BY bb.crate, acq_count DESC
"""

# ── SQL 4-Z: 상자 아이템→상자 매핑 (depothighvalueitem 기반, SET 아이템 포함) ──────
# itemflow에 세트 ID 미기록 문제 보완: 상자 구매자 × depothighvalueitem 보유 아이템 교집합
SQL_BOX_DEPOT_MAP = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date,
    CAST(duration AS INT) AS duration,
    CAST(total_amount AS BIGINT) AS total_amount,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP' AND crate NOT LIKE '%KR'
    AND launch_chest_date >= DATE_SUB(CURRENT_DATE(), 730)
    AND CAST(duration AS INT) <= 30
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
box_buyers AS (
  SELECT CAST(u.vopenid AS STRING) AS vopenid, u.product AS crate
  FROM pubgm_mart.user_use_uc_info u
  INNER JOIN crate_meta cm ON u.product = cm.crate
    AND u.std_dt >= cm.launch_chest_date
    AND u.std_dt <= cm.end_date
  WHERE u.country = 'JP'
  GROUP BY u.vopenid, u.product
),
buyer_inventory AS (
  SELECT CAST(latest.vopenid AS STRING) AS vopenid,
    CAST(TRIM(item_id_str) AS BIGINT) AS item_id
  FROM (
    SELECT vopenid, highvalueitems
    FROM log_pubgm_ingame_live.depothighvalueitem
    WHERE country = '日本'
      AND event_date >= DATE_SUB(CURRENT_DATE(), 90)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY vopenid ORDER BY event_date DESC) = 1
  ) latest
  LATERAL VIEW explode(split(highvalueitems, ',')) t AS item_id_str
  WHERE TRY_CAST(TRIM(item_id_str) AS BIGINT) IS NOT NULL
),
crate_buyer_count AS (
  SELECT crate, COUNT(DISTINCT vopenid) AS total_buyers FROM box_buyers GROUP BY crate
),
co_occur AS (
  SELECT bb.crate, bi.item_id,
    COUNT(DISTINCT bb.vopenid) AS acq_count
  FROM box_buyers bb
  JOIN buyer_inventory bi ON bb.vopenid = bi.vopenid
  JOIN crate_meta cm ON bb.crate = cm.crate
  LEFT JOIN pubgm_mart.pubgm_item p ON bi.item_id = p.itemid
  LEFT JOIN (
    SELECT item_id,
      MAX(item_name_jp) AS item_name_jp, MAX(item_name_en) AS item_name_en,
      MAX(item_color_level) AS item_color_level
    FROM log_pubgm_meta.meta_item GROUP BY item_id
  ) mi ON mi.item_id = bi.item_id
  WHERE TRY_CAST(COALESCE(CAST(p.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%トークン%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%コイン%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%かけら%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%塗装液%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ビーズ%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%銃器部品%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%銃器クレート%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%スプレー%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ジェム%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ドン勝メダル%'
    AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%パラシュートスモーク%'
    AND COALESCE(p.english, mi.item_name_en, '') NOT LIKE '%batch%'
    AND COALESCE(p.english, mi.item_name_en, '') NOT LIKE '%Spray%'
  GROUP BY bb.crate, bi.item_id
),
best_crate AS (
  -- 아이템당 구매자 비율(acq/total_buyers)이 가장 높은 상자 1개 선택
  -- raw count 대신 비율 사용: 인기 상자의 구매자 수 편향 방지
  SELECT co.item_id, co.crate, co.acq_count,
    ROW_NUMBER() OVER (PARTITION BY co.item_id ORDER BY co.acq_count * 1.0 / cb.total_buyers DESC) AS rn
  FROM co_occur co
  JOIN crate_buyer_count cb ON co.crate = cb.crate
  WHERE co.acq_count >= 5
    -- 시즌 아이템(전 상자 구매자의 95% 이상이 보유) 제외 — 박스 아이템은 확률적이라 일부만 보유
    AND co.acq_count * 1.0 / cb.total_buyers < 0.95
)
SELECT CAST(bc.item_id AS STRING) AS item_id,
  bc.crate AS crate_name,
  CAST(cm.launch_chest_date AS STRING) AS launch,
  cm.duration,
  cm.total_amount,
  co.acq_count
FROM best_crate bc
JOIN crate_meta cm ON bc.crate = cm.crate
JOIN co_occur co ON bc.item_id = co.item_id AND bc.crate = co.crate
WHERE bc.rn = 1
ORDER BY bc.crate, co.acq_count DESC
"""

SQL_SPIN_CRATE_MAP = """
WITH spin_latest AS (
  SELECT spin_contents, spin_type, launch_spin_date, duration
  FROM pubgm_mart.spin_kpi_stat WHERE country = 'JP'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
)
SELECT CAST(sa.item_id AS STRING) AS item_id,
  CAST(sl.spin_contents AS STRING) AS spin_id,
  CAST(sl.spin_type AS STRING) AS spin_type,
  CAST(sl.launch_spin_date AS STRING) AS launch,
  sl.duration
FROM pubgm_bi.interesting_spin_item sa
JOIN spin_latest sl ON sa.spin_id = sl.spin_contents
QUALIFY ROW_NUMBER() OVER (PARTITION BY sa.item_id ORDER BY sl.launch_spin_date DESC) = 1
"""

# ── SQL 5-0: 재판매 후보 스핀 아이템 (인기도 Top 5, 1년 이상 미판매) ─────────────
SQL_RESALE_SPIN = """
WITH spin_latest AS (
  SELECT spin_contents, spin_type, launch_spin_date, total_amount, total_user, std_dt
  FROM pubgm_mart.spin_kpi_stat
  WHERE country = 'JP'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
),
spin_agg AS (
  SELECT spin_id, item_id, SUM(cnt) as item_cnt
  FROM pubgm_bi.interesting_spin_item
  WHERE country = 'JP'
  GROUP BY spin_id, item_id
),
spin_total AS (
  SELECT spin_id, SUM(item_cnt) as total_spin_cnt FROM spin_agg GROUP BY spin_id
),
best_per_item AS (
  SELECT sa.item_id, sl.spin_contents, sl.spin_type,
    sl.launch_spin_date, sl.total_amount, sl.total_user, sl.std_dt,
    ROUND(sa.item_cnt * sl.total_amount / NULLIF(st.total_spin_cnt, 0) / 10000.0, 2) as popular_score
  FROM spin_agg sa
  JOIN spin_total st ON sa.spin_id = st.spin_id
  JOIN spin_latest sl ON sa.spin_id = sl.spin_contents
  QUALIFY ROW_NUMBER() OVER (PARTITION BY sa.item_id ORDER BY ROUND(sa.item_cnt * sl.total_amount / NULLIF(st.total_spin_cnt, 0) / 10000.0, 2) DESC) = 1
)
SELECT b.item_id, b.spin_contents as spin_contents, b.spin_type,
  COALESCE(p.japanese, mi.item_name_jp, '') as japanese,
  COALESCE(p.korean,   mi.item_name_kr, '') as korean,
  COALESCE(p.english,  mi.item_name_en, '') as english,
  COALESCE(CAST(p.grade AS STRING), CAST(mi.item_color_level AS STRING), '') as grade,
  CAST(b.launch_spin_date AS STRING) as launch,
  CAST(DATE_ADD(b.launch_spin_date, 30) AS STRING) as end_date,
  CAST(LAST_DAY(ADD_MONTHS(b.launch_spin_date, -1)) AS STRING) as prev_month_end,
  CAST(b.std_dt AS STRING) as last_dt,
  ROUND(b.popular_score, 2) as score,
  CAST(b.total_amount AS BIGINT) as total_amount
FROM best_per_item b
LEFT JOIN pubgm_mart.pubgm_item p ON b.item_id = p.itemid
LEFT JOIN (
  SELECT item_id,
    MAX(item_name_jp) AS item_name_jp, MAX(item_name_kr) AS item_name_kr,
    MAX(item_name_en) AS item_name_en, MAX(item_color_level) AS item_color_level
  FROM log_pubgm_meta.meta_item GROUP BY item_id
) mi ON mi.item_id = b.item_id
WHERE TRY_CAST(COALESCE(CAST(p.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
  AND b.std_dt < DATE_SUB(CURRENT_DATE(), 365)
ORDER BY b.popular_score DESC
"""

# ── SQL 5-A: 재판매 후보 아이템 목록 (grade 5-7, interesting_item 전체 아이템 기반) ──
# popular1/2/3는 crate→ChestID 매핑 브릿지로만 사용, 아이템 식별은 interesting_item 전체
SQL_RESALE_ITEMS = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date, duration, total_amount, std_dt,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date,
    LAST_DAY(ADD_MONTHS(launch_chest_date, -1)) AS prev_month_end,
    popular1_item, popular2_item, popular3_item,
    lv1_amount, lv2_amount, lv3_amount, lv4_amount, lv5_amount, lv6_amount, lv7_amount
  FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND crate NOT LIKE '%KR'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
chest_id_map AS (
  -- Authoritative ChestID(banner_id) -> crate from `Crate id.xlsx` (replaces heuristic bridge).
  SELECT crate, CAST(ChestID AS BIGINT) AS ChestID FROM (VALUES {CHEST_MAP_VALUES}) AS t(ChestID, crate)
),
chest_totals AS (
  SELECT ChestID, SUM(cnt) AS total_cnt
  FROM pubgm_mart.interesting_item WHERE country = 'JP'
  GROUP BY ChestID
),
item_in_chest AS (
  SELECT item_id, ChestID, SUM(cnt) AS item_cnt
  FROM pubgm_mart.interesting_item WHERE country = 'JP'
  GROUP BY item_id, ChestID
),
pop AS (
  SELECT banner_id AS ChestID, item_id,
    MAX(pop_score_i) AS pop_score
  FROM main.pubgm_bi.pubgm_economy_gacha_popularity_daily
  WHERE banner_type = 'crate'
  GROUP BY banner_id, item_id
),
scored AS (
  SELECT ic.item_id, cm.crate, cm.launch_chest_date, cm.duration, cm.end_date, cm.prev_month_end,
    cm.total_amount, cm.std_dt,
    cm.lv1_amount, cm.lv2_amount, cm.lv3_amount, cm.lv4_amount, cm.lv5_amount, cm.lv6_amount, cm.lv7_amount,
    -- 최신 인기도: pop_score_i 우선, 없으면 종전 공식으로 fallback
    ROUND(COALESCE(pop.pop_score, ic.item_cnt * cm.total_amount / NULLIF(ct.total_cnt, 0) / 10000.0), 2) AS score
  FROM item_in_chest ic
  JOIN chest_id_map cim ON ic.ChestID = cim.ChestID
  JOIN crate_meta cm ON cim.crate = cm.crate
  JOIN chest_totals ct ON ic.ChestID = ct.ChestID
  LEFT JOIN pop ON pop.ChestID = ic.ChestID AND pop.item_id = ic.item_id
),
best AS (
  SELECT s.*,
    COALESCE(p.japanese, mi.item_name_jp, '') AS japanese,
    COALESCE(p.korean,   mi.item_name_kr, '') AS korean,
    COALESCE(p.english,  mi.item_name_en, '') AS english,
    COALESCE(CAST(p.grade AS STRING), CAST(mi.item_color_level AS STRING), '') AS grade,
    ROW_NUMBER() OVER (PARTITION BY s.item_id ORDER BY s.score DESC) AS rn
  FROM scored s LEFT JOIN pubgm_mart.pubgm_item p ON s.item_id = p.itemid
  LEFT JOIN (
    SELECT item_id,
      MAX(item_name_jp) AS item_name_jp, MAX(item_name_kr) AS item_name_kr,
      MAX(item_name_en) AS item_name_en, MAX(item_color_level) AS item_color_level
    FROM log_pubgm_meta.meta_item GROUP BY item_id
  ) mi ON mi.item_id = s.item_id
)
SELECT item_id, crate, CAST(launch_chest_date AS STRING) as launch,
  COALESCE(CAST(duration AS INT), 0) as duration,
  CAST(end_date AS STRING) as end_date,
  CAST(prev_month_end AS STRING) as prev_month_end,
  CAST(total_amount AS BIGINT) as total_amount,
  ROUND(score, 2) as score,
  CAST(std_dt AS STRING) as last_dt,
  rn,
  COALESCE(japanese,'') as japanese, COALESCE(korean,'') as korean,
  COALESCE(english,'') as english, COALESCE(CAST(grade AS STRING),'') as grade,
  COALESCE(CAST(lv1_amount AS BIGINT),0) as lv1_uc,
  COALESCE(CAST(lv2_amount AS BIGINT),0) as lv2_uc,
  COALESCE(CAST(lv3_amount AS BIGINT),0) as lv3_uc,
  COALESCE(CAST(lv4_amount AS BIGINT),0) as lv4_uc,
  COALESCE(CAST(lv5_amount AS BIGINT),0) as lv5_uc,
  COALESCE(CAST(lv6_amount AS BIGINT),0) as lv6_uc,
  COALESCE(CAST(lv7_amount AS BIGINT),0) as lv7_uc
FROM best
WHERE TRY_CAST(grade AS INT) IN (5,6,7,8)
  AND COALESCE(japanese,'') NOT LIKE '%トークン%'
  AND COALESCE(japanese,'') NOT LIKE '%コイン%'
  AND COALESCE(japanese,'') NOT LIKE '%かけら%'
  AND COALESCE(japanese,'') NOT LIKE '%塗装液%'
  AND COALESCE(japanese,'') NOT LIKE '%ビーズ%'
  AND COALESCE(japanese,'') NOT LIKE '%銃器部品%'
  AND COALESCE(japanese,'') NOT LIKE '%銃器クレート%'
  AND COALESCE(japanese,'') NOT LIKE '%スプレー%'
  AND COALESCE(japanese,'') NOT LIKE '%ジェム%'
  AND COALESCE(japanese,'') NOT LIKE '%ドン勝メダル%'
  AND COALESCE(japanese,'') NOT LIKE '%パラシュートスモーク%'
  AND COALESCE(english,'') NOT LIKE '%batch%'
  AND COALESCE(english,'') NOT LIKE '%Spray%'
ORDER BY item_id, launch_chest_date
"""

# ── SQL 5-A2: 아이템별 전체 판매 이력 (interesting_item 기반) ─────────────────────
# popular1/2/3 에 없는 아이템도 포함 — chest_map 역방향으로 ChestID→crate 변환
SQL_ITEM_HISTORY = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date, duration, total_amount,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date,
    popular1_item, popular2_item, popular3_item
  FROM pubgm_mart.crate_kpi_info
  WHERE country = 'JP'
    AND crate NOT LIKE '%KR'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY std_dt DESC) = 1
),
chest_map AS (
  -- Authoritative ChestID(banner_id) -> crate from `Crate id.xlsx` (replaces heuristic bridge).
  SELECT cm.crate, CAST(x.ChestID AS BIGINT) AS ChestID, cm.launch_chest_date, cm.duration, cm.end_date, cm.total_amount
  FROM (VALUES {CHEST_MAP_VALUES}) AS x(ChestID, crate)
  JOIN crate_meta cm ON cm.crate = x.crate
),
chest_totals AS (
  SELECT ChestID, SUM(cnt) AS total_cnt
  FROM pubgm_mart.interesting_item
  WHERE country = 'JP'
  GROUP BY ChestID
),
item_in_chest AS (
  SELECT item_id, ChestID, SUM(cnt) AS item_cnt
  FROM pubgm_mart.interesting_item
  WHERE country = 'JP'
  GROUP BY item_id, ChestID
),
pop AS (
  SELECT banner_id AS ChestID, item_id,
    MAX(pop_score_i) AS pop_score
  FROM main.pubgm_bi.pubgm_economy_gacha_popularity_daily
  WHERE banner_type = 'crate'
  GROUP BY banner_id, item_id
)
SELECT CAST(ic.item_id AS STRING) AS item_id,
  cm.crate,
  CAST(cm.launch_chest_date AS STRING) AS launch,
  CAST(cm.duration AS INT) AS duration,
  CAST(cm.end_date AS STRING) AS end_date,
  -- 최신 인기도: pop_score_i 우선, 없으면 종전 공식 fallback
  ROUND(COALESCE(pop.pop_score, ic.item_cnt * cm.total_amount / NULLIF(ct.total_cnt, 0) / 10000.0), 2) AS score
FROM item_in_chest ic
JOIN chest_map cm ON ic.ChestID = cm.ChestID
JOIN chest_totals ct ON ic.ChestID = ct.ChestID
LEFT JOIN pubgm_mart.pubgm_item p ON ic.item_id = p.itemid
LEFT JOIN (
  SELECT item_id,
    MAX(item_name_jp) AS item_name_jp, MAX(item_name_en) AS item_name_en,
    MAX(item_color_level) AS item_color_level
  FROM log_pubgm_meta.meta_item GROUP BY item_id
) mi ON mi.item_id = ic.item_id
LEFT JOIN pop ON pop.ChestID = ic.ChestID AND pop.item_id = ic.item_id
WHERE TRY_CAST(COALESCE(CAST(p.grade AS STRING), CAST(mi.item_color_level AS STRING)) AS INT) >= 5
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%トークン%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%コイン%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%かけら%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%塗装液%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ビーズ%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%銃器部品%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%銃器クレート%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%スプレー%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%ドン勝メダル%'
  AND COALESCE(p.japanese, mi.item_name_jp, '') NOT LIKE '%パラシュートスモーク%'
  AND COALESCE(p.english, mi.item_name_en, '') NOT LIKE '%batch%'
  AND COALESCE(p.english, mi.item_name_en, '') NOT LIKE '%Spray%'
ORDER BY ic.item_id, cm.launch_chest_date
"""

# ── SQL 5-B: 재판매 후보 — 전체 판매이력별 상자 구매자수 (user_use_uc_info) ──────
# 직전 1개월 purchasing_power_user 기준 과금 레벨 분류
# itemflow(igoodsid=item_id) 기반 — 실제 아이템 획득자 집계 (스핀과 동일 방식)
SQL_RESALE_HIST_ALL = """
WITH target AS (
  {ALL_ITEM_CTE}
),
acquirers AS (
  SELECT CAST(t.item_id AS BIGINT) AS item_id, t.crate, t.prev_month_end,
    CAST(f.vopenid AS STRING) AS vopenid
  FROM log_pubgm_ingame_live.itemflow f
  JOIN target t ON f.igoodsid = CAST(t.item_id AS BIGINT)
    AND f.event_date >= t.launch AND f.event_date <= t.end_date
  WHERE f.reason IN (4,129,16803,16804,16805)
    AND f.event_date >= '{MIN_EVENT_DATE}' AND f.event_date <= '{MAX_EVENT_DATE}'
  GROUP BY t.item_id, t.crate, t.prev_month_end, f.vopenid
),
prev_level AS (
  SELECT CAST(p.vopenid AS STRING) AS vopenid, p.pay_amt_duringLast30days_tag AS pay_level, t.item_id, t.crate
  FROM pubgm_mart.purchasing_power_user p
  JOIN target t ON p.std_dt = t.prev_month_end AND p.country = 'JP'
)
SELECT CAST(a.item_id AS STRING) AS item_id, a.crate,
  CASE WHEN pl.pay_level IS NULL OR pl.pay_level = 'Lv_0' THEN 'Non-Paid' ELSE pl.pay_level END AS pay_level,
  COUNT(DISTINCT a.vopenid) AS acquirers
FROM acquirers a
INNER JOIN prev_level pl ON a.vopenid = pl.vopenid AND a.item_id = pl.item_id AND a.crate = pl.crate
GROUP BY a.item_id, a.crate, pl.pay_level
ORDER BY a.item_id, a.crate, pl.pay_level
"""

# ── SQL 5-B1b: 상자 아이템 획득자수 — itemflow 기반, 당월 과금 기준 ─────────
SQL_RESALE_HIST_ALL_CUR = """
WITH target AS (
  {ALL_ITEM_CTE}
),
acquirers AS (
  SELECT CAST(t.item_id AS BIGINT) AS item_id, t.crate, t.cur_month_end,
    CAST(f.vopenid AS STRING) AS vopenid
  FROM log_pubgm_ingame_live.itemflow f
  JOIN target t ON f.igoodsid = CAST(t.item_id AS BIGINT)
    AND f.event_date >= t.launch AND f.event_date <= t.end_date
  WHERE f.reason IN (4,129,16803,16804,16805)
    AND f.event_date >= '{MIN_EVENT_DATE}' AND f.event_date <= '{MAX_EVENT_DATE}'
  GROUP BY t.item_id, t.crate, t.cur_month_end, f.vopenid
),
cur_level AS (
  SELECT CAST(p.vopenid AS STRING) AS vopenid, p.pay_amt_duringLast30days_tag AS pay_level, t.item_id, t.crate
  FROM pubgm_mart.purchasing_power_user p
  JOIN target t ON p.std_dt = t.cur_month_end AND p.country = 'JP'
)
SELECT CAST(a.item_id AS STRING) AS item_id, a.crate,
  CASE WHEN cl.pay_level IS NULL OR cl.pay_level = 'Lv_0' THEN 'Non-Paid' ELSE cl.pay_level END AS pay_level,
  COUNT(DISTINCT a.vopenid) AS acquirers
FROM acquirers a
INNER JOIN cur_level cl ON a.vopenid = cl.vopenid AND a.item_id = cl.item_id AND a.crate = cl.crate
GROUP BY a.item_id, a.crate, cl.pay_level
ORDER BY a.item_id, a.crate, cl.pay_level
"""

# ── SQL 5-B2: 스핀 아이템 획득자수 — itemflow 기반, 직전월 과금 기준 ──────────────
# user_use_uc_info에 스핀 구매 기록 없음 → itemflow(reason in crate-acquisition set)로 아이템 획득 유저 추출
SQL_RESALE_HIST_SPIN = """
WITH target AS (
  {SPIN_ITEM_CTE}
),
acquirers AS (
  SELECT CAST(t.item_id AS BIGINT) AS item_id, t.crate, t.prev_month_end,
    CAST(f.vopenid AS STRING) AS vopenid
  FROM log_pubgm_ingame_live.itemflow f
  JOIN target t ON f.igoodsid = CAST(t.item_id AS BIGINT)
    AND f.event_date >= t.launch AND f.event_date <= t.end_date
  WHERE f.reason IN (4,129,16803,16804,16805)
    AND f.event_date >= '{MIN_EVENT_DATE}' AND f.event_date <= '{MAX_EVENT_DATE}'
  GROUP BY t.item_id, t.crate, t.prev_month_end, f.vopenid
),
prev_level AS (
  SELECT CAST(p.vopenid AS STRING) AS vopenid, p.pay_amt_duringLast30days_tag AS pay_level,
    t.item_id, t.crate
  FROM pubgm_mart.purchasing_power_user p
  JOIN target t ON p.std_dt = t.prev_month_end AND p.country = 'JP'
)
SELECT CAST(a.item_id AS STRING) AS item_id, a.crate,
  CASE WHEN pl.pay_level IS NULL OR pl.pay_level = 'Lv_0' THEN 'Non-Paid' ELSE pl.pay_level END AS pay_level,
  COUNT(DISTINCT a.vopenid) AS acquirers
FROM acquirers a
INNER JOIN prev_level pl ON a.vopenid = pl.vopenid
  AND a.item_id = pl.item_id AND a.crate = pl.crate
GROUP BY a.item_id, a.crate, pl.pay_level
ORDER BY a.item_id, a.crate, pl.pay_level
"""

# ── SQL 5-B3: 스핀 아이템 획득자수 — itemflow 기반, 당월 과금 기준 ───────────────
SQL_RESALE_HIST_SPIN_CUR = """
WITH target AS (
  {SPIN_ITEM_CTE}
),
acquirers AS (
  SELECT CAST(t.item_id AS BIGINT) AS item_id, t.crate, t.cur_month_end,
    CAST(f.vopenid AS STRING) AS vopenid
  FROM log_pubgm_ingame_live.itemflow f
  JOIN target t ON f.igoodsid = CAST(t.item_id AS BIGINT)
    AND f.event_date >= t.launch AND f.event_date <= t.end_date
  WHERE f.reason IN (4,129,16803,16804,16805)
    AND f.event_date >= '{MIN_EVENT_DATE}' AND f.event_date <= '{MAX_EVENT_DATE}'
  GROUP BY t.item_id, t.crate, t.cur_month_end, f.vopenid
),
cur_level AS (
  SELECT CAST(p.vopenid AS STRING) AS vopenid, p.pay_amt_duringLast30days_tag AS pay_level,
    t.item_id, t.crate
  FROM pubgm_mart.purchasing_power_user p
  JOIN target t ON p.std_dt = t.cur_month_end AND p.country = 'JP'
)
SELECT CAST(a.item_id AS STRING) AS item_id, a.crate,
  CASE WHEN pl.pay_level IS NULL OR pl.pay_level = 'Lv_0' THEN 'Non-Paid' ELSE pl.pay_level END AS pay_level,
  COUNT(DISTINCT a.vopenid) AS acquirers
FROM acquirers a
INNER JOIN cur_level pl ON a.vopenid = pl.vopenid
  AND a.item_id = pl.item_id AND a.crate = pl.crate
GROUP BY a.item_id, a.crate, pl.pay_level
ORDER BY a.item_id, a.crate, pl.pay_level
"""

# ── SQL 5-C: 재판매 후보 — 최근 보유량 (현재 과금 레벨 기준) ─────────────────
SQL_RESALE_OWN = """
WITH target AS (
  {CRATE_CTE}
),
all_buyers AS (
  SELECT u.product, u.vopenid
  FROM pubgm_mart.user_use_uc_info u
  JOIN target t ON u.product = t.crate
  WHERE u.country = 'JP'
  GROUP BY u.product, u.vopenid
),
prev3m AS (
  SELECT vopenid, SUM(COALESCE(PaidChgAmount, 0)) / 3.0 AS avg_monthly_uc
  FROM pubgm_mart.ucpurchase_individual
  WHERE date >= DATE_FORMAT(ADD_MONTHS(LAST_DAY(CURRENT_DATE()), -3), 'yyyy-MM-01')
    AND date <= LAST_DAY(ADD_MONTHS(CURRENT_DATE(), -1))
  GROUP BY vopenid
),
curr_level AS (
  SELECT b.vopenid,
    CASE
      WHEN COALESCE(p.avg_monthly_uc, 0) = 0      THEN 'Non-Paid'
      WHEN COALESCE(p.avg_monthly_uc, 0) <= 1200  THEN 'Lv_1'
      WHEN COALESCE(p.avg_monthly_uc, 0) <= 3000  THEN 'Lv_2'
      WHEN COALESCE(p.avg_monthly_uc, 0) <= 6000  THEN 'Lv_3'
      WHEN COALESCE(p.avg_monthly_uc, 0) <= 18000 THEN 'Lv_4'
      WHEN COALESCE(p.avg_monthly_uc, 0) <= 30000 THEN 'Lv_5'
      WHEN COALESCE(p.avg_monthly_uc, 0) <= 60000 THEN 'Lv_6'
      ELSE 'Lv_7'
    END AS pay_level
  FROM (SELECT DISTINCT vopenid FROM all_buyers) b
  LEFT JOIN prev3m p ON b.vopenid = p.vopenid
)
SELECT b.product as crate,
  c.pay_level,
  COUNT(DISTINCT b.vopenid) as holders
FROM all_buyers b
LEFT JOIN curr_level c ON b.vopenid = c.vopenid
GROUP BY b.product, c.pay_level
ORDER BY b.product, c.pay_level
"""

# ── Hybrid A: xlsx 미포함(과거) banner 복원용 fallback ────────────────────────
# `Crate id.xlsx` 는 최근 상자(~2024-07+)만 커버 → 그 이전 banner 는 매핑에서 탈락해
# 아이템 판매이력이 잘렸음(첫판매가 2024로 보이는 원인). gacha_popularity 의 banner
# start_date 를 gacha_buy_stat(상자명+start_date, 전체이력)에 매칭하고, 같은 날 JP 상자가
# 여럿이면 구매자 수(user_count) 최다 = 실제 featured 상자로 tiebreak. KR 상자는 제외.
# 주의: xlsx 매핑이 우선(fallback 은 xlsx 미포함 banner 만 채움).
SQL_CHEST_MAP_FALLBACK = """
SELECT bid AS ChestID, crate FROM (
  SELECT b.bid,
         gs.CommodityName AS crate,
         ROW_NUMBER() OVER (PARTITION BY b.bid ORDER BY gs.uc DESC, gs.CommodityName) AS rn
  FROM (
    SELECT DISTINCT CAST(banner_id AS BIGINT) AS bid, start_date
    FROM main.pubgm_bi.pubgm_economy_gacha_popularity_daily
    WHERE banner_type = 'crate'
  ) b
  JOIN (
    SELECT start_date, CommodityName, SUM(user_count) AS uc
    FROM pubgm_mart.gacha_buy_stat
    WHERE CommodityName NOT LIKE '%KR'
    GROUP BY start_date, CommodityName
  ) gs ON gs.start_date = b.start_date
) WHERE rn = 1
"""

def main():
    token = get_token()
    if not token:
        print("DATABRICKS_TOKEN not found", file=sys.stderr); sys.exit(1)

    def load_existing_const(name, default):
        dist_dir_check = os.environ.get('ITEM_DIST_DIR') or os.path.join(os.path.dirname(__file__), 'dist')
        dist_path = os.path.join(dist_dir_check, 'index.html')
        if not os.path.exists(dist_path):
            return default
        try:
            with open(dist_path) as f:
                html = f.read()
            m = re.search(rf"const {re.escape(name)}\s*=\s*([\s\S]*?);\s*(?://[^\n]*)?\n", html)
            return json.loads(m.group(1)) if m else default
        except Exception as e:
            print(f"Warning: failed to load existing {name}: {e}")
            return default

    SPIN_XLSX = os.environ.get('ITEM_SPIN_XLSX') or os.path.join(os.path.dirname(__file__), 'Spin.xlsx')
    spin_name_map = {}
    if os.path.exists(SPIN_XLSX):
        import openpyxl as _opx
        _wb = _opx.load_workbook(SPIN_XLSX, read_only=True, data_only=True)
        _ws = _wb.active
        for _row in _ws.iter_rows(min_row=3, values_only=True):
            if len(_row) >= 4 and _row[2] and _row[3]:
                try:
                    spin_name_map[str(int(float(_row[2])))] = str(_row[3])
                except (ValueError, TypeError):
                    continue
        _wb.close()
    def spin_crate_label(spin_id, spin_type, launch):
        name = spin_name_map.get(str(spin_id))
        if name: return f'{name} ({launch})'
        return f'Spin #{spin_id} ({launch})' if spin_id else f'Spin-{spin_type} ({launch})'

    # Authoritative crate mapping from `Crate id.xlsx` (物品id=banner_id/ChestID, 商品名称=crate name).
    CRATE_XLSX = os.environ.get('ITEM_CRATE_XLSX') or os.path.join(os.path.dirname(__file__), 'Crate id.xlsx')
    crate_id_map = {}  # banner_id(ChestID) -> crate name
    if os.path.exists(CRATE_XLSX):
        import openpyxl as _opx2
        _wb2 = _opx2.load_workbook(CRATE_XLSX, read_only=True, data_only=True)
        _ws2 = _wb2.active
        for _row in _ws2.iter_rows(min_row=2, values_only=True):
            # col B (idx1) = 物品id (banner_id), col G (idx6) = 商品名称 (crate name)
            if len(_row) > 6 and _row[1] is not None and _row[6]:
                try:
                    _bid = int(float(_row[1]))
                except (ValueError, TypeError):
                    continue
                _name = str(_row[6]).strip()
                if _name:
                    crate_id_map[_bid] = _name
        _wb2.close()
    if not crate_id_map:
        raise RuntimeError(f"Crate id.xlsx mapping empty/missing at {CRATE_XLSX} — cannot map crates")
    _xlsx_cnt = len(crate_id_map)
    # Hybrid A: xlsx 미포함(과거) banner 를 gacha_buy_stat 날짜+최다구매자 매칭으로 복원 (xlsx 우선)
    print("Querying fallback banner->crate (gacha_buy_stat date+max-user) for pre-xlsx history...")
    _fb_added = 0
    try:
        for r in run_query(token, SQL_CHEST_MAP_FALLBACK):
            bid = int(r['ChestID']); nm = (r['crate'] or '').strip()
            if nm and bid not in crate_id_map:   # xlsx 매핑이 우선 — 덮어쓰지 않음
                crate_id_map[bid] = nm
                _fb_added += 1
    except Exception as e:
        print(f"Warning: chest_map fallback failed (xlsx-only로 진행): {e}")
    _chest_map_values = ', '.join(
        "(%d, '%s')" % (bid, name.replace("'", "''")) for bid, name in crate_id_map.items()
    )
    print(f"Crate mapping: xlsx {_xlsx_cnt} + fallback {_fb_added} = {len(crate_id_map)} banner_id->crate")

    print("Querying crate popular items...")
    raw_crate = run_query(token, SQL_CRATE_ITEMS.replace('{CHEST_MAP_VALUES}', _chest_map_values))
    print("Querying crate pay level buyer history (prev-month basis)...")
    raw_crate_lv = run_query(token, SQL_CRATE_LV_HIST)
    crate_lv_hist = {}
    crate_lv_basis = {}  # 'prev_month' | 'lifetime_spin' (fallback only)
    for r in raw_crate_lv:
        c = r['crate']
        if c not in crate_lv_hist:
            crate_lv_hist[c] = {}
        crate_lv_hist[c][r['pay_level']] = {'users': int(r['acquirers'] or 0), 'uc': int(r['total_uc'] or 0)}
        crate_lv_basis[c] = 'prev_month'
    print("Querying box pay level user history fallback (crate_kpi_info, for missing crates)...")
    raw_box_lv = run_query(token, SQL_BOX_LV_HIST)
    for r in raw_box_lv:
        c = r['crate']
        if c not in crate_lv_hist:  # SQL_CRATE_LV_HIST에서 이미 있으면 덮어쓰지 않음
            crate_lv_hist[c] = {}
            # crate_kpi_info 의 lv*_user/amount 은 pay_amt_duringLast30days_tag 기준 분류 → prev_month
            crate_lv_basis[c] = 'prev_month'
            for i in range(1, 8):
                lv = f'Lv_{i}'
                crate_lv_hist[c][lv] = {
                    'users': int(r[f'lv{i}_user'] or 0),
                    'uc':    int(r[f'lv{i}_amount'] or 0)
                }
    print("Querying spin pay level user history (user_uc_chg_subreason_info, prev-month basis)...")
    raw_spin_lv_prev = run_query(token, SQL_SPIN_LV_HIST_PREV)
    for r in raw_spin_lv_prev:
        _sid = str(r.get('spin_contents') or '')
        _stype = str(r.get('spin_type') or '')
        _slaunch = str(r.get('launch') or '')[:10]
        c = spin_crate_label(_sid, _stype, _slaunch)
        if c not in crate_lv_hist:
            crate_lv_hist[c] = {}
        crate_lv_basis[c] = 'prev_month'
        lv = r.get('pay_level') or 'Non-Paid'
        if lv == 'Non-Paid':
            continue  # 차트는 Lv_1~7 만 표시
        crate_lv_hist[c][lv] = {
            'users': int(r.get('users') or 0),
            'uc':    int(r.get('total_uc') or 0)
        }
    print("Querying spin pay level user history fallback (spin_kpi_stat, lifetime basis)...")
    raw_spin_lv = run_query(token, SQL_SPIN_LV_HIST)
    for r in raw_spin_lv:
        _sid = str(r.get('spin_contents') or '')
        _stype = str(r.get('spin_type') or '')
        _slaunch = str(r.get('launch') or '')[:10]
        c = spin_crate_label(_sid, _stype, _slaunch)
        if c in crate_lv_hist and crate_lv_basis.get(c) == 'prev_month':
            continue  # prev_month 데이터가 이미 있으면 덮어쓰지 않음
        if c not in crate_lv_hist:
            crate_lv_hist[c] = {}
        crate_lv_basis[c] = 'lifetime_spin'
        for i in range(1, 8):
            lv = f'Lv_{i}'
            crate_lv_hist[c][lv] = {
                'users': int(r[f'lv{i}_user'] or 0),
                'uc':    int(r[f'lv{i}_amount'] or 0)
            }
    print("Querying crate pay level buyer history (current-month basis)...")
    raw_crate_lv_cur = run_query(token, SQL_CRATE_LV_HIST_CUR)
    crate_lv_hist_cur = {}
    for r in raw_crate_lv_cur:
        c = r['crate']
        if c not in crate_lv_hist_cur:
            crate_lv_hist_cur[c] = {}
        crate_lv_hist_cur[c][r['pay_level']] = int(r['acquirers'] or 0)
    print("Querying spin popular items...")
    raw_spin  = run_query(token, SQL_SPIN_ITEMS)
    print("Querying box item→crate map (all boxes via interesting_item)...")
    raw_box_crate_map = run_query(token, SQL_BOX_CRATE_MAP.replace('{CHEST_MAP_VALUES}', _chest_map_values))
    print("Querying box item→crate map (itemflow-based, for missing items)...")
    raw_box_item_flow = run_query(token, SQL_BOX_ITEM_FLOW)
    print("Querying box item→crate map (depothighvalueitem-based, for SET items)...")
    raw_box_depot_map = run_query(token, SQL_BOX_DEPOT_MAP)
    print("Querying spin item→crate map (all spins, no date filter)...")
    raw_spin_crate_map = run_query(token, SQL_SPIN_CRATE_MAP)
    print("Querying item last-seen dates (target items via itemflow)...")
    last_seen_iids = set()
    for _rows in (raw_crate, raw_spin, raw_box_crate_map, raw_box_item_flow, raw_box_depot_map, raw_spin_crate_map):
        for _r in _rows:
            try:
                _iid = str(int(float(_r.get('item_id') or 0)))
            except (ValueError, TypeError):
                continue
            if _iid and _iid != '0':
                last_seen_iids.add(_iid)
    if last_seen_iids:
        _vals = ','.join(f"({int(iid)})" for iid in sorted(last_seen_iids, key=lambda x: int(x)))
        last_seen_sql = f"""
WITH target AS (
  SELECT item_id FROM (VALUES {_vals}) t(item_id)
)
SELECT CAST(f.igoodsid AS STRING) AS igoodsid, MAX(f.event_date) AS last_seen
FROM log_pubgm_ingame_live.itemflow f
JOIN target t ON f.igoodsid = t.item_id
WHERE f.reason IN (4,129,16803,16804,16805)
  AND f.event_date >= '2020-01-01'
GROUP BY f.igoodsid
"""
        raw_last_seen = run_query(token, last_seen_sql)
    else:
        raw_last_seen = []
    last_seen_map = {str(int(float(r['igoodsid']))): str(r['last_seen']) for r in raw_last_seen}

    raw_items = raw_crate + raw_spin
    item_data = []
    for r in raw_items:
        iid = str(r['item_id'])
        crate_last_dt = r.get('last_dt', '') or ''
        flow_last_dt  = last_seen_map.get(iid, '')
        # itemflow 기준 최근 획득일이 더 최신이면 사용
        last_dt = max(crate_last_dt, flow_last_dt)
        # 스핀 아이템은 spin_crate_label 형식으로 통일 (RESALE_ITEMS, CRATE_LV_HIST와 키 일치)
        if r.get('spin_id') is not None:
            _cname = spin_crate_label(str(r.get('spin_id') or ''), str(r.get('spin_type') or ''), str(r.get('launch_chest_date') or '')[:10])
        else:
            _cname = r['crate_name']
        item_data.append({
            'item_id':    r['item_id'],
            'crate':      _cname,
            'start':      r['launch_chest_date'],
            'duration':   int(r['duration'] or 0),
            'ja':         r['japanese'],
            'ko':         r['korean'],
            'en':         r['english'],
            'grade':      r['grade'],
            'score':      float(r['popular_score'] or 0),
            'score_day':  float(r['score_daily']) if r.get('score_daily') else None,
            'sales_uc':   int(r['total_sales_uc'] or 0),
            'users':      int(r['total_user'] or 0),
            'last_dt':    last_dt,
            'crate_dt':   crate_last_dt,  # 판매중 배지용: crate_kpi_info 기준
            'lv_uc':      [int(r.get(f'lv{i}_uc') or 0) for i in range(1,8)] if r.get('lv1_uc') is not None else None,
        })

    print("Querying gold skin ownership...")
    raw_gold = run_query(token, SQL_GOLD)
    gold_data = [{'lv':r['pay_level'],'item_id':r['itemid'],'ja':r['japanese'],
                  'en':r['english'],'holders':int(r['holders'])} for r in raw_gold]

    print("Querying product preference (box + spin unified, calendar prev-month basis)...")
    raw_pref = run_query(token, SQL_PRODUCT_PREFER)
    # 스핀 라벨 매핑용 launch 데이터 — spin_kpi_stat 의 latest launch 가져오기
    raw_spin_launch = run_query(token, """
        SELECT CAST(spin_contents AS STRING) AS spin_id,
          CAST(spin_type AS STRING) AS spin_type,
          CAST(launch_spin_date AS STRING) AS launch
        FROM pubgm_mart.spin_kpi_stat WHERE country = 'JP'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
    """)
    spin_label_map = {}
    for r in raw_spin_launch:
        _sid = str(r.get('spin_id') or '')
        _stype = str(r.get('spin_type') or '')
        _launch = str(r.get('launch') or '')[:10]
        spin_label_map[_sid] = spin_crate_label(_sid, _stype, _launch)
    product_data = []
    for r in raw_pref:
        ptype = r.get('product_type')
        pid   = str(r.get('product_id') or '')
        if ptype == 'spin':
            name = spin_label_map.get(pid, f'Spin #{pid}')
        else:
            name = pid
        product_data.append({
            'ym':      r.get('std_ym'),
            'method':  r.get('method'),
            'lv':      r.get('pay_level'),
            'product': name,
            'type':    ptype,
            'uc':      int(r.get('uc') or 0),
            'buys':    int(r.get('buys') or 0),
            'users':   int(r.get('users') or 0),
        })

    print("Reusing item ownership data for hidden gold tab...")
    own_data = load_existing_const('OWNERSHIP_DATA', {})

    print("Querying resale candidate items...")
    cutoff_dt = (datetime.now().date() - timedelta(days=180)).isoformat()  # 180일 전
    raw_resale_all = run_query(token, SQL_RESALE_ITEMS.replace('{CHEST_MAP_VALUES}', _chest_map_values))
    best_rows = {}  # {item_id_str: row}  rn=1인 행 (최고 점수 상자)
    for r in raw_resale_all:
        iid = str(r['item_id'])
        if int(r.get('rn') or 0) == 1:
            best_rows[iid] = r

    print("Querying full item sale history (interesting_item-based)...")
    raw_item_hist = run_query(token, SQL_ITEM_HISTORY.replace('{CHEST_MAP_VALUES}', _chest_map_values))
    item_history = {}  # {item_id_str: [{crate, start, duration, score, end_date}, ...]}
    for r in raw_item_hist:
        iid = str(r['item_id'])
        if iid not in item_history:
            item_history[iid] = []
        item_history[iid].append({
            'crate':    r['crate'],
            'start':    r['launch'] or '',
            'duration': int(r.get('duration') or 0),
            'score':    float(r['score'] or 0),
            'end_date': r.get('end_date') or '',
        })
    for iid in item_history:
        item_history[iid].sort(key=lambda x: x['start'])

    # Authoritative crate membership from box_crate_map (Crate id.xlsx-based, banner_id→crate).
    # Seed item_history for items missing from the interesting_item history (e.g. items
    # absent from pubgm_item, like 1407618) so the fuzzy itemflow/depot supplement below
    # cannot mis-assign their crate. box_crate_map is authoritative → it takes priority,
    # and these iids become part of iids_with_reliable_map so the fuzzy pass skips them.
    for r in raw_box_crate_map:
        try:
            iid = str(int(float(r.get('item_id') or 0)))
        except (ValueError, TypeError):
            continue
        crate  = str(r.get('crate_name') or '')
        launch = str(r.get('launch') or '')
        dur    = r.get('duration') or 0
        if not iid or iid == '0' or not crate or not launch or not dur:
            continue
        try:
            launch_dt = datetime.strptime(launch[:10], '%Y-%m-%d').date()
            end_date  = (launch_dt + timedelta(days=int(dur))).isoformat()
        except Exception:
            continue
        if iid not in item_history:
            item_history[iid] = []
        if crate not in {h['crate'] for h in item_history[iid]}:
            item_history[iid].append({
                'crate':    crate,
                'start':    launch,
                'duration': int(dur),
                'score':    0.0,
                'end_date': end_date,
            })
    for iid in item_history:
        item_history[iid].sort(key=lambda x: x['start'])

    # Authoritative item→crate history from Tableau export (Popular_crate_info, 2018-11~2024-08).
    # crate_name↔item_id 확정 매핑(매출수치 제외) → fuzzy(itemflow/depot)보다 우선 + reliable 로 마킹해
    # 과거 상자 오귀속(예: 1400808 이 2024-12 크리스마스로 잘못 붙던 문제) 차단. ~2024/8 커버, 이후 상자는 별도.
    HIST_CSV = os.environ.get('ITEM_CRATE_HIST_CSV') or os.path.join(os.path.dirname(__file__), 'crate_item_hist.csv')
    if os.path.exists(HIST_CSV):
        import csv as _csv
        _seed_n = 0
        with open(HIST_CSV, newline='', encoding='utf-8') as _f:
            for row in _csv.DictReader(_f):
                iid = str(row.get('item_id') or '').strip()
                crate = str(row.get('crate') or '').strip()
                start = str(row.get('start') or '').strip()
                if not iid or iid == '0' or not crate:
                    continue
                try:
                    score = float(row.get('score') or 0)
                except (ValueError, TypeError):
                    score = 0.0
                if iid not in item_history:
                    item_history[iid] = []
                if crate not in {h['crate'] for h in item_history[iid]}:
                    item_history[iid].append({
                        'crate': crate, 'start': start, 'duration': 0,
                        'score': score, 'end_date': '',
                    })
                    _seed_n += 1
        for iid in item_history:
            item_history[iid].sort(key=lambda x: x['start'])
        print(f"Tableau crate_item_hist seed: +{_seed_n} entries from {HIST_CSV}")
    else:
        print(f"Warning: crate_item_hist.csv not found at {HIST_CSV} — authoritative history seed skipped")

    # itemflow/depothighvalueitem 기반 매핑 보완 — interesting_item 컷오프 이후 신규 상자 아이템 추가
    # interesting_item/Tableau/spin 기반 매핑이 이미 있는 아이템은 스킵 (depot false-positive 방지)
    iids_with_reliable_map = set(item_history.keys())
    # 스핀 아이템도 reliable map으로 간주 (item_history에는 없지만 spin crate map에 있음)
    for r in raw_spin_crate_map:
        try:
            iids_with_reliable_map.add(str(int(float(r.get('item_id') or 0))))
        except (ValueError, TypeError):
            pass
    # fuzzy fallback(itemflow/depot)은 reliable map(interesting_item/Tableau/spin) 없는 아이템에만 적용.
    # ⚠ 과거 버그: co-occurring 상자를 캡 없이 전부 append → 세트/고등급 아이템 1개가 동시기
    #   상자 10개+에 잘못 귀속됨(예: 1406413 Mutant Warlordセット → 11개 상자, 대표도 오매칭).
    #   원인: SQL_BOX_ITEM_FLOW 는 아이템당 상자 여러개 반환(같은날 buy+acquire 교차오염),
    #   SQL_BOX_DEPOT_MAP 는 상자당 보유자 co-occurrence(인기아이템은 모든 상자와 겹침).
    #   → 상자 아이템은 사실상 1개 상자 소속이므로, 아이템별 후보 상자를 모아
    #   '지배 상자'(획득자수 acq_count 최다)만 채택한다. FUZZY_KEEP_RATIO: 최다 대비 이 비율
    #   이상인 상자만 유지(강한 재출시 후보 보존), 최소 1개는 항상 유지.
    FUZZY_KEEP_RATIO = 0.6
    _fuzzy_cand = {}  # iid -> {crate: {'launch','dur','acq','end_date'}}
    for r in list(raw_box_item_flow) + list(raw_box_depot_map):
        try:
            iid = str(int(float(r.get('item_id') or 0)))
        except (ValueError, TypeError):
            continue
        if iid in iids_with_reliable_map:
            continue  # 이미 interesting_item/Tableau/spin 매핑 있음
        crate = str(r.get('crate_name') or '')
        launch = str(r.get('launch') or '')
        dur   = r.get('duration') or 0
        if not iid or not crate or not launch or not dur: continue
        try:
            launch_dt = datetime.strptime(launch[:10], '%Y-%m-%d').date()
            end_date  = (launch_dt + timedelta(days=int(dur))).isoformat()
        except Exception:
            continue
        acq = float(r.get('acq_count') or 0)
        cand = _fuzzy_cand.setdefault(iid, {})
        prev = cand.get(crate)
        if prev is None or acq > prev['acq']:  # itemflow/depot 두 소스 중 큰 acq_count 채택
            cand[crate] = {'launch': launch, 'dur': int(dur), 'acq': acq, 'end_date': end_date}
    _fuzzy_added = _fuzzy_dropped = 0
    for iid, cand in _fuzzy_cand.items():
        rows = sorted(cand.items(), key=lambda kv: -kv[1]['acq'])
        thr = (rows[0][1]['acq'] or 0) * FUZZY_KEEP_RATIO
        kept = [(c, v) for c, v in rows if v['acq'] >= thr] or rows[:1]
        _fuzzy_dropped += len(rows) - len(kept)
        for crate, v in kept:
            if iid not in item_history:
                item_history[iid] = []
            if crate not in {h['crate'] for h in item_history[iid]}:
                item_history[iid].append({
                    'crate':    crate,
                    'start':    v['launch'],
                    'duration': v['dur'],
                    'score':    v['acq'] / 10.0,
                    'end_date': v['end_date'],
                })
                _fuzzy_added += 1
        item_history[iid].sort(key=lambda x: x['start'])
    print(f"Fuzzy fallback: {len(_fuzzy_cand)} items → kept {_fuzzy_added} crate-links, "
          f"dropped {_fuzzy_dropped} co-occurrence tail (ratio {FUZZY_KEEP_RATIO})")

    # 재판매 후보: rn=1 + total_amount/std_dt 필터 (상위 300개)
    resale_items = []
    for iid, r in best_rows.items():
        if int(r.get('total_amount') or 0) < 100000:
            continue
        if (r.get('last_dt') or '') >= cutoff_dt:
            continue
        crate_last = r['last_dt'] or ''
        flow_last  = last_seen_map.get(iid, '')
        last_dt    = max(crate_last, flow_last)
        resale_items.append({
            'item_id': r['item_id'], 'crate': r['crate'],
            'ja': r['japanese'], 'ko': r['korean'], 'en': r['english'],
            'grade': r['grade'], 'score': float(r['score'] or 0),
            'sales_uc': int(r.get('total_amount') or 0),
            'launch': r['launch'], 'last_dt': last_dt,
            'end_date': r.get('end_date') or '',
            'lv_uc': [int(r.get(f'lv{i}_uc') or 0) for i in range(1, 8)],
            'type': 'box',
        })
    resale_items.sort(key=lambda x: -x['score'])
    resale_items = resale_items[:300]

    def _prev_month_end_for(date_str):
        d = datetime.strptime(str(date_str)[:10], '%Y-%m-%d').date()
        return (d.replace(day=1) - timedelta(days=1)).isoformat()

    existing_resale_items = load_existing_const('RESALE_ITEMS', [])
    existing_spin_candidates = []
    if isinstance(existing_resale_items, list):
        for ri in existing_resale_items:
            if ri.get('type') != 'spin' or not ri.get('launch'):
                continue
            launch = str(ri.get('launch') or '')[:10]
            existing_spin_candidates.append({
                'item_id': ri.get('item_id'),
                'spin_contents': ri.get('spin_contents') or '',
                'spin_type': ri.get('spin_type') or '',
                'crate': ri.get('crate') or '',
                'japanese': ri.get('japanese') or ri.get('ja') or '',
                'korean': ri.get('korean') or ri.get('ko') or '',
                'english': ri.get('english') or ri.get('en') or '',
                'grade': ri.get('grade') or '',
                'launch': launch,
                'end_date': str(ri.get('end_date') or '')[:10],
                'prev_month_end': ri.get('prev_month_end') or _prev_month_end_for(launch),
                'last_dt': ri.get('last_dt') or '',
                'score': ri.get('score') or 0,
                'total_amount': ri.get('total_amount') or ri.get('sales_uc') or 0,
            })
    if existing_spin_candidates:
        print(f"Reusing resale spin candidates from existing dashboard ({len(existing_spin_candidates)} items)...")
        raw_resale_spin = existing_spin_candidates
    else:
        print("Querying resale spin candidates...")
        raw_resale_spin = run_query(token, SQL_RESALE_SPIN)
    for r in raw_resale_spin:
        spin_id  = str(r.get('spin_contents') or '')
        spin_type = str(r.get('spin_type') or '?')
        launch   = str(r.get('launch') or '')[:10]
        if not r.get('crate'):
            r['crate'] = spin_crate_label(spin_id, spin_type, launch)
    resale_items += [{
        'item_id': r['item_id'],
        'crate': r['crate'],
        'ja': r.get('japanese') or '', 'ko': r.get('korean') or '', 'en': r.get('english') or '',
        'grade': r.get('grade') or '', 'score': float(r.get('score') or 0),
        'sales_uc': int(r.get('total_amount') or 0),
        'launch': r['launch'],
        'end_date': r.get('end_date', ''),
        'last_dt': max(r.get('last_dt') or '', last_seen_map.get(str(r['item_id']), '')),
        'lv_uc': None,
        'type': 'spin',
    } for r in raw_resale_spin]

    # CTE 구성 (box + spin 합산)
    all_raw = list(raw_resale_all) + list(raw_resale_spin)
    crate_rows = list({r['crate']: r for r in all_raw}.values())
    if crate_rows:
        # RESALE_OWN: 크레이트 기준 CTE
        crate_cte = "SELECT crate, launch, end_date, prev_month_end FROM (VALUES\n"
        vals_c = [f"  ('{r['crate'].replace(chr(39), chr(39)*2)}','{r['launch']}','{r['end_date']}','{r['prev_month_end']}')"
                  for r in crate_rows]
        crate_cte += ',\n'.join(vals_c) + "\n) t(crate, launch, end_date, prev_month_end)"

        # RESALE_HIST_ALL: 아이템 전체 판매이력별 획득자수 (box: item_history, spin: raw_resale_spin)
        def _last_day(date_str):
            d = datetime.strptime(date_str[:10], '%Y-%m-%d').date()
            return d.replace(day=calendar.monthrange(d.year, d.month)[1]).isoformat()
        def _prev_last_day(date_str):
            d = datetime.strptime(date_str[:10], '%Y-%m-%d').date()
            return (d.replace(day=1) - timedelta(days=1)).isoformat()

        # itemflow 캐시: ITEMFLOW_CACHE 환경변수로 지정된 .json.gz 파일에서 우선 로드.
        # 캐시 없으면 기존 HTML 임베디드 const 에서 폴백.
        itemflow_cache_path = os.environ.get('ITEMFLOW_CACHE')
        if itemflow_cache_path and os.path.exists(itemflow_cache_path):
            print(f"Loading itemflow cache: {itemflow_cache_path}")
            try:
                with gzip.open(itemflow_cache_path, 'rt', encoding='utf-8') as f:
                    _cache = json.load(f)
                existing_resale_hist_all = _cache.get('RESALE_HIST_ALL', {})
                existing_resale_hist_all_cur = _cache.get('RESALE_HIST_ALL_CUR', {})
                print(f"  RESALE_HIST_ALL: {len(existing_resale_hist_all)} items, "
                      f"RESALE_HIST_ALL_CUR: {len(existing_resale_hist_all_cur)} items")
            except Exception as e:
                print(f"Warning: failed to load itemflow cache ({e}) — falling back to HTML")
                existing_resale_hist_all = load_existing_const('RESALE_HIST_ALL', {})
                existing_resale_hist_all_cur = load_existing_const('RESALE_HIST_ALL_CUR', {})
        else:
            existing_resale_hist_all = load_existing_const('RESALE_HIST_ALL', {})
            existing_resale_hist_all_cur = load_existing_const('RESALE_HIST_ALL_CUR', {})

        # itemflow 획득자 집계 커버리지: 2022-01-01 이후 출시된 모든 아이템×상자
        # 이미 캐시된 (item_id, crate) 쌍은 스킵 — 신규 판매분만 신규 쿼리한다.
        ITEMFLOW_HIST_CUTOFF = '2019-01-01'

        def _is_cached(iid_str, crate_name):
            return (iid_str in existing_resale_hist_all
                    and crate_name in existing_resale_hist_all[iid_str])

        all_sales_rows = []
        seen_pairs: set = set()
        fresh_hist_keys = set()
        # 2022-01-01 이후 출시된 모든 item_history 판매분 대상, 캐시 없는 것만 신규 쿼리.
        for iid, sales in item_history.items():
            for sale in sales:
                launch   = sale.get('start') or ''
                end_date = sale.get('end_date') or ''
                crate    = sale.get('crate') or ''
                if not launch or not end_date or not crate: continue
                if launch < ITEMFLOW_HIST_CUTOFF: continue
                if _is_cached(iid, crate): continue
                key = (int(iid), crate)
                if key in seen_pairs: continue
                seen_pairs.add(key)
                fresh_hist_keys.add((str(iid), crate))
                all_sales_rows.append((int(iid), crate, launch, end_date,
                                       _prev_last_day(launch), _last_day(launch)))
        # box_crate_map 보완 — item_history에 누락된 interesting_item 매핑 추가
        for r in raw_box_crate_map:
            iid_s  = str(r.get('item_id') or '')
            crate  = str(r.get('crate_name') or '')
            launch = str(r.get('launch') or '')
            dur    = r.get('duration') or 0
            if not iid_s or not crate or not launch or not dur: continue
            if launch < ITEMFLOW_HIST_CUTOFF: continue
            if _is_cached(iid_s, crate): continue
            try:
                launch_dt = datetime.strptime(launch, '%Y-%m-%d').date()
                end_date  = (launch_dt + timedelta(days=int(dur))).isoformat()
            except Exception:
                continue
            key = (int(iid_s), crate)
            if key not in seen_pairs:
                seen_pairs.add(key)
                fresh_hist_keys.add((str(iid_s), crate))
                all_sales_rows.append((int(iid_s), crate, launch, end_date,
                                       _prev_last_day(launch), _last_day(launch)))
        resale_hist_all = dict(existing_resale_hist_all)
        resale_hist_all_cur = dict(existing_resale_hist_all_cur)
        for iid, crate in fresh_hist_keys:
            if iid in resale_hist_all:
                resale_hist_all[iid].pop(crate, None)
                if not resale_hist_all[iid]:
                    resale_hist_all.pop(iid, None)
            if iid in resale_hist_all_cur:
                resale_hist_all_cur[iid].pop(crate, None)
                if not resale_hist_all_cur[iid]:
                    resale_hist_all_cur.pop(iid, None)
        # box 아이템: user_use_uc_info 기반 (product = crate), 스핀은 product 없어서 빈 결과
        if all_sales_rows:
            from collections import defaultdict

            def run_acq_batches(sql_template, label):
                month_batches = defaultdict(list)
                for row in all_sales_rows:
                    launch = str(row[2] or '')[:10]
                    month = launch[:7] if len(launch) >= 7 else 'unknown'
                    month_batches[month].append(row)
                batches = {}
                for month, rows in month_batches.items():
                    rows = sorted(rows, key=lambda row: (str(row[2])[:10], row[0], row[1]))
                    if len(rows) > 700:
                        for idx in range(0, len(rows), 700):
                            batches[f"{month}#{idx // 700 + 1}"] = rows[idx:idx + 700]
                    else:
                        batches[month] = rows
                merged = []
                for batch_key in sorted(batches):
                    rows = batches[batch_key]
                    min_dt = min(str(row[2])[:10] for row in rows)
                    max_dt = max(str(row[3])[:10] for row in rows)
                    vals_all = ',\n'.join([
                        f"  ({iid},'{crate.replace(chr(39), chr(39)*2)}','{launch}','{end_date}','{prev_m}','{cur_m}')"
                        for iid, crate, launch, end_date, prev_m, cur_m in rows
                    ])
                    all_item_cte = (
                        "SELECT item_id, crate, launch, end_date, prev_month_end, cur_month_end FROM (VALUES\n"
                        + vals_all
                        + "\n) t(item_id, crate, launch, end_date, prev_month_end, cur_month_end)"
                    )
                    print(f"  {label} {batch_key}: {len(rows)} sale rows ({min_dt}~{max_dt})")
                    sql = (sql_template
                           .replace('{ALL_ITEM_CTE}', all_item_cte)
                           .replace('{MIN_EVENT_DATE}', min_dt)
                           .replace('{MAX_EVENT_DATE}', max_dt))
                    merged.extend(run_query(token, sql))
                return merged

            print("Querying recent all-sale acquisitions (itemflow, batched by launch month)...")
            raw_hist_all = run_acq_batches(SQL_RESALE_HIST_ALL, 'prev-month')
            for r in raw_hist_all:
                iid = r['item_id']; c = r['crate']
                if iid not in resale_hist_all: resale_hist_all[iid] = {}
                if c not in resale_hist_all[iid]: resale_hist_all[iid][c] = {}
                resale_hist_all[iid][c][r['pay_level']] = int(r['acquirers'] or 0)

            print("Querying recent all-sale acquisitions cur-month (itemflow, batched by launch month)...")
            raw_hist_all_cur = run_acq_batches(SQL_RESALE_HIST_ALL_CUR, 'cur-month')
            for r in raw_hist_all_cur:
                iid = r['item_id']; c = r['crate']; lv = r['pay_level']
                if iid not in resale_hist_all_cur: resale_hist_all_cur[iid] = {}
                if c not in resale_hist_all_cur[iid]: resale_hist_all_cur[iid][c] = {}
                resale_hist_all_cur[iid][c][lv] = int(r['acquirers'] or 0)

        # spin 아이템: itemflow 기반 (igoodsid = item_id, 직전월/당월 과금 기준)
        # 2022-01-01 이후 출시 spin 모두 커버, 이미 캐시된 (iid, crate) 쌍은 스킵.
        last_day_of_month  = _last_day
        prev_month_last_day = _prev_last_day
        spin_cte_rows = []
        fresh_spin_keys = set()
        spin_seen_keys: set = set()
        for ri in resale_items:
            if ri.get('type') != 'spin': continue
            launch = str(ri.get('launch') or '')[:10]
            end_date = str(ri.get('end_date') or '')[:10]
            crate = ri.get('crate') or ''
            iid_s = str(ri['item_id'])
            if not launch or not end_date or not crate: continue
            if launch < ITEMFLOW_HIST_CUTOFF: continue
            if _is_cached(iid_s, crate): continue
            key = (iid_s, crate)
            if key in spin_seen_keys: continue
            spin_seen_keys.add(key)
            spin_cte_rows.append((int(ri['item_id']), crate, launch, end_date,
                                  prev_month_last_day(launch), last_day_of_month(launch)))
            fresh_spin_keys.add((iid_s, crate))
        # raw_spin_crate_map 신규 아이템 — resale_items에 없는 spin 포함
        for r in raw_spin_crate_map:
            iid_s    = str(r.get('item_id') or '')
            launch   = str(r.get('launch') or '')
            dur      = r.get('duration') or 0
            spin_id  = str(r.get('spin_id') or '')
            spin_type= str(r.get('spin_type') or '')
            if not iid_s or not launch or not dur: continue
            if launch < ITEMFLOW_HIST_CUTOFF: continue
            crate_name = spin_crate_label(spin_id, spin_type, launch)
            if _is_cached(iid_s, crate_name): continue
            key = (iid_s, crate_name)
            if key in spin_seen_keys: continue
            try:
                launch_dt = datetime.strptime(launch, '%Y-%m-%d').date()
                end_date  = (launch_dt + timedelta(days=int(dur))).isoformat()
                spin_cte_rows.append((int(iid_s), crate_name, launch, end_date,
                                      prev_month_last_day(launch), last_day_of_month(launch)))
                spin_seen_keys.add(key)
                fresh_spin_keys.add((iid_s, crate_name))
            except Exception:
                continue
        for iid, crate in fresh_spin_keys:
            if iid in resale_hist_all:
                resale_hist_all[iid].pop(crate, None)
                if not resale_hist_all[iid]:
                    resale_hist_all.pop(iid, None)
            if iid in resale_hist_all_cur:
                resale_hist_all_cur[iid].pop(crate, None)
                if not resale_hist_all_cur[iid]:
                    resale_hist_all_cur.pop(iid, None)
        if spin_cte_rows:
            from collections import defaultdict

            def run_spin_acq_batches(sql_template, label):
                month_batches = defaultdict(list)
                for row in spin_cte_rows:
                    launch = str(row[2] or '')[:10]
                    month = launch[:7] if len(launch) >= 7 else 'unknown'
                    month_batches[month].append(row)
                merged = []
                for batch_key in sorted(month_batches):
                    rows = sorted(month_batches[batch_key], key=lambda row: (str(row[2])[:10], row[0], row[1]))
                    for idx in range(0, len(rows), 700):
                        chunk = rows[idx:idx + 700]
                        chunk_key = f"{batch_key}#{idx // 700 + 1}" if len(rows) > 700 else batch_key
                        min_dt = min(str(row[2])[:10] for row in chunk)
                        max_dt = max(str(row[3])[:10] for row in chunk)
                        spin_cte_vals = ',\n'.join([
                            f"  ({iid},'{crate.replace(chr(39),chr(39)*2)}',"
                            f"'{launch}','{end_date}',"
                            f"'{prev_m}','{cur_m}')"
                            for iid, crate, launch, end_date, prev_m, cur_m in chunk
                        ])
                        spin_item_cte = (
                            "SELECT item_id, crate, launch, end_date, prev_month_end, cur_month_end FROM (VALUES\n"
                            + spin_cte_vals
                            + "\n) t(item_id, crate, launch, end_date, prev_month_end, cur_month_end)"
                        )
                        print(f"  {label} {chunk_key}: {len(chunk)} spin sale rows ({min_dt}~{max_dt})")
                        sql = (sql_template
                               .replace('{SPIN_ITEM_CTE}', spin_item_cte)
                               .replace('{MIN_EVENT_DATE}', min_dt)
                               .replace('{MAX_EVENT_DATE}', max_dt))
                        merged.extend(run_query(token, sql))
                return merged

            print("Querying recent spin acquisitions (itemflow, prev-month basis)...")
            raw_spin_hist = run_spin_acq_batches(SQL_RESALE_HIST_SPIN, 'spin prev-month')
            for r in raw_spin_hist:
                iid = r['item_id']; c = r['crate']
                if iid not in resale_hist_all: resale_hist_all[iid] = {}
                if c not in resale_hist_all[iid]: resale_hist_all[iid][c] = {}
                resale_hist_all[iid][c][r['pay_level']] = int(r['acquirers'] or 0)
            print("Querying recent spin acquisitions (itemflow, cur-month basis)...")
            raw_spin_cur = run_spin_acq_batches(SQL_RESALE_HIST_SPIN_CUR, 'spin cur-month')
            for r in raw_spin_cur:
                iid = r['item_id']; c = r['crate']; lv = r['pay_level']
                if iid not in resale_hist_all_cur: resale_hist_all_cur[iid] = {}
                if c not in resale_hist_all_cur[iid]: resale_hist_all_cur[iid][c] = {}
                resale_hist_all_cur[iid][c][lv] = int(r['acquirers'] or 0)

        # resale_hist (기존): item_first 기준 레벨별 획득자수 (RESALE_HIST_NORM 호환용)
        item_first = {}
        for iid, r in best_rows.items():
            if r.get('launch'): item_first[iid] = r
        for r in raw_resale_spin:
            iid = str(r.get('item_id') or '')
            if not iid or not r.get('launch'): continue
            if iid not in item_first or (r['launch'] < item_first[iid]['launch']):
                item_first[iid] = r
        resale_hist = {}
        for iid, r in item_first.items():
            crate_key = r.get('crate', '')
            if iid in resale_hist_all and crate_key in resale_hist_all[iid]:
                resale_hist[iid] = resale_hist_all[iid][crate_key]

        print("Querying resale current ownership levels...")
        raw_own2 = run_query(token, SQL_RESALE_OWN.replace('{CRATE_CTE}', crate_cte))
        resale_own = {}
        for r in raw_own2:
            c = r['crate']
            if c not in resale_own: resale_own[c] = {}
            resale_own[c][r['pay_level']] = int(r['holders'])
    else:
        resale_hist         = {}
        resale_hist_all     = {}
        resale_hist_all_cur = {}
        resale_own          = {}

    # 기타 아이템 보유 유저수 (depothighvalueitem 전체, 30일 캐시)
    from collections import defaultdict
    CACHE_FILE = os.environ.get('ITEM_OWNERS_CACHE') or os.path.join(os.path.dirname(__file__), 'item_owners_cache.json')
    CACHE_DAYS = 30
    CACHE_VER  = 9  # 버전 올리면 구 캐시 강제 무효화
    item_owners = {}
    item_meta = {}  # {item_id: {ja, en, grade}} — ITEM_DATA 외 아이템 명칭 fallback
    cache_valid = False
    if os.path.exists(CACHE_FILE):
        cache_age = (datetime.now() - datetime.fromtimestamp(os.path.getmtime(CACHE_FILE))).days
        if cache_age < CACHE_DAYS:
            with open(CACHE_FILE) as f:
                cached = json.load(f)
            if isinstance(cached, dict) and 'owners' in cached and cached.get('ver') == CACHE_VER:
                item_owners = cached['owners']
                item_meta   = cached.get('meta', {})
                print(f"Item owners loaded from cache ({cache_age}일 전, {len(item_owners)} items).")
                cache_valid = True
            else:
                print("Item owners cache version mismatch — rebuilding.")
    if not cache_valid:
        print("Querying item ownership (all items from depothighvalueitem)...")
        raw_ow = run_query(token, SQL_ITEM_OWNERS)
        for r in raw_ow:
            iid = str(r['item_id'])
            if iid not in item_owners:
                item_owners[iid] = {}
            item_owners[iid][r['pay_level']] = int(r['holders'])
            if iid not in item_meta:
                ja = r.get('japanese') or ''
                en = r.get('english')  or ''
                gr = r.get('grade')    or ''
                if ja or en:
                    item_meta[iid] = {'ja': ja, 'en': en, 'grade': gr, 'last_seen': last_seen_map.get(iid, '')}
        with open(CACHE_FILE, 'w') as f:
            json.dump({'ver': CACHE_VER, 'owners': item_owners, 'meta': item_meta}, f, ensure_ascii=False)
        print(f"Item owners cached ({len(item_owners)} items, {len(item_meta)} with names).")

    # xlsx 보조 명칭 소스: pubgm_item 미등록 아이템 보완
    ITEM_XLSX = os.environ.get('ITEM_ITEM_XLSX') or os.path.join(os.path.dirname(__file__), '5.13 Item.xlsx')
    if os.path.exists(ITEM_XLSX):
        try:
            import openpyxl
            wb = openpyxl.load_workbook(ITEM_XLSX, read_only=True, data_only=True)
            ws = wb.active
            headers = [c.value for c in next(ws.iter_rows(min_row=1, max_row=1))]
            id_col  = headers.index('物品id')
            ja_col  = headers.index('Japanese')
            en_col  = headers.index('English')
            gr_col  = headers.index('品质颜色')
            ko_col  = headers.index('Korean') if 'Korean' in headers else None
            for row in ws.iter_rows(min_row=2, values_only=True):
                iid = str(int(row[id_col])) if row[id_col] else None
                if not iid: continue
                if iid not in item_meta:
                    ja = row[ja_col] or ''
                    en = row[en_col] or ''
                    gr = str(int(row[gr_col])) if row[gr_col] else ''
                    ko = (row[ko_col] or '') if ko_col is not None else ''
                    # Excel #N/A 수식 결과 필터링
                    if ja == '#N/A': ja = ''
                    if en == '#N/A': en = ''
                    if ko == '#N/A': ko = ''
                    if ja or en:
                        item_meta[iid] = {'ja': ja, 'en': en, 'ko': ko, 'grade': gr, 'last_seen': last_seen_map.get(iid, '')}
            wb.close()
            print(f"Item meta supplemented from xlsx ({len(item_meta)} total with names).")
        except Exception as e:
            print(f"Warning: xlsx supplement failed: {e}")

    print("Querying pay level total users (ownership rate denominator)...")
    raw_lv_totals = run_query(token, SQL_LV_TOTALS)
    lv_totals = {r['pay_level']: int(r['total_users']) for r in raw_lv_totals}

    # item→crate 빠른 표시용 매핑.
    # interesting_item 기반 item_history를 최우선으로 seed하고, 휴리스틱 매핑은 reliable 매핑을 절대 덮지 않는다.
    item_crate_quick = {}
    reliable_quick_iids = set()
    for iid, sales in item_history.items():
        if not sales:
            continue
        # 신뢰 매핑(interesting_item/Tableau/spin): 최신 상자 = 대표(재출시면 최근 판매 표시).
        # fuzzy 매핑: 최신 날짜가 아니라 '지배 상자'(score=획득자수 최다)를 대표로.
        #   과거 버그: fuzzy 아이템도 최신 날짜로 뽑아 잔여 co-occurrence 상자가 대표가 됨
        #   (예: 1406413 → score 0.5 의 Meromero 가 대표, 실제 지배 상자 Frosty 아님).
        if iid in iids_with_reliable_map:
            pick = max(sales, key=lambda x: x.get('start') or '')
        else:
            pick = max(sales, key=lambda x: ((x.get('score') or 0), x.get('start') or ''))
        if pick.get('crate'):
            item_crate_quick[iid] = {'crate': pick['crate'], 'launch': pick.get('start', '')}
            reliable_quick_iids.add(iid)

    for r in raw_resale_all:
        iid = str(r['item_id'])
        if iid in reliable_quick_iids:
            continue
        if iid not in item_crate_quick or (r.get('launch') or '') > (item_crate_quick[iid].get('launch') or ''):
            item_crate_quick[iid] = {'crate': r['crate'], 'launch': r.get('launch', '')}
    for r in raw_resale_spin:
        iid = str(r.get('item_id') or '')
        if not iid: continue
        if iid in reliable_quick_iids:
            continue
        if iid not in item_crate_quick or (r.get('launch') or '') > (item_crate_quick[iid].get('launch') or ''):
            item_crate_quick[iid] = {'crate': r['crate'], 'launch': r.get('launch', '')}
    # 상자 전체 매핑 추가 (interesting_item 기반 — 신규 상자 아이템 포함)
    for r in raw_box_crate_map:
        iid = str(r.get('item_id') or '')
        if not iid: continue
        if iid in reliable_quick_iids:
            continue
        if iid not in item_crate_quick or (r.get('launch') or '') > (item_crate_quick[iid].get('launch') or ''):
            item_crate_quick[iid] = {'crate': r['crate_name'], 'launch': r.get('launch', '')}
    # 스핀 전체 매핑 추가 — 기존 상자 매핑이 없는 아이템만 (spin false positive 방지)
    for r in raw_spin_crate_map:
        iid = str(r.get('item_id') or '')
        if not iid: continue
        if iid in item_crate_quick:
            continue  # 이미 상자 기반 매핑 있음 — 스핀으로 덮어쓰지 않음
        spin_id  = str(r.get('spin_id') or '')
        spin_type= str(r.get('spin_type') or '')
        launch   = str(r.get('launch') or '')
        crate_name = spin_crate_label(spin_id, spin_type, launch)
        item_crate_quick[iid] = {'crate': crate_name, 'launch': launch}
    # itemflow/depothighvalueitem 기반 매핑 추가 — interesting_item/spin 매핑 없는 신규 상자 아이템만
    for r in list(raw_box_item_flow) + list(raw_box_depot_map):
        try:
            iid = str(int(float(r.get('item_id') or 0)))
        except (ValueError, TypeError):
            continue
        if iid in reliable_quick_iids or iid in item_crate_quick:
            continue  # 이미 reliable/기존 매핑 있음
        launch = str(r.get('launch') or '')
        if not iid: continue
        item_crate_quick[iid] = {'crate': r['crate_name'], 'launch': launch}

    # item_meta 필터: 실제 참조되는 아이템만 유지 (xlsx가 전체 아이템 DB 포함 → 크기 절감)
    referenced_ids = (set(item_owners.keys())
                      | set(item_history.keys())
                      | {str(r['item_id']) for r in raw_items}
                      | set(item_crate_quick.keys()))
    meta_before = len(item_meta)
    item_meta = {k: v for k, v in item_meta.items() if k in referenced_ids}
    print(f"item_meta filtered: {len(item_meta)} / {meta_before} items retained")

    gen_date = datetime.now().strftime('%Y-%m-%d')
    tpl = os.environ.get('ITEM_TEMPLATE') or os.path.join(os.path.dirname(__file__), 'template.html')
    dist_dir = os.environ.get('ITEM_DIST_DIR') or os.path.join(os.path.dirname(__file__), 'dist')
    os.makedirs(dist_dir, exist_ok=True)
    out = os.path.join(dist_dir, 'index.html')
    with open(tpl) as f:
        html = f.read()

    # 데이터↔코드 분리 (KP 보안 정책):
    #   - 데이터: item_data.json 으로만 산출 → Mac update.sh 가 gzip 후 /api/ingest → KP Postgres. HTML/레포에 굽지 않음.
    #   - 코드: index.html = template 그대로(데이터 0). runDashboard() 가 런타임에 /api/kpi (SSO+인가) fetch.
    payload = {
        'ITEM_DATA': item_data, 'GOLD_DATA': gold_data, 'PRODUCT_DATA': product_data,
        'OWNERSHIP_DATA': own_data, 'RESALE_ITEMS': resale_items, 'ITEM_HISTORY': item_history,
        'RESALE_HIST': resale_hist, 'RESALE_HIST_ALL': resale_hist_all,
        'RESALE_HIST_ALL_CUR': resale_hist_all_cur, 'RESALE_OWN': resale_own,
        'CRATE_LV_HIST': crate_lv_hist, 'CRATE_LV_HIST_CUR': crate_lv_hist_cur,
        'CRATE_LV_BASIS': crate_lv_basis, 'ITEM_OWNERS': item_owners, 'ITEM_META': item_meta,
        'ITEM_CRATE_QUICK': item_crate_quick, 'LV_TOTALS': lv_totals, 'gen_date': gen_date,
    }
    data_out = os.path.join(dist_dir, 'item_data.json')
    with open(data_out, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, separators=(',', ':'))

    # 코드전용 index.html: template 그대로 (데이터 주입 없음)
    # 누출 가드: 데이터가 코드에 섞이면 중단
    assert '%%' not in html, "template still has %%..%% placeholder — would bake data!"
    assert 'runDashboard' in html, "template lost runDashboard fetch wrapper — not code-only fetch mode!"
    assert '"item_id"' not in html and 'ITEM_DATA = [' not in html, "index.html bakes item data — separation broken!"
    with open(out, 'w') as f:
        f.write(html)
    print(f"Generated code-only index.html + item_data.json (items:{len(item_data)}, gold:{len(gold_data)}, products:{len(product_data)}, own_items:{len(own_data)}, resale:{len(resale_items)})")

    # itemflow 캐시 저장 (ITEMFLOW_CACHE 환경변수 지정 시)
    itemflow_cache_path = os.environ.get('ITEMFLOW_CACHE')
    if itemflow_cache_path:
        os.makedirs(os.path.dirname(itemflow_cache_path) or '.', exist_ok=True)
        with gzip.open(itemflow_cache_path, 'wt', encoding='utf-8', compresslevel=9) as f:
            json.dump({
                'RESALE_HIST_ALL': resale_hist_all,
                'RESALE_HIST_ALL_CUR': resale_hist_all_cur,
            }, f, ensure_ascii=False)
        print(f"Saved itemflow cache: {itemflow_cache_path} ({os.path.getsize(itemflow_cache_path):,} bytes)")

if __name__ == '__main__':
    main()

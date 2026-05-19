#!/usr/bin/env python3
import json, os, sys, urllib.request, urllib.error, http.client, time, ssl, calendar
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

# ── SQL 1-A: 상자 인기 아이템 (interesting_item 기반, G5+ 코스메틱만 상자당 상위 10개) ─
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
  -- popular1/2/3 다수결로 상자명 → ChestID 매핑 (매칭 아이템 수 많은 ChestID 우선, 동점 시 출시일 가장 가까운 것)
  SELECT crate, ChestID
  FROM (
    SELECT cm_items.crate, ii.ChestID,
      COUNT(DISTINCT ii.item_id) AS match_count,
      MIN(ABS(DATEDIFF(ii.std_dt, cm_items.launch_chest_date))) AS min_diff
    FROM (
      SELECT crate, launch_chest_date, popular1_item AS item_id FROM crate_meta WHERE popular1_item IS NOT NULL
      UNION ALL
      SELECT crate, launch_chest_date, popular2_item FROM crate_meta WHERE popular2_item IS NOT NULL
      UNION ALL
      SELECT crate, launch_chest_date, popular3_item FROM crate_meta WHERE popular3_item IS NOT NULL
    ) cm_items
    JOIN pubgm_mart.interesting_item ii ON ii.country = 'JP' AND ii.item_id = cm_items.item_id
    GROUP BY cm_items.crate, ii.ChestID
  )
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY match_count DESC, min_diff ASC) = 1
),
item_agg AS (
  -- 상자별 전체 아이템 누적 획득 수 (점수 산출 기준)
  SELECT ChestID, item_id, SUM(cnt) AS item_cnt
  FROM pubgm_mart.interesting_item
  WHERE country = 'JP'
  GROUP BY ChestID, item_id
),
chest_totals AS (
  SELECT ChestID, SUM(item_cnt) AS total_cnt
  FROM item_agg
  GROUP BY ChestID
),
cosmetic_items AS (
  -- G5 이상 스킨만 남기고 재화·소재·스프레이 제외
  SELECT ia.ChestID, ia.item_id, ia.item_cnt,
    p.japanese, p.korean, p.english, CAST(p.grade AS STRING) AS grade
  FROM item_agg ia
  JOIN pubgm_mart.pubgm_item p ON ia.item_id = p.itemid
  WHERE TRY_CAST(p.grade AS INT) >= 5
    AND p.japanese NOT LIKE '%トークン%'
    AND p.japanese NOT LIKE '%コイン%'
    AND p.japanese NOT LIKE '%かけら%'
    AND p.japanese NOT LIKE '%塗装液%'
    AND p.japanese NOT LIKE '%ビーズ%'
    AND p.japanese NOT LIKE '%銃器部品%'
    AND p.japanese NOT LIKE '%銃器クレート%'
    AND p.japanese NOT LIKE '%スプレー%'
    AND p.japanese NOT LIKE '%ドン勝メダル%'
    AND p.japanese NOT LIKE '%パラシュートスモーク%'
    AND p.english NOT LIKE '%batch%'
    AND p.english NOT LIKE '%Spray%'
),
ranked AS (
  SELECT cm.crate, cm.launch_chest_date, cm.duration, cm.total_amount, cm.total_user,
    cm.std_dt, cm.lv1_amount, cm.lv2_amount, cm.lv3_amount, cm.lv4_amount,
    cm.lv5_amount, cm.lv6_amount, cm.lv7_amount,
    ci.item_id, ci.japanese, ci.korean, ci.english, ci.grade,
    ROUND(ci.item_cnt * cm.total_amount / NULLIF(ct.total_cnt, 0) / 10000.0, 2) AS popular_score,
    ROW_NUMBER() OVER (PARTITION BY cm.crate ORDER BY ci.item_cnt DESC) AS item_rank
  FROM crate_meta cm
  JOIN chest_map chm ON chm.crate = cm.crate
  JOIN cosmetic_items ci ON ci.ChestID = chm.ChestID
  JOIN chest_totals ct ON ct.ChestID = chm.ChestID
)
SELECT r.item_id, r.crate AS crate_name, r.launch_chest_date, r.duration,
  r.japanese, r.korean, r.english, r.grade,
  r.popular_score,
  r.popular_score / NULLIF(r.duration, 0) AS score_daily,
  r.total_amount AS total_sales_uc, r.total_user,
  CAST(r.std_dt AS STRING) AS last_dt,
  COALESCE(r.lv1_amount,0) AS lv1_uc, COALESCE(r.lv2_amount,0) AS lv2_uc,
  COALESCE(r.lv3_amount,0) AS lv3_uc, COALESCE(r.lv4_amount,0) AS lv4_uc,
  COALESCE(r.lv5_amount,0) AS lv5_uc, COALESCE(r.lv6_amount,0) AS lv6_uc,
  COALESCE(r.lv7_amount,0) AS lv7_uc
FROM ranked r
WHERE r.popular_score IS NOT NULL
ORDER BY r.popular_score DESC
"""

# ── SQL 1-A2: 상자별 과금 레벨 구매 유저수 (판매 전달 기준, user_use_uc_info) ────────
SQL_CRATE_LV_HIST = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date,
    LAST_DAY(ADD_MONTHS(launch_chest_date, -1)) AS prev_month_end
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
prev_level AS (
  SELECT p.vopenid, p.pay_amt_duringLast30days_tag AS pay_level, cm.crate
  FROM pubgm_mart.purchasing_power_user p
  JOIN crate_meta cm ON p.std_dt = cm.prev_month_end AND p.country = 'JP'
)
SELECT pu.product AS crate,
  CASE WHEN pl.pay_level IS NULL OR pl.pay_level = 'Lv_0' THEN 'Non-Paid' ELSE pl.pay_level END AS pay_level,
  COUNT(DISTINCT pu.vopenid) AS acquirers,
  SUM(pu.uc) AS total_uc
FROM purchases pu
LEFT JOIN prev_level pl ON pu.vopenid = pl.vopenid AND pu.product = pl.crate
GROUP BY pu.product, pl.pay_level
ORDER BY pu.product, pl.pay_level
"""

# ── SQL 1-A2b: 상자별 과금 레벨 구매 유저수 (판매 당월 기준, user_use_uc_info) ─────────
SQL_CRATE_LV_HIST_CUR = """
WITH crate_meta AS (
  SELECT crate, launch_chest_date,
    DATE_ADD(launch_chest_date, CAST(duration AS INT)) AS end_date,
    LAST_DAY(launch_chest_date) AS cur_month_end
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
cur_level AS (
  SELECT p.vopenid, p.pay_amt_duringLast30days_tag AS pay_level, cm.crate
  FROM pubgm_mart.purchasing_power_user p
  JOIN crate_meta cm ON p.std_dt = cm.cur_month_end AND p.country = 'JP'
)
SELECT pu.product AS crate,
  CASE WHEN pl.pay_level IS NULL OR pl.pay_level = 'Lv_0' THEN 'Non-Paid' ELSE pl.pay_level END AS pay_level,
  COUNT(DISTINCT pu.vopenid) AS acquirers
FROM purchases pu
LEFT JOIN cur_level pl ON pu.vopenid = pl.vopenid AND pu.product = pl.crate
GROUP BY pu.product, pl.pay_level
ORDER BY pu.product, pl.pay_level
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

# ── SQL 1-B: 스핀 인기 아이템 (interesting_spin_item + spin_kpi_stat) ────────
SQL_SPIN_ITEMS = """
WITH spin_latest AS (
  SELECT spin_contents, spin_type, launch_spin_date, total_amount, total_user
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
combined AS (
  SELECT sa.item_id,
    sl.spin_contents AS spin_id,
    sl.spin_type,
    CONCAT('Spin-', CAST(sl.spin_type AS STRING), ' (', sl.launch_spin_date, ')') as crate_name,
    sl.launch_spin_date, 0 as duration,
    sl.total_amount, sl.total_user,
    sa.item_cnt,
    ROUND(sa.item_cnt * sl.total_amount / NULLIF(st.total_spin_cnt, 0) / 10000.0, 2) as popular_score
  FROM spin_agg sa
  JOIN spin_total st ON sa.spin_id = st.spin_id
  JOIN spin_latest sl ON sa.spin_id = sl.spin_contents
)
SELECT c.item_id, c.spin_id, c.spin_type, c.crate_name, c.launch_spin_date as launch_chest_date, c.duration,
  COALESCE(p.japanese,'') as japanese, COALESCE(p.korean,'') as korean,
  COALESCE(p.english,'') as english, COALESCE(CAST(p.grade AS STRING),'') as grade,
  c.popular_score, c.total_amount as total_sales_uc, c.total_user
FROM combined c
LEFT JOIN pubgm_mart.pubgm_item p ON c.item_id = p.itemid
WHERE c.popular_score IS NOT NULL AND c.popular_score > 0
  AND p.grade >= '5'
ORDER BY c.popular_score DESC
"""

# ── SQL 1-C: 아이템별 최근 획득일 (itemflow 전수 기준) ────────────────────────
# crate_kpi_info는 top3만 추적 → 비인기 아이템 최근 판매 누락 보완
SQL_LAST_SEEN = """
SELECT igoodsid, MAX(event_date) as last_seen
FROM log_pubgm_ingame_live.itemflow
JOIN pubgm_mart.pubgm_item ON igoodsid = itemid
WHERE addorreduce = 1
  AND event_date >= '2020-01-01'
  AND TRY_CAST(grade AS INT) >= 5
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

# ── SQL 3-B: Spin UC revenue by pay level (spin_kpi_stat, lifetime totals, JP) ─
SQL_SPIN_BOXES = """
SELECT spin_contents, spin_type,
  CAST(launch_spin_date AS STRING) AS launch,
  LEFT(CAST(launch_spin_date AS STRING), 7) AS std_ym,
  lv1_user, lv1_amount, lv2_user, lv2_amount, lv3_user, lv3_amount,
  lv4_user, lv4_amount, lv5_user, lv5_amount, lv6_user, lv6_amount,
  lv7_user, lv7_amount
FROM pubgm_mart.spin_kpi_stat
WHERE country = 'JP'
  AND launch_spin_date >= ADD_MONTHS(CURRENT_DATE(), -25)
QUALIFY ROW_NUMBER() OVER (PARTITION BY spin_contents ORDER BY std_dt DESC) = 1
ORDER BY launch_spin_date
"""

# ── SQL 3: Box/spin UC revenue by pay level (monthly, top 50 products) ──────
SQL_BOXES = """
WITH monthly_raw AS (
  SELECT
    LEFT(CAST(std_dt AS STRING), 7) AS std_ym,
    pay_amt_total_tag AS pay_level,
    product,
    SUM(UC_usage) AS uc,
    SUM(buy_count) AS buys,
    SUM(user_count) AS users
  FROM pubgm_bi.bu_uc_usage_info_monthly
  WHERE country = 'JP'
    AND pay_amt_total_tag IN ('Lv_1','Lv_2','Lv_3','Lv_4','Lv_5','Lv_6','Lv_7')
    AND std_dt >= ADD_MONTHS(CURRENT_DATE(), -25)
    AND product NOT LIKE 'UC_Change_reason%'
  GROUP BY std_ym, pay_amt_total_tag, product
),
top_products AS (
  SELECT product
  FROM monthly_raw
  GROUP BY product
  ORDER BY SUM(uc) DESC
  LIMIT 50
)
SELECT mr.std_ym, mr.pay_level, mr.product, mr.uc, mr.buys, mr.users
FROM monthly_raw mr
INNER JOIN top_products tp ON mr.product = tp.product
ORDER BY mr.product, mr.std_ym, mr.pay_level
"""

# ── SQL 4-X: 스핀 아이템→스핀 매핑 전체 (날짜·점수 필터 없음, Tab4 판매기록용) ──
SQL_BOX_CRATE_MAP = """
WITH
kr_crates AS (
  SELECT DISTINCT crate FROM pubgm_mart.crate_kpi_info WHERE country = 'KR'
),
crate_jp AS (
  SELECT DISTINCT c.crate, CAST(c.launch_chest_date AS STRING) AS launch,
    c.duration, CAST(c.total_amount AS BIGINT) AS total_amount
  FROM pubgm_mart.crate_kpi_info c
  LEFT JOIN kr_crates kr ON c.crate = kr.crate
  WHERE c.country = 'JP' AND kr.crate IS NULL
),
popular_map AS (
  SELECT crate, popular1_item AS item_id FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND popular1_item IS NOT NULL
  UNION ALL
  SELECT crate, popular2_item FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND popular2_item IS NOT NULL
  UNION ALL
  SELECT crate, popular3_item FROM pubgm_mart.crate_kpi_info WHERE country='JP' AND popular3_item IS NOT NULL
),
chest_best AS (
  SELECT crate, ChestID FROM (
    SELECT pm.crate, ii.ChestID, COUNT(*) AS match_count
    FROM popular_map pm
    JOIN pubgm_mart.interesting_item ii ON ii.country='JP' AND ii.item_id = pm.item_id
    GROUP BY pm.crate, ii.ChestID
  )
  QUALIFY ROW_NUMBER() OVER (PARTITION BY ChestID ORDER BY match_count DESC) = 1
),
chest_crate_map AS (
  SELECT cj.crate, cj.launch, cj.duration, cj.total_amount, cb.ChestID
  FROM chest_best cb
  JOIN crate_jp cj ON cj.crate = cb.crate
)
SELECT CAST(ii.item_id AS STRING) AS item_id,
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
  JOIN pubgm_mart.pubgm_item p ON f.igoodsid = p.itemid
  WHERE f.addorreduce = 1
    AND f.event_date >= DATE_SUB(CURRENT_DATE(), 730)
    AND TRY_CAST(p.grade AS INT) >= 5
    AND COALESCE(p.japanese,'') NOT LIKE '%トークン%'
    AND COALESCE(p.japanese,'') NOT LIKE '%コイン%'
    AND COALESCE(p.japanese,'') NOT LIKE '%かけら%'
    AND COALESCE(p.japanese,'') NOT LIKE '%塗装液%'
    AND COALESCE(p.japanese,'') NOT LIKE '%ビーズ%'
    AND COALESCE(p.japanese,'') NOT LIKE '%銃器部品%'
    AND COALESCE(p.japanese,'') NOT LIKE '%銃器クレート%'
    AND COALESCE(p.japanese,'') NOT LIKE '%スプレー%'
    AND COALESCE(p.japanese,'') NOT LIKE '%ジェム%'
    AND COALESCE(p.japanese,'') NOT LIKE '%ドン勝メダル%'
    AND COALESCE(p.japanese,'') NOT LIKE '%パラシュートスモーク%'
    AND COALESCE(p.english,'') NOT LIKE '%batch%'
    AND COALESCE(p.english,'') NOT LIKE '%Spray%'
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
  WHERE (p.itemid IS NULL OR TRY_CAST(p.grade AS INT) >= 5)
    AND COALESCE(p.japanese,'') NOT LIKE '%トークン%'
    AND COALESCE(p.japanese,'') NOT LIKE '%コイン%'
    AND COALESCE(p.japanese,'') NOT LIKE '%かけら%'
    AND COALESCE(p.japanese,'') NOT LIKE '%塗装液%'
    AND COALESCE(p.japanese,'') NOT LIKE '%ビーズ%'
    AND COALESCE(p.japanese,'') NOT LIKE '%銃器部品%'
    AND COALESCE(p.japanese,'') NOT LIKE '%銃器クレート%'
    AND COALESCE(p.japanese,'') NOT LIKE '%スプレー%'
    AND COALESCE(p.japanese,'') NOT LIKE '%ジェム%'
    AND COALESCE(p.japanese,'') NOT LIKE '%ドン勝メダル%'
    AND COALESCE(p.japanese,'') NOT LIKE '%パラシュートスモーク%'
    AND COALESCE(p.english,'') NOT LIKE '%batch%'
    AND COALESCE(p.english,'') NOT LIKE '%Spray%'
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
  COALESCE(p.japanese,'') as japanese, COALESCE(p.korean,'') as korean,
  COALESCE(p.english,'') as english, COALESCE(CAST(p.grade AS STRING),'') as grade,
  CAST(b.launch_spin_date AS STRING) as launch,
  CAST(DATE_ADD(b.launch_spin_date, 30) AS STRING) as end_date,
  CAST(LAST_DAY(ADD_MONTHS(b.launch_spin_date, -1)) AS STRING) as prev_month_end,
  CAST(b.std_dt AS STRING) as last_dt,
  ROUND(b.popular_score, 2) as score,
  CAST(b.total_amount AS BIGINT) as total_amount
FROM best_per_item b
LEFT JOIN pubgm_mart.pubgm_item p ON b.item_id = p.itemid
WHERE TRY_CAST(p.grade AS INT) >= 5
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
  SELECT crate, ChestID
  FROM (
    SELECT cm.crate, ii.ChestID,
      COUNT(DISTINCT ii.item_id) AS match_count,
      MIN(ABS(DATEDIFF(ii.std_dt, cm.launch_chest_date))) AS min_diff
    FROM (
      SELECT crate, launch_chest_date, popular1_item AS item_id FROM crate_meta WHERE popular1_item IS NOT NULL
      UNION ALL SELECT crate, launch_chest_date, popular2_item FROM crate_meta WHERE popular2_item IS NOT NULL
      UNION ALL SELECT crate, launch_chest_date, popular3_item FROM crate_meta WHERE popular3_item IS NOT NULL
    ) cm
    JOIN pubgm_mart.interesting_item ii ON ii.country = 'JP' AND ii.item_id = cm.item_id
    GROUP BY cm.crate, ii.ChestID
  )
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY match_count DESC, min_diff ASC) = 1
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
scored AS (
  SELECT ic.item_id, cm.crate, cm.launch_chest_date, cm.duration, cm.end_date, cm.prev_month_end,
    cm.total_amount, cm.std_dt,
    cm.lv1_amount, cm.lv2_amount, cm.lv3_amount, cm.lv4_amount, cm.lv5_amount, cm.lv6_amount, cm.lv7_amount,
    ROUND(ic.item_cnt * cm.total_amount / NULLIF(ct.total_cnt, 0) / 10000.0, 2) AS score
  FROM item_in_chest ic
  JOIN chest_id_map cim ON ic.ChestID = cim.ChestID
  JOIN crate_meta cm ON cim.crate = cm.crate
  JOIN chest_totals ct ON ic.ChestID = ct.ChestID
),
best AS (
  SELECT s.*, p.japanese, p.korean, p.english, p.grade,
    ROW_NUMBER() OVER (PARTITION BY s.item_id ORDER BY s.score DESC) AS rn
  FROM scored s LEFT JOIN pubgm_mart.pubgm_item p ON s.item_id = p.itemid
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
WHERE grade IN ('5','6','7','8')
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
  SELECT crate, ChestID, launch_chest_date, duration, end_date, total_amount
  FROM (
    SELECT cm.crate, ii.ChestID, cm.launch_chest_date, cm.duration, cm.end_date, cm.total_amount,
      COUNT(DISTINCT ii.item_id) AS match_count,
      MIN(ABS(DATEDIFF(ii.std_dt, cm.launch_chest_date))) AS min_diff
    FROM (
      SELECT crate, launch_chest_date, duration, end_date, total_amount, popular1_item AS item_id
      FROM crate_meta WHERE popular1_item IS NOT NULL
      UNION ALL
      SELECT crate, launch_chest_date, duration, end_date, total_amount, popular2_item
      FROM crate_meta WHERE popular2_item IS NOT NULL
      UNION ALL
      SELECT crate, launch_chest_date, duration, end_date, total_amount, popular3_item
      FROM crate_meta WHERE popular3_item IS NOT NULL
    ) cm
    JOIN pubgm_mart.interesting_item ii ON ii.country = 'JP' AND ii.item_id = cm.item_id
    GROUP BY cm.crate, ii.ChestID, cm.launch_chest_date, cm.duration, cm.end_date, cm.total_amount
  )
  QUALIFY ROW_NUMBER() OVER (PARTITION BY crate ORDER BY match_count DESC, min_diff ASC) = 1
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
)
SELECT CAST(ic.item_id AS STRING) AS item_id,
  cm.crate,
  CAST(cm.launch_chest_date AS STRING) AS launch,
  CAST(cm.duration AS INT) AS duration,
  CAST(cm.end_date AS STRING) AS end_date,
  ROUND(ic.item_cnt * cm.total_amount / NULLIF(ct.total_cnt, 0) / 10000.0, 2) AS score
FROM item_in_chest ic
JOIN chest_map cm ON ic.ChestID = cm.ChestID
JOIN chest_totals ct ON ic.ChestID = ct.ChestID
JOIN pubgm_mart.pubgm_item p ON ic.item_id = p.itemid
WHERE TRY_CAST(p.grade AS INT) >= 5
  AND p.japanese NOT LIKE '%トークン%'
  AND p.japanese NOT LIKE '%コイン%'
  AND p.japanese NOT LIKE '%かけら%'
  AND p.japanese NOT LIKE '%塗装液%'
  AND p.japanese NOT LIKE '%ビーズ%'
  AND p.japanese NOT LIKE '%銃器部品%'
  AND p.japanese NOT LIKE '%銃器クレート%'
  AND p.japanese NOT LIKE '%スプレー%'
  AND p.japanese NOT LIKE '%ドン勝メダル%'
  AND p.japanese NOT LIKE '%パラシュートスモーク%'
  AND p.english NOT LIKE '%batch%'
  AND p.english NOT LIKE '%Spray%'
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
  WHERE f.addorreduce = 1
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
  WHERE f.addorreduce = 1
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
# user_use_uc_info에 스핀 구매 기록 없음 → itemflow(addorreduce=1)로 아이템 획득 유저 추출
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
  WHERE f.addorreduce = 1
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
  WHERE f.addorreduce = 1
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

def main():
    token = get_token()
    if not token:
        print("DATABRICKS_TOKEN not found", file=sys.stderr); sys.exit(1)

    SPIN_XLSX = os.path.join(os.path.dirname(__file__), 'Spin.xlsx')
    spin_name_map = {}
    if os.path.exists(SPIN_XLSX):
        import openpyxl as _opx
        _wb = _opx.load_workbook(SPIN_XLSX, read_only=True, data_only=True)
        _ws = _wb.active
        for _row in _ws.iter_rows(min_row=2, values_only=True):
            if len(_row) >= 3 and _row[1] and _row[2]:
                spin_name_map[str(int(float(_row[1])))] = str(_row[2])
        _wb.close()
    def spin_crate_label(spin_id, spin_type, launch):
        name = spin_name_map.get(str(spin_id))
        if name: return f'{name} ({launch})'
        return f'Spin #{spin_id} ({launch})' if spin_id else f'Spin-{spin_type} ({launch})'

    print("Querying crate popular items...")
    raw_crate = run_query(token, SQL_CRATE_ITEMS)
    print("Querying crate pay level buyer history (prev-month basis)...")
    raw_crate_lv = run_query(token, SQL_CRATE_LV_HIST)
    crate_lv_hist = {}
    crate_lv_basis = {}  # 'prev_month' | 'lifetime' | 'lifetime_spin'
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
            crate_lv_basis[c] = 'lifetime'
            for i in range(1, 8):
                lv = f'Lv_{i}'
                crate_lv_hist[c][lv] = {
                    'users': int(r[f'lv{i}_user'] or 0),
                    'uc':    int(r[f'lv{i}_amount'] or 0)
                }
    print("Querying spin pay level user history (spin_kpi_stat, lifetime basis)...")
    raw_spin_lv = run_query(token, SQL_SPIN_LV_HIST)
    for r in raw_spin_lv:
        _sid = str(r.get('spin_contents') or '')
        _stype = str(r.get('spin_type') or '')
        _slaunch = str(r.get('launch') or '')[:10]
        c = spin_crate_label(_sid, _stype, _slaunch)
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
    raw_box_crate_map = run_query(token, SQL_BOX_CRATE_MAP)
    print("Querying box item→crate map (itemflow-based, for missing items)...")
    raw_box_item_flow = run_query(token, SQL_BOX_ITEM_FLOW)
    print("Querying box item→crate map (depothighvalueitem-based, for SET items)...")
    raw_box_depot_map = run_query(token, SQL_BOX_DEPOT_MAP)
    print("Querying spin item→crate map (all spins, no date filter)...")
    raw_spin_crate_map = run_query(token, SQL_SPIN_CRATE_MAP)
    print("Querying item last-seen dates (all items via itemflow)...")
    raw_last_seen = run_query(token, SQL_LAST_SEEN)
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

    print("Querying box revenue...")
    raw_boxes = run_query(token, SQL_BOXES)
    box_data = [{'ym':r['std_ym'],'lv':r['pay_level'],'product':r['product'],
                 'uc':int(r['uc'] or 0),'buys':int(r['buys'] or 0),'users':int(r['users'] or 0)}
                for r in raw_boxes]

    print("Querying spin revenue by pay level...")
    raw_spin_boxes = run_query(token, SQL_SPIN_BOXES)
    spin_data = []
    for r in raw_spin_boxes:
        _sid    = str(r.get('spin_contents') or '')
        _stype  = str(r.get('spin_type') or '')
        _launch = str(r.get('launch') or '')[:10]
        _ym     = str(r.get('std_ym') or '')[:7]
        name    = spin_crate_label(_sid, _stype, _launch)
        for n, lv_key in enumerate(['Lv_1','Lv_2','Lv_3','Lv_4','Lv_5','Lv_6','Lv_7'], 1):
            uc    = int(r.get(f'lv{n}_amount') or 0)
            users = int(r.get(f'lv{n}_user')   or 0)
            spin_data.append({'ym': _ym, 'lv': lv_key, 'product': name,
                               'uc': uc, 'buys': 0, 'users': users})

    print("Querying item ownership (gold skins)...")
    raw_own = run_query(token, SQL_OWNERSHIP)
    own_data = {}
    for r in raw_own:
        iid = str(r['itemid'])
        lv  = r['pay_level']
        if iid not in own_data:
            own_data[iid] = {}
        own_data[iid][lv] = [
            int(r['holders_all'] or 0),
            int(r['holders_1m']  or 0),
            int(r['holders_3m']  or 0),
            int(r['holders_6m']  or 0),
        ]

    print("Querying resale candidate items...")
    cutoff_dt = (datetime.now().date() - timedelta(days=180)).isoformat()  # 180일 전
    raw_resale_all = run_query(token, SQL_RESALE_ITEMS)
    best_rows = {}  # {item_id_str: row}  rn=1인 행 (최고 점수 상자)
    for r in raw_resale_all:
        iid = str(r['item_id'])
        if int(r.get('rn') or 0) == 1:
            best_rows[iid] = r

    print("Querying full item sale history (interesting_item-based)...")
    raw_item_hist = run_query(token, SQL_ITEM_HISTORY)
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

    # itemflow/depothighvalueitem 기반 매핑 보완 — interesting_item 컷오프 이후 신규 상자 아이템 추가
    # interesting_item 또는 spin 기반 매핑이 이미 있는 아이템은 스킵 (depot false-positive 방지)
    iids_with_reliable_map = set(item_history.keys())
    # 스핀 아이템도 reliable map으로 간주 (item_history에는 없지만 spin crate map에 있음)
    for r in raw_spin_crate_map:
        try:
            iids_with_reliable_map.add(str(int(float(r.get('item_id') or 0))))
        except (ValueError, TypeError):
            pass
    for r in list(raw_box_item_flow) + list(raw_box_depot_map):
        try:
            iid = str(int(float(r.get('item_id') or 0)))
        except (ValueError, TypeError):
            continue
        if iid in iids_with_reliable_map:
            continue  # 이미 interesting_item/spin 매핑 있음
        crate = str(r.get('crate_name') or '')
        launch = str(r.get('launch') or '')
        dur   = r.get('duration') or 0
        if not iid or not crate or not launch or not dur: continue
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
                'score':    float(r.get('acq_count') or 0) / 10.0,
                'end_date': end_date,
            })
            item_history[iid].sort(key=lambda x: x['start'])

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

    print("Querying resale spin candidates...")
    raw_resale_spin = run_query(token, SQL_RESALE_SPIN)
    for r in raw_resale_spin:
        spin_id  = str(r.get('spin_contents') or '')
        spin_type = str(r.get('spin_type') or '?')
        launch   = str(r.get('launch') or '')[:10]
        r['crate'] = spin_crate_label(spin_id, spin_type, launch)
    resale_items += [{
        'item_id': r['item_id'],
        'crate': r['crate'],
        'ja': r['japanese'], 'ko': r['korean'], 'en': r['english'],
        'grade': r['grade'], 'score': float(r['score'] or 0),
        'sales_uc': int(r['total_amount'] or 0),
        'launch': r['launch'],
        'end_date': r.get('end_date', ''),
        'last_dt': max(r['last_dt'] or '', last_seen_map.get(str(r['item_id']), '')),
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

        resale_iids_box = {str(ri['item_id']) for ri in resale_items if ri.get('type') == 'box'}
        all_sales_rows = []
        seen_pairs: set = set()
        # 재판매 후보 아이템 판매이력 (resale_items box 기준)
        for iid in resale_iids_box:
            for sale in item_history.get(iid, []):
                launch   = sale.get('start') or ''
                end_date = sale.get('end_date') or ''
                crate    = sale.get('crate') or ''
                if not launch or not end_date: continue
                key = (int(iid), crate)
                if key in seen_pairs: continue
                seen_pairs.add(key)
                all_sales_rows.append((int(iid), crate, launch, end_date,
                                       _prev_last_day(launch), _last_day(launch)))
        for r in raw_resale_spin:
            iid_s   = str(r.get('item_id') or '')
            launch   = r.get('launch') or ''
            end_date = r.get('end_date') or ''
            crate    = r.get('crate') or ''
            if not iid_s or not launch or not end_date: continue
            key = (int(iid_s), crate)
            if key not in seen_pairs:
                seen_pairs.add(key)
                all_sales_rows.append((int(iid_s), crate, launch, end_date,
                                       _prev_last_day(launch), _last_day(launch)))
        # box_crate_map 보완 — interesting_item 매핑 안 된 아이템(신규 등) 추가
        for r in raw_box_crate_map:
            iid_s  = str(r.get('item_id') or '')
            crate  = str(r.get('crate_name') or '')
            launch = str(r.get('launch') or '')
            dur    = r.get('duration') or 0
            if not iid_s or not crate or not launch or not dur: continue
            if iid_s in resale_iids_box: continue  # item_history에서 이미 처리됨
            try:
                launch_dt = datetime.strptime(launch, '%Y-%m-%d').date()
                end_date  = (launch_dt + timedelta(days=int(dur))).isoformat()
            except Exception:
                continue
            key = (int(iid_s), crate)
            if key not in seen_pairs:
                seen_pairs.add(key)
                all_sales_rows.append((int(iid_s), crate, launch, end_date,
                                       _prev_last_day(launch), _last_day(launch)))
        resale_hist_all = {}
        resale_hist_all_cur = {}
        # box 아이템: user_use_uc_info 기반 (product = crate), 스핀은 product 없어서 빈 결과
        if all_sales_rows:
            vals_all = ',\n'.join([
                f"  ({iid},'{crate.replace(chr(39), chr(39)*2)}','{launch}','{end_date}','{prev_m}','{cur_m}')"
                for iid, crate, launch, end_date, prev_m, cur_m in all_sales_rows
            ])
            all_item_cte = (
                "SELECT item_id, crate, launch, end_date, prev_month_end, cur_month_end FROM (VALUES\n"
                + vals_all
                + "\n) t(item_id, crate, launch, end_date, prev_month_end, cur_month_end)"
            )

            print("Querying all-sale acquisitions (itemflow, all sales per resale item)...")
            raw_hist_all = run_query(token, SQL_RESALE_HIST_ALL.replace('{ALL_ITEM_CTE}', all_item_cte))
            for r in raw_hist_all:
                iid = r['item_id']; c = r['crate']
                if iid not in resale_hist_all: resale_hist_all[iid] = {}
                if c not in resale_hist_all[iid]: resale_hist_all[iid][c] = {}
                resale_hist_all[iid][c][r['pay_level']] = int(r['acquirers'] or 0)

            print("Querying all-sale acquisitions cur-month (itemflow, box cur-month basis)...")
            raw_hist_all_cur = run_query(token, SQL_RESALE_HIST_ALL_CUR.replace('{ALL_ITEM_CTE}', all_item_cte))
            for r in raw_hist_all_cur:
                iid = r['item_id']; c = r['crate']; lv = r['pay_level']
                if iid not in resale_hist_all_cur: resale_hist_all_cur[iid] = {}
                if c not in resale_hist_all_cur[iid]: resale_hist_all_cur[iid][c] = {}
                resale_hist_all_cur[iid][c][lv] = int(r['acquirers'] or 0)

        # spin 아이템: itemflow 기반 (igoodsid = item_id, 직전월/당월 과금 기준)
        spin_resale_items = [ri for ri in resale_items if ri.get('type') == 'spin']
        spin_resale_iids = {str(ri['item_id']) for ri in spin_resale_items}
        last_day_of_month  = _last_day
        prev_month_last_day = _prev_last_day
        spin_cte_rows = [
            (ri['item_id'], ri['crate'], ri['launch'][:10], ri.get('end_date','')[:10],
             prev_month_last_day(ri['launch']), last_day_of_month(ri['launch']))
            for ri in spin_resale_items if ri.get('launch') and ri.get('end_date')
        ]
        # raw_spin_crate_map 신규 아이템 — resale_items에 없는 1년 이내 스핀 포함
        spin_seen_iids = {str(row[0]) for row in spin_cte_rows}
        for r in raw_spin_crate_map:
            iid_s    = str(r.get('item_id') or '')
            launch   = str(r.get('launch') or '')
            dur      = r.get('duration') or 0
            spin_id  = str(r.get('spin_id') or '')
            spin_type= str(r.get('spin_type') or '')
            if not iid_s or not launch or not dur: continue
            if iid_s in spin_seen_iids or iid_s in spin_resale_iids: continue
            crate_name = spin_crate_label(spin_id, spin_type, launch)
            try:
                launch_dt = datetime.strptime(launch, '%Y-%m-%d').date()
                end_date  = (launch_dt + timedelta(days=int(dur))).isoformat()
                spin_cte_rows.append((int(iid_s), crate_name, launch, end_date,
                                      prev_month_last_day(launch), last_day_of_month(launch)))
                spin_seen_iids.add(iid_s)
            except Exception:
                continue
        if spin_cte_rows:
            spin_cte_vals = ',\n'.join([
                f"  ({iid},'{crate.replace(chr(39),chr(39)*2)}',"
                f"'{launch}','{end_date}',"
                f"'{prev_m}','{cur_m}')"
                for iid, crate, launch, end_date, prev_m, cur_m in spin_cte_rows
            ])
            if spin_cte_vals:
                spin_item_cte = (
                    "SELECT item_id, crate, launch, end_date, prev_month_end, cur_month_end FROM (VALUES\n"
                    + spin_cte_vals
                    + "\n) t(item_id, crate, launch, end_date, prev_month_end, cur_month_end)"
                )
                print("Querying spin acquisitions (itemflow, prev-month basis)...")
                raw_spin_hist = run_query(token, SQL_RESALE_HIST_SPIN.replace('{SPIN_ITEM_CTE}', spin_item_cte))
                for r in raw_spin_hist:
                    iid = r['item_id']; c = r['crate']
                    if iid not in resale_hist_all: resale_hist_all[iid] = {}
                    if c not in resale_hist_all[iid]: resale_hist_all[iid][c] = {}
                    resale_hist_all[iid][c][r['pay_level']] = int(r['acquirers'] or 0)
                print("Querying spin acquisitions (itemflow, cur-month basis)...")
                raw_spin_cur = run_query(token, SQL_RESALE_HIST_SPIN_CUR.replace('{SPIN_ITEM_CTE}', spin_item_cte))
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
    CACHE_FILE = os.path.join(os.path.dirname(__file__), 'item_owners_cache.json')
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
    ITEM_XLSX = os.path.join(os.path.dirname(__file__), '5.13 Item.xlsx')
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

    # interesting_item 기반 item→crate 매핑 (SQL_RESALE_ITEMS 결과)
    # ITEM_HISTORY/ITEM_DATA에 없는 아이템의 상자명/출시일 표시용
    item_crate_quick = {}
    for r in raw_resale_all:
        iid = str(r['item_id'])
        if iid not in item_crate_quick or (r.get('launch') or '') > (item_crate_quick[iid].get('launch') or ''):
            item_crate_quick[iid] = {'crate': r['crate'], 'launch': r.get('launch', '')}
    for r in raw_resale_spin:
        iid = str(r.get('item_id') or '')
        if not iid: continue
        if iid not in item_crate_quick or (r.get('launch') or '') > (item_crate_quick[iid].get('launch') or ''):
            item_crate_quick[iid] = {'crate': r['crate'], 'launch': r.get('launch', '')}
    # 상자 전체 매핑 추가 (interesting_item 기반 — 신규 상자 아이템 포함)
    for r in raw_box_crate_map:
        iid = str(r.get('item_id') or '')
        if not iid: continue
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
        if iid in item_crate_quick:
            continue  # 이미 reliable 매핑 있음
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
    tpl = os.path.join(os.path.dirname(__file__), 'template.html')
    dist_dir = os.path.join(os.path.dirname(__file__), 'dist')
    os.makedirs(dist_dir, exist_ok=True)
    out = os.path.join(dist_dir, 'index.html')
    with open(tpl) as f:
        html = f.read()

    html = html.replace('%%ITEM_DATA%%',       json.dumps(item_data,     ensure_ascii=False))
    html = html.replace('%%GOLD_DATA%%',       json.dumps(gold_data,     ensure_ascii=False))
    html = html.replace('%%BOX_DATA%%',        json.dumps(box_data,      ensure_ascii=False))
    html = html.replace('%%SPIN_DATA%%',       json.dumps(spin_data,     ensure_ascii=False))
    html = html.replace('%%OWNERSHIP_DATA%%',  json.dumps(own_data,      ensure_ascii=False))
    html = html.replace('%%RESALE_ITEMS%%',    json.dumps(resale_items,  ensure_ascii=False))
    html = html.replace('%%ITEM_HISTORY%%',   json.dumps(item_history,  ensure_ascii=False))
    html = html.replace('%%RESALE_HIST%%',     json.dumps(resale_hist,     ensure_ascii=False))
    html = html.replace('%%RESALE_HIST_ALL%%',     json.dumps(resale_hist_all,     ensure_ascii=False))
    html = html.replace('%%RESALE_HIST_ALL_CUR%%', json.dumps(resale_hist_all_cur, ensure_ascii=False))
    html = html.replace('%%RESALE_OWN%%',      json.dumps(resale_own,      ensure_ascii=False))
    html = html.replace('%%CRATE_LV_HIST%%',     json.dumps(crate_lv_hist,     ensure_ascii=False))
    html = html.replace('%%CRATE_LV_HIST_CUR%%', json.dumps(crate_lv_hist_cur, ensure_ascii=False))
    html = html.replace('%%CRATE_LV_BASIS%%',    json.dumps(crate_lv_basis,    ensure_ascii=False))
    html = html.replace('%%ITEM_OWNERS%%',     json.dumps(item_owners,   ensure_ascii=False))
    html = html.replace('%%ITEM_META%%',          json.dumps(item_meta,        ensure_ascii=False))
    html = html.replace('%%ITEM_CRATE_QUICK%%',   json.dumps(item_crate_quick, ensure_ascii=False))
    html = html.replace('%%LV_TOTALS%%',          json.dumps(lv_totals,        ensure_ascii=False))
    html = html.replace('%%GEN_DATE%%',        gen_date)

    with open(out, 'w') as f:
        f.write(html)
    print(f"Generated index.html (items:{len(item_data)}, gold:{len(gold_data)}, boxes:{len(box_data)}, spins:{len(spin_data)}, own_items:{len(own_data)}, resale:{len(resale_items)})")

if __name__ == '__main__':
    main()

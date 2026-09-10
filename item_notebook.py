# Databricks notebook source
# Auto-update wrapper for PUBGM JP Item Popularity dashboard.
# Local source of truth: /Users/kim_yeong/my-project/pubgm-jp-item/

# COMMAND ----------
# MAGIC %pip install openpyxl

# COMMAND ----------
# MAGIC %md
# MAGIC ## Item Popularity Dashboard 자동 갱신
# MAGIC - 데이터: `crate_kpi_info`, `spin_kpi_stat`, `interesting_item`, `depothighvalueitem`, `itemflow` 등
# MAGIC - 캐시: 워크스페이스 `item_owners_cache.json` (~2MB)
# MAGIC - 출력: `index.html.gz` (워크스페이스, ~4MB gzipped)

# COMMAND ----------
import os, gzip, shutil
WORKSPACE_DIR = "/Workspace/PUBGM JP Services Dept/05. PUBGM JP Item"
WS_CACHE          = f"{WORKSPACE_DIR}/item_owners_cache.json"
WS_ITEMFLOW_CACHE = f"{WORKSPACE_DIR}/itemflow_cache.json.gz"
WS_OUT_GZ         = f"{WORKSPACE_DIR}/index.html.gz"
import tempfile, time
TMP_BASE = tempfile.mkdtemp(prefix=f"item-{int(time.time())}-")
TMP_CACHE          = f"{TMP_BASE}/item_owners_cache.json"
TMP_ITEMFLOW_CACHE = f"{TMP_BASE}/itemflow_cache.json.gz"
TMP_DIST           = f"{TMP_BASE}/dist"
TMP_DIST_HTML      = f"{TMP_DIST}/index.html"
os.makedirs(TMP_DIST, exist_ok=True)
print(f"TMP_BASE: {TMP_BASE}")

# Copy caches from workspace to /tmp (if exists)
if os.path.exists(WS_CACHE):
    shutil.copyfile(WS_CACHE, TMP_CACHE)
    print(f"item_owners_cache copied: {os.path.getsize(TMP_CACHE):,} bytes")
if os.path.exists(WS_ITEMFLOW_CACHE):
    shutil.copyfile(WS_ITEMFLOW_CACHE, TMP_ITEMFLOW_CACHE)
    print(f"itemflow_cache copied: {os.path.getsize(TMP_ITEMFLOW_CACHE):,} bytes")

# Decompress previous dist/index.html.gz for load_existing_const fallback (OWNERSHIP_DATA, RESALE_ITEMS 등)
if os.path.exists(WS_OUT_GZ):
    with gzip.open(WS_OUT_GZ, 'rb') as f_in, open(TMP_DIST_HTML, 'wb') as f_out:
        shutil.copyfileobj(f_in, f_out)
    print(f"Previous dist decompressed: {os.path.getsize(TMP_DIST_HTML):,} bytes")

# Env overrides
os.environ['ITEM_OWNERS_CACHE'] = TMP_CACHE
os.environ['ITEMFLOW_CACHE']    = TMP_ITEMFLOW_CACHE
os.environ['ITEM_SPIN_XLSX']    = f"{WORKSPACE_DIR}/Spin.xlsx"
os.environ['ITEM_ITEM_XLSX']    = f"{WORKSPACE_DIR}/5.13 Item.xlsx"
os.environ['ITEM_CRATE_XLSX']   = f"{WORKSPACE_DIR}/Crate id.xlsx"
os.environ['ITEM_TEMPLATE']     = f"{WORKSPACE_DIR}/template.html"
os.environ['ITEM_CRATE_HIST_CSV'] = f"{WORKSPACE_DIR}/crate_item_hist.csv"  # Tableau 확정 item→crate 이력(2018~2024/8)
os.environ['ITEM_DIST_DIR']     = TMP_DIST

# COMMAND ----------
# Load generate.py module and inject spark-based run_query
import sys, importlib.util

GEN_PATH = f"{WORKSPACE_DIR}/generate.py"
spec = importlib.util.spec_from_file_location('item_gen', GEN_PATH)
mod = importlib.util.module_from_spec(spec)
sys.modules['item_gen'] = mod
spec.loader.exec_module(mod)

def spark_run_query(token, sql, label=''):
    if label:
        print(f"  [{label}]...", flush=True)
    df = spark.sql(sql)
    return [r.asDict(recursive=True) for r in df.collect()]

mod.run_query = spark_run_query
mod.get_token = lambda: 'unused-spark-mode'

# COMMAND ----------
# Run the generator
print("=" * 60)
print("Running generate.py main()...")
print("=" * 60)
mod.main()

# COMMAND ----------
# After generate.py: save updated caches + gzipped output back to workspace
print("Saving caches to workspace...")
if os.path.exists(TMP_CACHE):
    shutil.copyfile(TMP_CACHE, WS_CACHE)
    print(f"item_owners_cache size: {os.path.getsize(WS_CACHE):,} bytes")
if os.path.exists(TMP_ITEMFLOW_CACHE):
    shutil.copyfile(TMP_ITEMFLOW_CACHE, WS_ITEMFLOW_CACHE)
    print(f"itemflow_cache size: {os.path.getsize(WS_ITEMFLOW_CACHE):,} bytes")

print("Gzipping dist/index.html (code-only) to workspace...")
with open(TMP_DIST_HTML, 'rb') as f_in, gzip.open(WS_OUT_GZ, 'wb', compresslevel=9) as f_out:
    shutil.copyfileobj(f_in, f_out)
print(f"Output gz size: {os.path.getsize(WS_OUT_GZ):,} bytes")

# 데이터↔코드 분리: 데이터(item_data.json)를 gzip 해 워크스페이스로 (→ Mac update.sh 가 /api/ingest 로 업로드)
print("Gzipping dist/item_data.json to workspace as item_data.json.gz...")
TMP_DATA_JSON = f"{TMP_DIST}/item_data.json"
WS_DATA_GZ    = f"{WORKSPACE_DIR}/item_data.json.gz"
with open(TMP_DATA_JSON, 'rb') as f_in, gzip.open(WS_DATA_GZ, 'wb', compresslevel=9) as f_out:
    shutil.copyfileobj(f_in, f_out)
print(f"Data gz size: {os.path.getsize(WS_DATA_GZ):,} bytes")
print("Done (data/code separated).")

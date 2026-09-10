# HANDOFF — Item 대시보드 상자 매칭 버그 (1406413) + fuzzy fallback 구조 개선

작성: 2026-09-04 / 이어서 할 세션(VS Code)용 인수인계. 채팅 제목은 "아이템 보유량 대시보드"였으나
**실제 작업은 신규 대시보드가 아니라 기존 `pubgm-jp-item` 대시보드의 상자 매칭 버그 수정**이다.

---

## 0. 지금 상태 한 줄 요약

- **코드 수정 2곳 완료(미커밋)**. **아직 실행/생성/배포 안 함.**
- **막힌 지점: Databricks 토큰 만료(403)** — 검증·생성·배포 불가. 토큰 갱신이 재개 1순위.
- **미결정 1건: `FUZZY_KEEP_RATIO`** 값(기본 0.6 코드에 반영됨). 사용자 질문 dismiss 상태 → 재개 시 확정.

---

## 1. 문제 (사용자 리포트)

> "1406413 아이템의 판매 이력이 이상하게 나와, 매칭이 안돼"

- **1406413 = "Mutant Warlordセット"** (grade 6, 2025년 신규 아이템, first seen 2025-07, last 2025-12-25).
- 대시보드에서 이 세트 아이템 1개가 **11개 상자에 중복 귀속**되어 있었고, **대표 상자가 틀림**.
  - 현재(수정 전) `dist/item_data.json.gz`의 `ITEM_HISTORY["1406413"]` = 11개 상자
    (0715survivorJP, SWIMSUITS, August Twilight, Frosty, White Tiger, Dominion, Demon,
    Black Witch, 0907collectorJP, Silver week, Meromero) — fuzzy score 0.5~4.7.
  - `ITEM_CRATE_QUICK["1406413"]` = **"Meromero CRATE"(score 0.5, 마지막 상자)** ← 오매칭.
- 대조군: 형제 세트 1406415(Roseate Luster, 2023~2024)는 Tableau seed에 있어 깔끔하게 결혼테마 상자로 매칭됨.

---

## 2. 진단 (근본 원인 2개)

item→상자 매칭 우선순위: ① crate_kpi/interesting_item(DB) → ② Tableau seed `crate_item_hist.csv`(2018~2024/8)
→ ③ **itemflow/depot fuzzy fallback** (reliable map 없는 아이템만).

- **1406413은 2025 신규 → seed(2024/8까지) 밖 → reliable map 미보유 → ③ fuzzy fallback으로 떨어짐.**
- **원인 A (폭발):** fuzzy fallback([generate.py](generate.py) 옛 1661~) 이 co-occurring 상자를 **캡 없이 전부** append.
  - `SQL_BOX_ITEM_FLOW`(같은날 buy+acquire 교차오염)는 아이템당 상자 **여러 개** 반환.
  - `SQL_BOX_DEPOT_MAP`(상자 구매자 × depot 보유 co-occurrence)은 이미 상자당 1개(ratio best_crate)만 반환하나,
    item_flow의 다중 상자가 그대로 다 붙음.
- **원인 B (대표 오선정):** `item_crate_quick` 이 **최신 날짜** 상자를 대표로 선정(옛 `max(sales, key=start)`)
  → fuzzy 잔여 상자 중 가장 늦은 Meromero가 대표가 됨(지배 상자 Frosty 아님).

파급: `ITEM_HISTORY`, `ITEM_CRATE_QUICK`, `RESALE_HIST_ALL`(box는 item_history에서 파생, [generate.py:1799 근처](generate.py))
3곳 모두 오염.

---

## 3. 수정한 것 (미커밋, 실행 전)

파일: `pubgm-jp-item/generate.py` (문법·`py_compile` 통과 확인됨)

### 수정 ① fuzzy fallback — 지배 상자만 채택  (현재 라인 ~1660–1712)
- 마커: `FUZZY_KEEP_RATIO`, `_fuzzy_cand`, `print("Fuzzy fallback: ...")`
- 아이템별 후보 상자를 모아 **acq_count(획득자수) 최다 = 지배 상자**만 채택.
- `FUZZY_KEEP_RATIO = 0.6` : 최다 대비 60%↑ 상자만 유지(강한 재출시 후보 보존), 최소 1개 항상 유지.
- **reliable map(interesting_item/Tableau/spin) 아이템은 무영향** (기존 `iids_with_reliable_map` 스킵 유지).

### 수정 ② 대표 상자(item_crate_quick) — fuzzy는 지배 상자  (현재 라인 ~2151–2163)
- 마커: `pick = max(sales, key=...)`
- 신뢰 매핑: 최신 날짜 유지(재출시=최근 판매 표시). **fuzzy: score(획득자수) 최대 = 지배 상자** 채택.

### 오프라인 시뮬레이션(수정 전 output 기준, 로직 미리보기)
- 1406413 → 단일 **"Frosty CRATE"** (ratio 0.6/0.7/1.0). ratio 0.5면 Frosty+Black Witch 2개.
- 비-seed 다중상자 아이템 상자링크 **20,107 → 4,843**. 저등급 공용의류(フェドラ 등 190상자→1~3), 쿠폰까지 정리됨.
- ※ 시뮬은 "비-seed 전체"로 근사 → 실제 fix는 fuzzy(비신뢰)만 건드려 더 좁게 적용됨(더 안전).

---

## 4. 막힌 지점 — Databricks 토큰 만료

- `databricks_helper.py` 쿼리가 `403 Invalid access token`. `.env` 3개가 같은 토큰 사용:
  `pubgm-jp-product/.env`, `pubgm-jp-kpi/.env`, `pubgm-jp-item/.env`.
- **조치(사용자):** Databricks(User Settings → Developer → Access tokens)에서 새 PAT 발급 →
  위 3개 `.env`의 `DATABRICKS_TOKEN=` 값 교체. (`~/.databrickscfg` workspace 토큰과는 별개.)

---

## 5. 재개 순서 (토큰 갱신 후)

1. **진짜 상자 확정** (fuzzy acq_count는 인기상자 편향 가능 → 권위 소스로 교차검증):
   ```bash
   cd /Users/kim_yeong/my-project
   python3 databricks_helper.py "SELECT banner_id, SUM(unique_users_i) users, MAX(pop_score_i) score FROM main.pubgm_bi.pubgm_economy_gacha_popularity_daily WHERE banner_type='crate' AND item_id=1406413 GROUP BY banner_id ORDER BY users DESC" --warehouse external
   ```
   - banner_id 나오면 `Crate id.xlsx`(pubgm-jp-product/Crate id.xlsx, 物品id=banner_id/B열 → 商品名称/G열) 로 상자명 확인.
   - Frosty CRATE 가 맞는지 대조. (없으면 세트가 gacha_popularity 미기록 → fuzzy 지배 상자가 최선.)
2. **FUZZY_KEEP_RATIO 확정** — 기본 0.6. 재출시 보존 원하면 0.5, 단일상자만이면 1.0. `generate.py` 상수 1줄 수정.
3. **생성 + 로그 확인:**
   ```bash
   cd /Users/kim_yeong/my-project/pubgm-jp-item && unset DATABRICKS_TOKEN && python3 generate.py
   ```
   - 로그 `Fuzzy fallback: N items → kept ... dropped ...` 확인.
   - `dist/item_data.json.gz` 에서 1406413 재확인:
     ```bash
     python3 -c "import gzip,json; d=json.load(gzip.open('dist/item_data.json.gz')); print('QUICK',d['ITEM_CRATE_QUICK'].get('1406413')); print('HIST',[h['crate'] for h in d['ITEM_HISTORY'].get('1406413',[])])"
     ```
4. **배포(표준 흐름):** 워크스페이스 push → Job `1021548763641022`(~27–46분) → `update.sh`(fetch + KP push)
   → KP 배포(pubgm-jp-item.krafton.run). 매니페스트 경쟁 시 `gh run rerun <id> --failed -R krafton-playground/pubgm-jp-item`.
   - 자세한 절차는 `JY.md` "대시보드 5개 KP 웹 배포" / "수정 흐름(표준)" 참고.

---

## 6. 주의 / 함정

- **미커밋 백로그 있음:** 마지막 커밋이 2026-05-19(Cloudflare 시절). 8/17 작업 포함 generate.py/template.html/
  dist/index.html/update.sh 등 **대량 변경이 전부 미커밋**. `git diff`로 "내 수정만" 보기 어려움 →
  본 문서의 라인/마커로 식별할 것. (내 수정 = §3의 2곳뿐.)
- fuzzy fix는 **비신뢰 매핑 아이템에만** 적용. interesting_item/Tableau seed/spin 아이템은 절대 건드리지 않음.
- KR 상자 제외/화이트리스트 규칙, KRJP 상자 미제외 규칙은 기존 SQL 그대로 유지(건드리지 않음).
- `.github/workflows/*` 수정 금지(KP 템플릿).

---

## 7. 참고 파일/위치

- 소스: `pubgm-jp-item/generate.py` (수정 대상), `template.html`, `dist/item_data.json.gz`(현재 output)
- 상자 매핑: `pubgm-jp-product/Crate id.xlsx` (item 노트북은 워크스페이스 경로로 주입: `item_notebook.py:49`)
- Tableau seed: `pubgm-jp-item/crate_item_hist.csv` (item_id,crate,start,score / 2018~2024/8)
- 정본 메모리: `JY.md` (§Current Work의 Item 대시보드 근본 수정 이력, Job ID, 배포 노하우)

# 재현 가이드

이 데이터셋은 결정적(deterministic)으로 생성됩니다. 같은 입력과 시드에서 **바이트 단위로 동일한** 출력이 나오며, 이는 검증 단계에서 독립 프로세스 2회 실행의 diff로 확인됩니다.

## 요구 환경

- Python 3.10+ / `pandas`, `pyarrow`, `numpy`, `scipy`, `scikit-learn`
- 디스크: 전체 출력 약 1GB
- 네트워크: 불필요 (시세 재수집 시에만 필요)

```bash
pip install pandas pyarrow numpy scipy scikit-learn
```

## 빠른 재현 (권장) — 동봉된 입력에서 데이터셋 재생성

저장소의 `inputs/`에 캘리브레이션 입력이 전부 포함되어 있으므로, 원천 데이터 없이 4단계로 전체를 재현합니다:

```bash
python3 pipeline/05_generate.py      # L1+L2: 2,000명 번들 (~1분)
python3 pipeline/06_derive_l3.py     # L3: 31개 파생 테이블 (~5분)
python3 pipeline/08_segment.py       # 유사그룹 세그먼트 v2 (features.cluster_id·cluster_profiles 재계산)
python3 pipeline/07_validate.py      # 검증 7종 + 매니페스트
```

`08_segment.py`는 `06_derive_l3.py` 다음, `07_validate.py` 이전에 실행합니다(번호가 아니라
의존관계 순서 — docs/PIPELINE.md §7 참고). `features.parquet`/`cluster_profiles.parquet`이
공개본과 동일하려면 이 단계가 반드시 필요합니다.

- 시드: `SEED = 20260713` (스크립트 상수)
- 데이터 기준일: `DEMO_DATE = 2026-07-13` (환경변수로 변경 가능 — 변경 시 7월 부분월 범위가 달라져 출력도 달라집니다)
- 산출 위치: `outputs/finmate_v3/` (git 미추적)

재현 성공 확인: `outputs/finmate_v3/validation/SUMMARY.json`의 `overall_status`가 PASS이고, `validation/generation_manifest.json`의 입력 파일 SHA256이 저장소의 `validation/generation_manifest.json`(공개본)과 일치하면, 번들·L3도 공개본과 동일합니다.

## 전체 재현 — 원천 데이터부터

분위수·시세·상품 카탈로그까지 처음부터 다시 만들려면:

### 1. 원천 데이터 준비

AI-Hub에서 금융 합성데이터(카드 거래·신용정보)를 내려받아 한 디렉터리에 둡니다. 필요한 테이블: 카드 회원정보/신용정보/승인매출정보/청구정보/잔액정보/채널정보/마케팅정보/성과정보(2018.07~12 월별), 개인CB, 통신카드CB 결합정보, 금융상품정보(은행수신상품).

### 2. 코호트 추출 + 물가 보정

```bash
RAW117_DIR=/path/to/source python3 pipeline/01_extract_cohort.py --cohort 20s
RAW117_DIR=/path/to/source python3 pipeline/01_extract_cohort.py --cohort 30s
```

카드 금액 컬럼에 ×1.1997(2018→2026 CPI 누적)이 적용된 코호트 미러가 생성됩니다.

### 3. 분위수·시세·상품

```bash
python3 pipeline/02_extract_quantiles.py            # → inputs/quantiles/ 재생성
python3 pipeline/03_fetch_prices.py                 # → inputs/price_table.csv 재수집(주의: 시점에 따라 값 변동)
RAW117_DIR=/path/to/source python3 pipeline/04_curate_products.py   # → inputs/bank_products_curated.csv
```

> **시세 주의**: `03`을 다시 실행하면 수집 시점의 최신 시세가 반영되어 공개본과 달라집니다. 공개본과 동일한 재현이 목적이면 동봉된 `inputs/price_table.csv`를 그대로 쓰세요 (`inputs/price_sources.json`에 원 수집 시각 기록).

### 4. 생성·검증

빠른 재현과 동일하게 05→06→08→07.

## 무결성 확인

```bash
# 입력 파일 체크섬 대조 (manifest의 경로는 inputs/ 기준 상대경로)
python3 - <<'PY'
import json, hashlib, pathlib
manifest = json.load(open("validation/generation_manifest.json"))
for f, expect in manifest["input_files_sha256"].items():
    actual = hashlib.sha256((pathlib.Path("inputs") / f).read_bytes()).hexdigest()
    print("OK  " if actual == expect else "DIFF", f)
PY
```

## 파라미터를 바꿔서 쓰기

| 바꾸고 싶은 것 | 위치 |
|---|---|
| 인원 수 | `PERSONA_LIMIT` 환경변수 (예: 100명 시험 생성) |
| 데이터 기준일 | `DEMO_DATE` 환경변수 |
| 아키타입 구성·소득 파라미터 | `pipeline/05_generate.py`의 `ARCHETYPES_V3` |
| 식비 분할비 등 명시 가정 | `pipeline/05_generate.py` 상수 (docs/METHODOLOGY.md ★목록) |
| 군집 수·최소 크기 (친구 그래프용 v1) | `pipeline/06_derive_l3.py` 상수 |
| 군집 수·최소 크기 (화면 노출용 세그먼트 v2) | `pipeline/08_segment.py` 상수(`06_derive_l3.py`의 `CLUSTER_K_FULL`/`CLUSTER_MIN_SIZE_FULL` 재사용) |

시드를 유지한 채 파라미터만 바꾸면 결정성은 그대로 유지됩니다.

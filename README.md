# finmate-data

> 하나금융그룹 × 금융감독원 2026 청년 금융인재 결선 · FinMate 20대 2,000명 금융 합성 데이터셋

[FinMate App (React)](https://github.com/gaga-studio/finmate-app) · [FinMate API (Spring Boot)](https://github.com/gaga-studio/finmate-api) · [포트폴리오 상세](https://sjh9714.vercel.app/projects/finmate)

**한국 청년(20대~30대 초반) 2,000명 규모의 가상 금융 생활 데이터셋**입니다. 마이데이터 API 응답 형식의 계좌 · 카드 · 투자 데이터와 소비/저축/투자 행동 지표까지 3개 층으로 제공하는 완전 합성(fully synthetic) 데이터셋입니다.

핀테크 프로토타입, 금융 서비스 UX 연구, 추천/분석 파이프라인 개발처럼 **실데이터를 쓸 수 없는 단계**에서 현실적인 대체재로 쓸 수 있도록 설계했습니다. 모든 수치는 공개 통계와 공개 합성데이터의 분포에서 유도되며, 실존 인물의 정보는 포함하지 않습니다.

## 특징

- **실측 분포 기반**: 거래 금액은 AI-Hub 공개 금융 합성데이터(카드 거래, 월 300만 명 규모)에서 추출한 연령 코호트별 분위수로 캘리브레이션했고, 소득 구조는 통계청 연령별 소득 통계를 따릅니다. 임의 난수가 아닙니다.
- **마이데이터 API 형식**: 각 가상 유저는 은행/카드/금융투자/전자금융 등 15종 API 응답 JSON 번들로 직렬화되어, 실제 마이데이터 연동을 가정한 개발에 바로 사용할 수 있습니다.
- **실명 상품·실측 시세**: 예·적금은 실제 은행 수신상품 카탈로그(금리 포함) 35종, 투자 종목은 실제 27종(국내외 주식·ETF·암호화폐)과 Yahoo Finance 실측 종가를 사용합니다.
- **3층 구조**: 원장(거래) → API 응답 → 파생 지표(월별 재무 지표, 행동 스탯, 유사그룹 군집, 소셜 그래프, 목표/퀘스트 이력 등 31개 테이블)가 전부 원장에서 **계산**되어 상호 정합합니다.
- **완전 재현 가능**: 단일 시드(`SEED=20260713`) 기반 결정적 생성으로 같은 입력이면 바이트 단위로 동일한 출력이 나옵니다.
- **추적 가능한 근거 체인**: 모든 거래에 생성 규칙 태그(`rule_id`)가 붙어 있어, 화면의 숫자 하나를 분위수 파일과 명시된 가정까지 역추적할 수 있습니다.

## 데이터 훑어보기

```
inputs/          # 생성 파이프라인의 입력 (분위수, 시세, 상품 카탈로그, 템플릿)
pipeline/        # 01~08 단계별 생성·검증 스크립트
data/
  samples/       # 가상 유저 번들 예시 5명 (전체 2,000명은 아래 "전체 데이터" 참조)
  l3/            # 파생 테이블 31종 (2,000명 전체, parquet)
validation/      # 검증 리포트 (커버리지·분포 적합성·정합성·k-익명성) + 생성 매니페스트
docs/            # 파이프라인·방법론·데이터 사전·재현 가이드·한계
```

가상 유저 1명의 번들 구조:

```
P0001/
  profile.json                 # 인구통계·성향·온보딩 속성
  ledger.csv                   # 전체 거래 원장 (카테고리·결제수단·생성규칙 태그)
  api/
    bank/은행-001…004*.json     # 계좌 목록·거래내역 (마이데이터 응답 형식)
    card/카드-001·008·014*.json # 카드 목록·승인·매입
    invest/금투-001…004*.json   # 투자계좌·잔고 (참여자만)
    efinance/전금-*.json        # 선불·간편결제
  manifest.json                # 파일 맵 + API 스코프
```

## 빠른 시작

```bash
git clone https://github.com/gaga-studio/finmate-data.git
cd finmate-data

# 샘플 유저 프로필 확인
python3 -c "import json; print(json.dumps(json.load(open('data/samples/bundles/P0001/profile.json')), ensure_ascii=False, indent=2))"

# 파생 테이블 로드 (pandas + pyarrow)
python3 -c "import pandas as pd; print(pd.read_parquet('data/l3/metrics_monthly.parquet').head())"
```

전체 2,000명 번들(~940MB)은 저장소에 포함하지 않습니다. 두 가지 방법으로 얻을 수 있습니다:

```bash
# 방법 1: 직접 재생성 (결정적: 공개된 출력과 바이트 단위 동일, 약 1분)
pip install pandas pyarrow scipy scikit-learn
python3 pipeline/05_generate.py      # L1+L2: 번들 2,000개
python3 pipeline/06_derive_l3.py     # L3: 파생 테이블 31종
python3 pipeline/08_segment.py       # 유사그룹 세그먼트 v2 (features.cluster_id 재계산)
python3 pipeline/07_validate.py      # 검증 리포트

# 방법 2: Release 아카이브 다운로드 (Releases 탭)
```

## 파이프라인 개요

```mermaid
flowchart LR
  S1["AI-Hub 금융 합성데이터<br/>01 코호트 추출 · 02 분위수 (97컬럼)"] --> Gen["05 유저 생성<br/>L1 원장 + L2 API 번들 2,000개"]
  S2["Yahoo Finance 종가 (28종)<br/>03 시세 수집"] --> Gen
  S3["은행 수신상품 (35종) · 통계청 통계<br/>04 큐레이션 · 아키타입 · 템플릿"] --> Gen
  Gen --> L3["06 파생 계산<br/>L3 파생 테이블 31종 (Parquet)"]
  L3 --> Seg["08 세그먼트 v2<br/>유사그룹 재군집"]
  Seg --> Val["07 검증<br/>7종 정합성 · k-익명성 리포트"]
```

각 단계의 상세와 근거는 [docs/PIPELINE.md](docs/PIPELINE.md), 통계적 방법론은 [docs/METHODOLOGY.md](docs/METHODOLOGY.md)를 참고하세요.

## 문서

| 문서 | 내용 |
|---|---|
| [docs/PIPELINE.md](docs/PIPELINE.md) | 원천 데이터부터 최종 산출까지 7단계 전 과정 |
| [docs/METHODOLOGY.md](docs/METHODOLOGY.md) | 분포 캘리브레이션·아키타입 설계·명시된 가정(★) 목록 |
| [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) | 3개 층 전체 스키마 사전 (profile/ledger/API/L3 31테이블) |
| [docs/COVERAGE.md](docs/COVERAGE.md) | 기능 커버리지 체크리스트(G1~G25)와 검증 방식 |
| [docs/REPRODUCE.md](docs/REPRODUCE.md) | 시드 · 체크섬 · 명령어 기반 처음부터 끝까지 재현 가이드 |
| [docs/LIMITATIONS.md](docs/LIMITATIONS.md) | 알려진 한계와 사용 시 주의점 |

## 데이터 출처와 라이선스

- **코드** (pipeline/): [MIT License](LICENSE)
- **생성 데이터** (data/): 완전 합성 데이터로 자유롭게 사용 가능 (CC BY 4.0). 출처 표기: `gaga-studio/finmate-data`
- **파생 통계** (inputs/quantiles/): AI-Hub 공개 금융 합성데이터에서 추출한 **집계 분위수 통계**입니다. 원자료는 재배포하지 않으며, 원자료가 필요하면 [AI-Hub](https://aihub.or.kr)에서 직접 받아야 합니다.
- **시세** (inputs/price_table.csv): Yahoo Finance에서 수집한 종가로, 연구·개발 참고용입니다.
- **상품 정보** (inputs/bank_products_curated.csv): 공개 은행 수신상품 카탈로그에서 큐레이션. 상품명·금리는 수집 시점 기준이며 현재와 다를 수 있습니다.

이 데이터셋은 어떤 금융 상품의 권유·자문도 아니며, 실존 인물·계좌와 무관합니다.

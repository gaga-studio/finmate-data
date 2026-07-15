# 데이터 사전

3개 층(L1 API 응답 / L2 원장 / L3 파생) 전체의 스키마 개요입니다. 정확한 컬럼 목록은 parquet/JSON을 직접 조회하는 것이 가장 정확합니다:

```python
import pandas as pd
df = pd.read_parquet("data/l3/metrics_monthly.parquet")
print(df.dtypes)
```

## L2 — 원장 (번들 내 `profile.json`, `ledger.csv`)

### profile.json (유저 속성)

| 필드 그룹 | 주요 필드 |
|---|---|
| 식별 | `persona_id` (P0001~P2000), `synthetic_name`, `is_synthetic=true` |
| 인구통계 | `age`, `birth_year`, `region`, `household_type`, `dependents` |
| 아키타입 | `archetype`(7종), `job`, `cohort`(20s/30s) |
| 재무 성향 | `monthly_income_krw`, `income_band`, `income_regularity`(정기/불규칙), `target_saving_rate`, `target_investment_rate`, `risk_score`(1~5), `risk_attitude` |
| 온보딩 속성 | `money_worry`(돈 고민), `lifestyle_tags[]`, `financial_goal`, `joined_at`(서비스 가입일) |

### ledger.csv (거래 원장, 유저당 평균 449행)

| 컬럼 | 설명 |
|---|---|
| 날짜·시간 | 거래 발생 시각 (2026-01-01 ~ 기준일) |
| 타입 | 수입 / 지출 / 저축 / 투자 |
| 대분류·소분류 | 소비 카테고리 (식비/카페, 교통/대중교통 등) |
| 내용·메모 | 가맹점명·자유 메모 |
| 금액 | 원화, 지출은 음수 |
| 결제수단 | 계좌·카드·간편결제 구분 |
| `income_type` | 수입 거래의 유형: 월급/용돈/알바비/사업소득 등 |
| `cashflow_bucket` | 지표 계산용 분류: 소비/저축/투자/수입 |
| `account_ref`, `api_ref` | 해당 거래가 기록된 L1 API 파일·거래번호 상호 참조 |
| `rule_id` | 생성 규칙 태그 (예: `calib:요식/카페`, `fixed:통신비`) — 근거 체인의 핵심 |

## L1 — 마이데이터 API 응답 (번들 내 `api/`)

마이데이터 표준 API의 응답 형식을 따르는 JSON. 원장(L2)과 거래 단위로 상호 참조됩니다.

| 파일 | 내용 |
|---|---|
| `common/정보제공-공통-002` | 전송요구 내역 |
| `bank/은행-001` | 수신 계좌 목록 (입출금·적금·청약) |
| `bank/은행-004-*` | 계좌별 거래내역 (잔액 재생 정합 검증됨) |
| `card/카드-001`, `008-*`, `014-*` | 카드 목록·승인내역·매입정보 |
| `invest/금투-001~004` | 투자계좌 목록·기본정보·거래내역·잔고 (**투자 참여자만 존재**) |
| `efinance/전금-001·004·101~103` | 선불수단·간편결제 계정과 거래 |

## L3 — 파생 테이블 31종 (`data/l3/`)

전부 L2에서 배치 계산됩니다. 직접 생성된 수치는 없습니다.

### 재무 지표·스탯

| 테이블 | 내용 |
|---|---|
| `metrics_monthly` | 유저×월: 소득 3개월 평균, 필수지출, 여윳돈, 소비율, 저축률, 투자율, 비상금 개월수, 예산 사용률 + **계산 스냅샷**(분자·분모·구성 거래 수) |
| `stats` | 유저×월: 행동 스탯 3종(소비 안정도=`defense_score` — **소비 방어**: 소비를 급격히 늘리지 않는 관리 안정성·저축 지속력·투자 실행력, 0~100 코호트 백분위), XP, 레벨 |
| `stats_history` | 일별 스탯 이력 (추세 그래프용) |
| `level_rules` | 레벨별 필요 XP 곡선 |
| `balance_monthly` | 월별 순자산 변화 누적 (절대 잔액 아님 — LIMITATIONS 참조) |
| `budgets_monthly` / `budgets_daily` | 월 예산과 일 예산(잔여 예산 ÷ 잔여일 규칙) |

### 유사그룹·소셜

| 테이블 | 내용 |
|---|---|
| `features` | 군집용 행동 피처 벡터 + `cluster_id`. `subscription_count` 컬럼은 남아있지만 군집 계산 입력에서는 제외됩니다(오염 진단은 docs/METHODOLOGY.md §7 참고) |
| `cluster_profiles` | 군집 11개: 크기(113~273명), 평균 스탯, 자동 생성 특성 라벨. `pipeline/08_segment.py`가 계산(세부 경위는 docs/METHODOLOGY.md §7, docs/LIMITATIONS.md #15 참고) |
| `friendships` | 친구 그래프 (14,020엣지, 평균 차수 14) |
| `friend_group_stats` | 유저별 친구 그룹 집계: 스탯 평균, 상품 사용률(실명) — **k≥10 미달 시 잠금**. `scored_friend_count`는 평균에 실제 기여한 친구 수(여윳돈≤0이라 스탯이 미정의인 친구는 제외되므로 `friend_count`보다 작을 수 있음) |
| `feed_events` | 금액 없는 행동 피드 (완료 여부 + 스탯 변화량) |
| `streaks` | 연속 기록 3유형: 개인 일일 / 저축 개월 / 친구 페어 |
| `segment_v2_meta.json` | 유사그룹 세그먼트 v2의 방법·제외 피처·검증 수치(실루엣·ARI·최대 군집 비중) 메모 (parquet 아님, `l3/` 내 단일 JSON) |
| `app_sessions` / `sync_events` | 앱 세션·마이데이터 동기화 로그 (가입일 이후) |

### 목표·퀘스트·보상

| 테이블 | 내용 |
|---|---|
| `active_goals` | 활성 목표: 템플릿 참조, 사용자 지정 이름, 기준값/목표값/현재값, 진행률, 단계 |
| `goal_history` | 완료·중단된 목표 이력 (735건, "자금 모으기" 달성 393명 포함) |
| `goal_candidates` | 목표 후보 3종(난이도별) 계산 결과 |
| `boss_instances` / `raid_log` | 목표의 3단계 표현과 진행 이력(재도전 기록) |
| `quest_log` | 퀘스트 수행 이력: 상태 5종, 현재값(원장 실측), `source`(추천/루틴 따라하기) |
| `reward_boxes` / `point_ledger` / `point_catalog` | 보상 상자, 포인트 원장(획득·사용), 사용처 카탈로그 |
| `quiz_log` / `title_catalog` / `titles_earned` | 퀴즈 풀이 이력, 칭호 정의·획득 |

### 기타

| 테이블 | 내용 |
|---|---|
| `routine_summaries` | 유저의 반복 행동 요약 — **비율·빈도·유지기간만** (절대 금액 비노출) |
| `retrospectives` | 주간 회고 레코드 |
| `bookmarks` / `privacy_settings` | 관심 등록, 공개 범위 설정 |

### 템플릿 (JSON, `inputs/templates/` 원본의 사본)

`goal_templates.json`(12종) · `quest_templates.json`(30종) · `quiz_bank.json`(25문항)

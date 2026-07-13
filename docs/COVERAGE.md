# 기능 커버리지 체크리스트 (G1~G25)

이 데이터셋은 "마이데이터 기반 금융 습관 앱"이 필요로 하는 화면·기능 전체를 데이터로 뒷받침하는 것을 목표로 설계됐습니다. 아래 25개 항목은 설계 단계에서 식별된 필수 커버리지이며, `pipeline/07_validate.py`의 coverage_check가 각 항목의 대응 테이블·필드가 존재하고 비어있지 않은지 자동 검사합니다 (현재 44/44 통과).

| ID | 커버 요소 | 대응 데이터 |
|---|---|---|
| G1 | 친구와 함께한 시간 표시 | `app_sessions` (세션 시각·길이) |
| G2 | "마지막 동기화 이후" 요약 | `sync_events` |
| G3 | 목표 재도전 횟수·최고 기록 | `raid_log` |
| G4 | 보상 상자 진행률·내용 고지 | `reward_boxes` |
| G5 | 칭호 정의·획득 | `title_catalog`, `titles_earned` |
| G6 | 주간·월간 회고 | `retrospectives` |
| G7 | 포인트 잔액·내역·사용처 | `point_ledger`, `point_catalog` |
| G8 | 관심(찜) 등록 | `bookmarks` |
| G9 | 공개 범위 설정·철회 | `privacy_settings` |
| G10 | 금융 퀴즈와 풀이 이력 | `quiz_bank`, `quiz_log` |
| G11 | 친구 페어 연속 기록 | `streaks` (pair 유형) |
| G12 | 일별 스탯 추세 | `stats_history` |
| G13 | 비상금 개월수 지표 | `metrics_monthly.emergency_months` |
| G14 | 루틴 요약 (빈도·유지기간) | `routine_summaries` |
| G15 | 목표 후보·단계 보스·레벨 곡선 | `goal_candidates`, `boss_instances`, `level_rules` |
| G16 | 온보딩 속성 (부양·소득형태) | `profile.json` 확장 필드 |
| G17 | 유사그룹 군집과 프로파일 | `features.cluster_id`, `cluster_profiles` |
| G18 | 실명 상품 카탈로그 연결 | `inputs/bank_products_curated.csv` → 계좌·보유 |
| G19 | 피드의 스탯 변화량 | `feed_events.stat_delta` |
| G20 | 일 예산 산출 규칙 | `budgets_daily` |
| G21 | 친구 그룹 집계 + k≥10 익명성 게이트 | `friend_group_stats` |
| G22 | 목표 달성 이력과 "비슷한 목표 달성자" 풀 | `goal_history`, `active_goals.user_given_name` |
| G23 | 퀘스트 출처 구분 (추천/루틴 따라하기) | `quest_log.source` |
| G24 | 직접 설정형 목표 템플릿 + 시나리오 퀘스트 8종 | `goal_templates`(user_direct_input), `quest_templates` |
| G25 | 루틴 구조 표준화 {루틴·빈도·비율·유지} | `routine_summaries` 스키마 |

## 대표 시연 페르소나 (P0001)

데모·튜토리얼 목적으로 P0001은 다음 조건을 만족하도록 **동일 파이프라인에서 파라미터만 고정**해 생성됩니다 (별도 코드 경로 없음, showcase_check로 검증):

- 대학생(21세), 수입은 용돈+아르바이트(불규칙), 투자 계좌 없음
- 서비스 가입일 = 데이터 기준일 (온보딩 흐름 시연 가능)
- 친구 12명(P0002~P0013), 그중 당일 퀘스트 완료 이력 8명 이상
- 활성 목표 미설정 상태 (목표 설정 흐름 시연 가능)
- 친구 그룹 인기 상품 1위가 실명 은행 상품 (k≥10 게이트 통과 상태)
- "자금 모으기" 목표를 달성한 유사 조건 유저 풀 존재 (추천 흐름 시연 가능)

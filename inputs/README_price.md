# price_table.csv 안내

본 데이터는 **FinMate3 가상(합성) 사용자 데이터** 생성을 위해 **Yahoo Finance**(query1.finance.yahoo.com 비공식 chart API)에서 수집한 실제 시세입니다. 종목명은 실명이며, 시세도 실측값입니다. 단, 수집 실패 종목은 합성 폴백으로 대체되어야 하며 아래에 별도 태깅되어 있습니다.

- **수집 시각**: 2026-07-13T05:17:51.363991+00:00
- **커버 기간**: 2025-12-01 ~ 2026-08-01 (interval: 1mo, 1wk)
- **유니버스**: 28종목 (성공 28 / 실패 0)
- **URL 패턴**: `https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?period1={p1}&period2={p2}&interval={interval}`

## 성공 종목

- 005930.KS (삼성전자, KR주식)
- 000660.KS (SK하이닉스, KR주식)
- 035420.KS (NAVER, KR주식)
- 035720.KS (카카오, KR주식)
- 005380.KS (현대차, KR주식)
- 000270.KS (기아, KR주식)
- 373220.KS (LG에너지솔루션, KR주식)
- 068270.KS (셀트리온, KR주식)
- 012450.KS (한화에어로스페이스, KR주식)
- 005490.KS (POSCO홀딩스, KR주식)
- 069500.KS (KODEX 200, KR_ETF)
- 360750.KS (TIGER 미국S&P500, KR_ETF)
- 133690.KS (TIGER 미국나스닥100, KR_ETF)
- 229200.KS (KODEX 코스닥150, KR_ETF)
- AAPL (애플, US)
- NVDA (엔비디아, US)
- TSLA (테슬라, US)
- MSFT (마이크로소프트, US)
- GOOGL (알파벳(구글), US)
- AMZN (아마존, US)
- PLTR (팔란티어, US)
- QQQ (인베스코 QQQ Trust ETF, US)
- SPY (SPDR S&P500 ETF, US)
- SCHD (슈왑 US 배당주 ETF, US)
- VOO (뱅가드 S&P500 ETF, US)
- BTC-USD (비트코인, CRYPTO)
- ETH-USD (이더리움, CRYPTO)
- KRW=X (원/달러 환율, FX)

## 실패/폴백 필요 종목

- 없음 (전 종목 수집 성공)

## 검증 경고

- WARN: 000660.KS 2026-04-01->2026-05-01 등락률 81.4% (±60% 초과, 데이터 오류 의심)
- WARN: 005380.KS 2025-12-01->2026-01-01 등락률 68.6% (±60% 초과, 데이터 오류 의심)

## 유의사항

- **시세는 데모·시뮬레이션 참고용입니다.** 실거래/투자 판단에 사용하지 마세요.
- 수집 실패 종목은 FinMate3 데이터 생성 파이프라인에서 합성(랜덤워크 등) 폴백 시세로 대체해야 하며, 해당 종목은 반드시 '합성 폴백' 태그를 유지해야 합니다.
- 원자료는 `price_sources.json`에 종목별 성공/실패, 수집 URL, 원본 행수 등이 기록되어 있습니다.

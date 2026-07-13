#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
FinMate3 가상 데이터용 실제 종가 테이블(price_table.csv) 구축 스크립트.

Yahoo Finance 비공식 chart API(query1.finance.yahoo.com)에서
29개(실제 28개) 유니버스 종목의 1mo/1wk 종가를 수집하여 inputs/ 에 다음 파일을 생성한다.

  1. price_table.csv   : ticker, name_kr, market, currency, interval, date, close
  2. price_sources.json: 수집 메타(시각/URL 패턴/종목별 성공-실패/폴백 태그)
  3. README_price.md   : 출처/수집일/커버 기간/실패-폴백 목록/면책 문구

재현 방법: python3 pipeline/03_fetch_prices.py
드라이런(네트워크 요청 없이 설정만 확인): python3 pipeline/03_fetch_prices.py --dry-run
"""

import argparse
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone
import csv
import os
from pathlib import Path

# ------------------------------------------------------------------
# 설정
# ------------------------------------------------------------------

REPO_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = str(Path(os.environ.get("PRICES_OUT_DIR", REPO_ROOT / "inputs")))
os.makedirs(OUT_DIR, exist_ok=True)

# (ticker, 한글명, market)
UNIVERSE = [
    # 한국 주식(.KS) - 10종목
    ("005930.KS", "삼성전자", "KR주식"),
    ("000660.KS", "SK하이닉스", "KR주식"),
    ("035420.KS", "NAVER", "KR주식"),
    ("035720.KS", "카카오", "KR주식"),
    ("005380.KS", "현대차", "KR주식"),
    ("000270.KS", "기아", "KR주식"),
    ("373220.KS", "LG에너지솔루션", "KR주식"),
    ("068270.KS", "셀트리온", "KR주식"),
    ("012450.KS", "한화에어로스페이스", "KR주식"),
    ("005490.KS", "POSCO홀딩스", "KR주식"),
    # 한국 ETF - 4종목
    ("069500.KS", "KODEX 200", "KR_ETF"),
    ("360750.KS", "TIGER 미국S&P500", "KR_ETF"),
    ("133690.KS", "TIGER 미국나스닥100", "KR_ETF"),
    # 주의: Yahoo Finance는 KOSDAQ 종목도 접미사 .KS로 서비스한다.
    # .KQ는 별개(구식/미사용) 심볼로 매핑되어(YHD 거래소, MUTUALFUND, 2019년
    # 데이터에서 멈춘 스텁) 빈 결과를 반환하므로 .KS를 사용한다.
    ("229200.KS", "KODEX 코스닥150", "KR_ETF"),
    # 미국 - 11종목
    ("AAPL", "애플", "US"),
    ("NVDA", "엔비디아", "US"),
    ("TSLA", "테슬라", "US"),
    ("MSFT", "마이크로소프트", "US"),
    ("GOOGL", "알파벳(구글)", "US"),
    ("AMZN", "아마존", "US"),
    ("PLTR", "팔란티어", "US"),
    ("QQQ", "인베스코 QQQ Trust ETF", "US"),
    ("SPY", "SPDR S&P500 ETF", "US"),
    ("SCHD", "슈왑 US 배당주 ETF", "US"),
    ("VOO", "뱅가드 S&P500 ETF", "US"),
    # 암호화폐 - 2종목
    ("BTC-USD", "비트코인", "CRYPTO"),
    ("ETH-USD", "이더리움", "CRYPTO"),
    # 환율 - 1종목
    ("KRW=X", "원/달러 환율", "FX"),
]

INTERVALS = ["1mo", "1wk"]

PERIOD1 = int(datetime(2025, 12, 1, tzinfo=timezone.utc).timestamp())
PERIOD2 = int(datetime(2026, 8, 1, tzinfo=timezone.utc).timestamp())

URL_TEMPLATE = (
    "https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
    "?period1={p1}&period2={p2}&interval={interval}"
)

HEADERS = {"User-Agent": "Mozilla/5.0"}

REQUEST_SLEEP_SEC = 0.6
TIMEOUT_SEC = 10

TARGET_MONTHS = [f"2026-{m:02d}" for m in range(1, 8)]  # 2026-01 ~ 2026-07


# ------------------------------------------------------------------
# 수집
# ------------------------------------------------------------------

def fetch_one(ticker, interval):
    """단건 요청. 실패 시 예외를 발생시킨다."""
    url = URL_TEMPLATE.format(ticker=ticker, p1=PERIOD1, p2=PERIOD2, interval=interval)
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as resp:
        raw = resp.read().decode("utf-8")
    data = json.loads(raw)
    chart = data.get("chart", {})
    result = chart.get("result")
    if not result:
        err = chart.get("error")
        raise ValueError(f"empty result (error={err})")
    return result[0], url


def fetch_with_retry(ticker, interval):
    """1회 재시도 포함 수집. (성공여부, payload_or_None, url, error_or_None)"""
    try:
        result, url = fetch_one(ticker, interval)
        return True, result, url, None
    except Exception as e1:
        time.sleep(1.0)
        try:
            result, url = fetch_one(ticker, interval)
            return True, result, url, None
        except Exception as e2:
            return False, None, URL_TEMPLATE.format(
                ticker=ticker, p1=PERIOD1, p2=PERIOD2, interval=interval
            ), f"1차: {e1}; 재시도: {e2}"


def parse_rows(ticker, name_kr, market, interval, result):
    """chart result -> [(date, close), ...], currency 반환

    주의: Yahoo는 아직 끝나지 않은 '진행 중인 월' 에 대해 두 개의 포인트를
    돌려주는 경우가 있다 (1mo interval). 하나는 월초에 앵커된, 캐시가 지연된
    버킷(예: 2026-07-01 -> 실제로는 7/10 종가 수준의 stale 값)이고, 다른
    하나는 오늘 날짜로 찍힌 실시간 최신가(예: 2026-07-13 -> regularMarketPrice
    와 일치)다. 두 포인트 모두 같은 달(YYYY-MM)에 속하므로 그대로 두면
    price_table에 같은 달 중복 행이 생기고, 검증 시 오래된 캐시값이 골라질 수
    있다. 1mo interval에서는 같은 달에 여러 행이 있으면 '가장 최근 날짜'
    (=가장 최신 실측치) 행만 남긴다.
    """
    meta = result.get("meta", {})
    currency = meta.get("currency", "")
    gmtoffset = meta.get("gmtoffset", 0) or 0

    timestamps = result.get("timestamp") or []
    quote = (result.get("indicators", {}).get("quote") or [{}])[0]
    closes = quote.get("close") or []

    raw_rows = []
    for ts, close in zip(timestamps, closes):
        if close is None:
            continue
        local_dt = datetime.fromtimestamp(ts + gmtoffset, tz=timezone.utc)
        date_str = local_dt.strftime("%Y-%m-%d")
        raw_rows.append((date_str, round(float(close), 4)))

    if interval != "1mo":
        return raw_rows, currency

    # 1mo: 같은 YYYY-MM 내 중복은 최신 날짜(마지막) 것만 채택
    by_month = {}
    for date_str, close in raw_rows:
        ym = date_str[:7]
        by_month[ym] = (date_str, close)  # 뒤에서 오는(더 최신) 값으로 덮어씀
    rows = [by_month[ym] for ym in sorted(by_month.keys())]
    return rows, currency


def main():
    collected_at = datetime.now().astimezone().isoformat()

    csv_rows = []  # ticker, name_kr, market, currency, interval, date, close
    sources = {
        "collected_at": collected_at,
        "source": "Yahoo Finance (query1.finance.yahoo.com, 비공식 chart API)",
        "url_pattern": URL_TEMPLATE,
        "period1": PERIOD1,
        "period2": PERIOD2,
        "period1_iso": datetime.fromtimestamp(PERIOD1, tz=timezone.utc).strftime("%Y-%m-%d"),
        "period2_iso": datetime.fromtimestamp(PERIOD2, tz=timezone.utc).strftime("%Y-%m-%d"),
        "intervals": INTERVALS,
        "universe_count": len(UNIVERSE),
        "tickers": {},
    }

    warnings = []

    for ticker, name_kr, market in UNIVERSE:
        ticker_entry = {
            "name_kr": name_kr,
            "market": market,
            "intervals": {},
            "overall_success": False,
            "fallback_needed": False,
        }

        any_interval_success = False
        monthly_ok = False

        for interval in INTERVALS:
            ok, result, url, err = fetch_with_retry(ticker, interval)
            time.sleep(REQUEST_SLEEP_SEC)

            if not ok:
                ticker_entry["intervals"][interval] = {
                    "success": False,
                    "url": url,
                    "error": err,
                    "rows": 0,
                }
                continue

            rows, currency = parse_rows(ticker, name_kr, market, interval, result)
            for date_str, close in rows:
                csv_rows.append(
                    [ticker, name_kr, market, currency, interval, date_str, close]
                )

            ticker_entry["intervals"][interval] = {
                "success": True,
                "url": url,
                "error": None,
                "rows": len(rows),
                "currency": currency,
                "date_min": rows[0][0] if rows else None,
                "date_max": rows[-1][0] if rows else None,
            }
            any_interval_success = True

            if interval == "1mo":
                months_present = {r[0][:7] for r in rows}
                missing = [m for m in TARGET_MONTHS if m not in months_present]
                monthly_ok = len(missing) == 0
                ticker_entry["monthly_missing_months"] = missing

        ticker_entry["overall_success"] = any_interval_success and monthly_ok
        ticker_entry["fallback_needed"] = not ticker_entry["overall_success"]

        sources["tickers"][ticker] = ticker_entry

        status = "OK" if ticker_entry["overall_success"] else "FAIL/FALLBACK"
        print(f"[{status}] {ticker} ({name_kr})")

    # ------------------------------------------------------------------
    # CSV 저장
    # ------------------------------------------------------------------
    csv_rows.sort(key=lambda r: (r[0], r[4], r[5]))  # ticker, interval, date

    csv_path = os.path.join(OUT_DIR, "price_table.csv")
    with open(csv_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(["ticker", "name_kr", "market", "currency", "interval", "date", "close"])
        writer.writerows(csv_rows)

    # ------------------------------------------------------------------
    # 검증
    # ------------------------------------------------------------------
    success_tickers = [t for t, v in sources["tickers"].items() if v["overall_success"]]
    fail_tickers = [t for t, v in sources["tickers"].items() if not v["overall_success"]]

    print("\n=== 검증 ===")

    # 삼성전자 2026-07 종가 범위 체크
    samsung_jul = [
        r for r in csv_rows
        if r[0] == "005930.KS" and r[4] == "1mo" and r[5].startswith("2026-07")
    ]
    if samsung_jul:
        price = samsung_jul[0][6]
        in_range = 250000 <= price <= 270000
        print(f"삼성전자 2026-07 종가: {price:,.0f}원 -> {'PASS' if in_range else 'WARN: 범위 이탈'}")
        if not in_range:
            warnings.append(f"삼성전자 2026-07 종가 {price}가 250,000~270,000 범위 밖")
    else:
        warnings.append("삼성전자 2026-07 1mo 데이터 없음")
        print("WARN: 삼성전자 2026-07 1mo 데이터 없음")

    # 월간 등락률 체크 (±60% 초과 경고, 크립토 제외)
    by_ticker_interval = {}
    for r in csv_rows:
        key = (r[0], r[4])
        by_ticker_interval.setdefault(key, []).append(r)

    for (ticker, interval), rows in by_ticker_interval.items():
        if interval != "1mo":
            continue
        market = rows[0][2]
        rows_sorted = sorted(rows, key=lambda r: r[5])
        for i in range(1, len(rows_sorted)):
            prev_close = rows_sorted[i - 1][6]
            cur_close = rows_sorted[i][6]
            if prev_close <= 0 or cur_close <= 0:
                warnings.append(f"{ticker}: close<=0 발견 ({rows_sorted[i][5]})")
                continue
            pct = (cur_close - prev_close) / prev_close * 100
            if abs(pct) > 60 and market != "CRYPTO":
                msg = (
                    f"WARN: {ticker} {rows_sorted[i-1][5]}->{rows_sorted[i][5]} "
                    f"등락률 {pct:.1f}% (±60% 초과, 데이터 오류 의심)"
                )
                print(msg)
                warnings.append(msg)

    sources["success_tickers"] = success_tickers
    sources["fail_tickers"] = fail_tickers
    sources["success_count"] = len(success_tickers)
    sources["fail_count"] = len(fail_tickers)
    sources["validation_warnings"] = warnings

    sources_path = os.path.join(OUT_DIR, "price_sources.json")
    with open(sources_path, "w", encoding="utf-8") as f:
        json.dump(sources, f, ensure_ascii=False, indent=2)

    # ------------------------------------------------------------------
    # README
    # ------------------------------------------------------------------
    readme_lines = []
    readme_lines.append("# price_table.csv 안내\n")
    readme_lines.append(
        "본 데이터는 **FinMate3 가상(합성) 사용자 데이터** 생성을 위해 "
        "**Yahoo Finance**(query1.finance.yahoo.com 비공식 chart API)에서 수집한 "
        "실제 시세입니다. 종목명은 실명이며, 시세도 실측값입니다. "
        "단, 수집 실패 종목은 합성 폴백으로 대체되어야 하며 아래에 별도 태깅되어 있습니다.\n"
    )
    readme_lines.append(f"- **수집 시각**: {collected_at}")
    readme_lines.append(f"- **커버 기간**: {sources['period1_iso']} ~ {sources['period2_iso']} (interval: 1mo, 1wk)")
    readme_lines.append(f"- **유니버스**: {len(UNIVERSE)}종목 (성공 {len(success_tickers)} / 실패 {len(fail_tickers)})")
    readme_lines.append(f"- **URL 패턴**: `{URL_TEMPLATE}`")
    readme_lines.append("")
    readme_lines.append("## 성공 종목")
    readme_lines.append("")
    for ticker, name_kr, market in UNIVERSE:
        if ticker in success_tickers:
            readme_lines.append(f"- {ticker} ({name_kr}, {market})")
    readme_lines.append("")
    readme_lines.append("## 실패/폴백 필요 종목")
    readme_lines.append("")
    if fail_tickers:
        for ticker in fail_tickers:
            v = sources["tickers"][ticker]
            reasons = []
            for interval, iv in v["intervals"].items():
                if not iv["success"]:
                    reasons.append(f"{interval}: {iv['error']}")
                elif v.get("monthly_missing_months"):
                    reasons.append(f"{interval}: 누락 월 {v['monthly_missing_months']}")
            readme_lines.append(f"- {ticker} ({v['name_kr']}, {v['market']}) — {'; '.join(reasons)}")
    else:
        readme_lines.append("- 없음 (전 종목 수집 성공)")
    readme_lines.append("")
    readme_lines.append("## 검증 경고")
    readme_lines.append("")
    if warnings:
        for w in warnings:
            readme_lines.append(f"- {w}")
    else:
        readme_lines.append("- 없음")
    readme_lines.append("")
    readme_lines.append("## 유의사항")
    readme_lines.append("")
    readme_lines.append(
        "- **시세는 데모·시뮬레이션 참고용입니다.** 실거래/투자 판단에 사용하지 마세요."
    )
    readme_lines.append(
        "- 수집 실패 종목은 FinMate3 데이터 생성 파이프라인에서 합성(랜덤워크 등) 폴백 시세로 "
        "대체해야 하며, 해당 종목은 반드시 '합성 폴백' 태그를 유지해야 합니다."
    )
    readme_lines.append(
        "- 원자료는 `price_sources.json`에 종목별 성공/실패, 수집 URL, 원본 행수 등이 기록되어 있습니다."
    )
    readme_lines.append("")

    readme_path = os.path.join(OUT_DIR, "README_price.md")
    with open(readme_path, "w", encoding="utf-8") as f:
        f.write("\n".join(readme_lines))

    # ------------------------------------------------------------------
    # 콘솔 요약
    # ------------------------------------------------------------------
    print("\n=== 요약 ===")
    print(f"성공: {len(success_tickers)}종목 / 실패: {len(fail_tickers)}종목 (전체 {len(UNIVERSE)}종목)")
    print(f"price_table.csv 행수: {len(csv_rows)}")
    print(f"csv_path: {csv_path}")
    print(f"sources_path: {sources_path}")
    print(f"readme_path: {readme_path}")
    if fail_tickers:
        print(f"실패 목록: {fail_tickers}")
    if warnings:
        print(f"경고 {len(warnings)}건 발생")


def _build_argparser():
    ap = argparse.ArgumentParser(description="실제 종가 테이블(price_table.csv) 수집 스크립트")
    ap.add_argument("--dry-run", action="store_true",
                     help="네트워크 요청 없이 수집 대상 유니버스/기간/출력 경로만 출력하고 종료")
    return ap


if __name__ == "__main__":
    _args = _build_argparser().parse_args()
    if _args.dry_run:
        print(f"OUT_DIR: {OUT_DIR}")
        print(f"유니버스: {len(UNIVERSE)}종목, interval={INTERVALS}")
        print(f"기간: {datetime.fromtimestamp(PERIOD1, tz=timezone.utc).strftime('%Y-%m-%d')} ~ "
              f"{datetime.fromtimestamp(PERIOD2, tz=timezone.utc).strftime('%Y-%m-%d')}")
        print(f"URL 패턴: {URL_TEMPLATE}")
        print("(dry-run) 실제 네트워크 요청은 수행하지 않았습니다.")
    else:
        main()

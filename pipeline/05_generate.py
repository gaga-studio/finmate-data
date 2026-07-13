# -*- coding: utf-8 -*-
"""FinMate3 v3 (L1+L2) 생성기.

이전 버전 생성기 스크립트를 확장한 버전이다.
요구사항 근거: docs/METHODOLOGY.md (분위수 기반 샘플링, 저축/투자 모델, 소득 태깅 등 방법론 전반)

이전 버전 대비 주요 변경점:
  1. 분위수 소스: amount_quantiles_by_cohort.parquet + dense_quantiles_by_cohort.parquet
     (cohort='20s'|'30s') 기반 dense 역CDF 샘플링 (sample_dense_amount).
  2. 식비 계열 앵커+분할(B1): 이용금액_요식 코호트 분포 → {한식55%,카페20%,배달18%,디저트7%}
     (generate_food_spend, ★가정 — 생활태그로 개인별 조정).
  3. 저축 모델 확장: bank_products_curated.csv(하나은행>=8종 포함) 실명 가입,
     자동저축 스케줄 3유형(다음날/특정일/주간), 중도해지 ~5% (build_savings_meta, generate_savings).
  4. 투자 모델 확장: price_table.csv 실시세(월봉) + KRW=X 환산, 위험성향→포트폴리오,
     미참여자는 invest 계좌 자체 없음 (generate_investments, finalize_portfolio).
  5. income_type 태깅(월급 하드코딩 금지): 소득 거래마다 income_type 컬럼(월급/용돈/알바비/
     이월지원/용역비/상여금/캐시백) 명시 (generate_income_*).
  6. 7월 부분월: DEMO_DATE까지만 생성 (effective_days_in_month, should_emit_this_month).
  7. joined_at: U(2026-02-01, DEMO_DATE) 얼리어답터 가중, P0001은 DEMO_DATE 고정.

ledger rule_id 컬럼(생성 규칙 추적): income:<type>, fixed:<항목>, savings:<유형>,
invest:dca|sell, calib:<대분류>/<소분류>, calib:요식/<한식|카페|배달|디저트>, triangular:<소분류>.

이전 버전 대비 스코프 축소: aggregates/, social/, ledger.xlsx는 이번 L1+L2 산출물 범위에서
제외한다(친구 그래프/피드/군집화는 06_derive_l3.py 몫).
"""
from __future__ import annotations

import calendar
import hashlib
import json
import math
import os
import random
import shutil
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

# --------------------------------------------------------------------------
# 경로 / 고정 파라미터
# --------------------------------------------------------------------------
SEED = 20260713
SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
INPUTS_DIR = Path(os.environ.get("INPUTS_DIR", REPO_ROOT / "inputs"))
OUTPUT_ROOT = Path(os.environ.get("OUTPUT_ROOT", REPO_ROOT / "outputs" / "finmate_v3"))
ASSETS_DIR = Path(os.environ.get("ASSETS_DIR", SCRIPT_DIR / "assets"))

AMOUNT_QUANTILES_PATH = Path(
    os.environ.get("AMOUNT_QUANTILES_PATH", INPUTS_DIR / "quantiles" / "amount_quantiles_by_cohort.parquet")
)
DENSE_QUANTILES_PATH = Path(
    os.environ.get("DENSE_QUANTILES_PATH", INPUTS_DIR / "quantiles" / "dense_quantiles_by_cohort.parquet")
)
PRICE_TABLE_PATH = Path(os.environ.get("PRICE_TABLE_PATH", INPUTS_DIR / "price_table.csv"))
BANK_PRODUCTS_CURATED_PATH = Path(
    os.environ.get("BANK_PRODUCTS_CURATED_PATH", INPUTS_DIR / "bank_products_curated.csv")
)

DEMO_DATE = datetime.strptime(os.environ.get("DEMO_DATE", "2026-07-13"), "%Y-%m-%d").date()
SERVICE_LAUNCH = date(2026, 2, 1)
EARLY_ADOPTER_EXPONENT = 2.2

FULL_MONTHS = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
PARTIAL_MONTH = f"{DEMO_DATE.year:04d}-{DEMO_DATE.month:02d}"
MONTHS = FULL_MONTHS + ([PARTIAL_MONTH] if PARTIAL_MONTH not in FULL_MONTHS else [])

PERSONA_LIMIT = int(os.environ["PERSONA_LIMIT"]) if os.environ.get("PERSONA_LIMIT") else None
EXPECTED_PERSONA_COUNT = PERSONA_LIMIT if PERSONA_LIMIT is not None else 2000

LEDGER_COLUMNS = [
    "날짜", "시간", "타입", "대분류", "소분류", "내용", "금액", "화폐", "결제수단", "메모",
    "persona_id", "transaction_id", "cashflow_bucket", "account_ref", "api_ref",
    "income_type", "rule_id",
]

BASE_RESPONSE = {"rsp_code": "00000", "rsp_msg": "SUCCESS"}

PAY_SERVICES = [
    {"service": "카카오페이", "method": "카카오페이 간편결제", "org_code": "06000001"},
    {"service": "네이버페이", "method": "네이버페이 간편결제", "org_code": "06000002"},
    {"service": "토스페이", "method": "토스 간편결제", "org_code": "06000003"},
]

CARD_NAMES = [
    "토스뱅크 체크카드", "하나 원더 체크카드", "프렌즈 체크카드", "어피치 스윗 체크카드",
    "KB 청춘대로 체크카드", "신한 Deep Dream 체크",
]

BANK_PRODUCTS = ["토스뱅크 통장", "하나핀크 생활통장", "NH주거래우대통장", "KB Star 청춘통장", "카카오뱅크 입출금통장"]

INVEST_BROKERS = ["한국투자증권 종합계좌", "신한투자증권 종합계좌", "미래에셋증권 CMA", "토스증권 계좌"]

REGION_OPTIONS = [
    "서울 마포구", "서울 관악구", "서울 성동구", "경기 성남시", "인천 부평구",
    "부산 해운대구", "대구 중구", "대전 서구", "광주 동구",
]

RISK_LABELS = ["원금보전형", "안정추구형", "중립형", "성장추구형", "공격투자형"]

MERCHANTS_FALLBACK = {
    ("식비", "한식"): ["김밥천국 홍대점", "담소소사골순대", "두끼 노량진역점", "한솥도시락 신촌점"],
    ("식비", "배달"): ["주식회사 우아한형제들", "쿠팡이츠", "요기요", "배민스토어"],
    ("카페/간식", "커피/음료"): ["스타벅스 합정점", "메가MGC커피", "컴포즈커피", "이디야커피"],
    ("카페/간식", "디저트/떡"): ["파리바게뜨", "배스킨라빈스", "던킨", "노티드"],
}


# --------------------------------------------------------------------------
# assets 로딩 (merchant_pool / memo_bank) — write_social 등은 v3 스코프 밖(L3)이라 미로딩
# --------------------------------------------------------------------------
def _load_json_asset(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def load_merchant_pool() -> dict[str, list[dict[str, Any]]]:
    data = _load_json_asset(ASSETS_DIR / "merchant_pool.json")
    by_cat: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for m in data["merchants"]:
        by_cat[m["category_l2"]].append(m)
    return by_cat


def load_memo_bank() -> dict[str, dict[str, Any]]:
    data = _load_json_asset(ASSETS_DIR / "memo_bank.json")
    return data["categories"]


MERCHANT_POOL = load_merchant_pool()
MEMO_BANK = load_memo_bank()

MERCHANT_ZIPF_EXPONENT = 0.0


def _weighted_pick(rng: random.Random, candidates: list[dict[str, Any]]) -> str:
    weights = [1.0 / max(1, m["zipf_rank_hint"]) ** MERCHANT_ZIPF_EXPONENT for m in candidates]
    total = sum(weights)
    mark = rng.uniform(0, total)
    upto = 0.0
    for m, w in zip(candidates, weights):
        upto += w
        if upto >= mark:
            return m["name"]
    return candidates[-1]["name"]


def pick_merchant(rng: random.Random, cat: str, sub: str, region: str) -> str:
    key = f"{cat} > {sub}"
    pool = MERCHANT_POOL.get(key)
    if not pool:
        fallback = MERCHANTS_FALLBACK.get((cat, sub))
        return rng.choice(fallback) if fallback else f"{sub}"
    candidates = [m for m in pool if m["region_scope"] in (region, "전국")]
    if not candidates:
        candidates = pool
    return _weighted_pick(rng, candidates)


def pick_merchant_any(rng: random.Random, cat: str, sub: str) -> str:
    key = f"{cat} > {sub}"
    pool = MERCHANT_POOL.get(key)
    if not pool:
        fallback = MERCHANTS_FALLBACK.get((cat, sub))
        return rng.choice(fallback) if fallback else f"{sub}"
    return _weighted_pick(rng, pool)


def pick_merchant_national(rng: random.Random, cat: str, sub: str, channel: str | None = None) -> str:
    key = f"{cat} > {sub}"
    pool = MERCHANT_POOL.get(key, [])
    candidates = [m for m in pool if m["region_scope"] == "전국" and (channel is None or m["channel"] == channel)]
    if not candidates:
        candidates = [m for m in pool if m["region_scope"] == "전국"] or pool
    if not candidates:
        fallback = MERCHANTS_FALLBACK.get((cat, sub))
        return rng.choice(fallback) if fallback else f"{sub}"
    return _weighted_pick(rng, candidates)


def pick_memo(rng: random.Random, cat: str, sub: str, archetype: str) -> str | None:
    entry = MEMO_BANK.get(f"{cat} > {sub}")
    if not entry:
        return None
    if rng.random() >= entry["fill_rate_hint"]:
        return None
    candidates = [m for m in entry["memos"] if archetype in m["archetypes"] or "전체" in m["archetypes"]]
    if not candidates:
        candidates = entry["memos"]
    return rng.choice(candidates)["text"]


# --------------------------------------------------------------------------
# 날짜/시간/rng 헬퍼
# --------------------------------------------------------------------------
def rng_for(*parts: Any) -> random.Random:
    h = hashlib.sha256(("|".join(map(str, parts)) + f"|{SEED}").encode("utf-8")).hexdigest()
    return random.Random(int(h[:16], 16))


def clean_filename(value: str) -> str:
    safe = value.replace("/", "_").replace("\\", "_").replace(" ", "_")
    for ch in '()[]{}:;,"\'':
        safe = safe.replace(ch, "")
    return safe


def ymd(d: date) -> str:
    return d.strftime("%Y%m%d")


def ymd_dash(d: date) -> str:
    return d.strftime("%Y-%m-%d")


def hm(t: time) -> str:
    return t.strftime("%H:%M")


def dtime(d: date, t: time) -> str:
    return d.strftime("%Y%m%d") + t.strftime("%H%M%S")


def month_parts(month: str) -> tuple[int, int]:
    y, m = month.split("-")
    return int(y), int(m)


def days_in_month(month: str) -> int:
    y, m = month_parts(month)
    return calendar.monthrange(y, m)[1]


def effective_days_in_month(month: str) -> int:
    """7월 부분월(SPEC §3-6)은 DEMO_DATE까지만 유효 — 그 외 달은 실제 일수."""
    if month == PARTIAL_MONTH:
        return max(1, min(days_in_month(month), DEMO_DATE.day))
    return days_in_month(month)


def should_emit_this_month(month: str, day: int) -> bool:
    """고정 스케줄(급여일/월세일/저축일 등)이 부분월 컷오프 이후면 '아직 발생 안 함'으로 스킵."""
    if month != PARTIAL_MONTH:
        return True
    return day <= DEMO_DATE.day


def clamp_day(month: str, day: int) -> int:
    return max(1, min(day, effective_days_in_month(month)))


def rand_date(rng: random.Random, month: str, start_day: int = 1, end_day: int | None = None, weekend_bias: float = 0.0) -> date:
    year, mon = month_parts(month)
    cap = effective_days_in_month(month)
    if end_day is None:
        end_day = cap
    end_day = min(end_day, cap)
    start_day = max(1, min(start_day, end_day))
    while True:
        d = date(year, mon, rng.randint(start_day, end_day))
        if d.weekday() >= 5 and rng.random() < weekend_bias:
            return d
        if rng.random() > weekend_bias / 2:
            return d


def rand_time(rng: random.Random, category: str = "normal") -> time:
    if category in {"식비", "카페/간식"}:
        hour = rng.choice([8, 9, 11, 12, 13, 18, 19, 20, 21])
    elif category == "교통":
        hour = rng.choice([7, 8, 9, 18, 19, 22, 23])
    elif category == "온라인쇼핑":
        hour = rng.choice([10, 12, 20, 21, 22, 23])
    else:
        hour = rng.randint(9, 23)
    return time(hour, rng.randint(0, 59), rng.randint(0, 59))


def choose_weighted(rng: random.Random, weights: dict[str, int | float]) -> str:
    total = sum(weights.values())
    mark = rng.uniform(0, total)
    upto = 0.0
    for key, weight in weights.items():
        upto += weight
        if upto >= mark:
            return key
    return next(reversed(weights))


def choose_weighted_pair(rng: random.Random, pair_weights: dict[tuple[str, str], float]) -> tuple[str, str]:
    total = sum(pair_weights.values())
    mark = rng.uniform(0, total)
    upto = 0.0
    for pair, weight in pair_weights.items():
        upto += weight
        if upto >= mark:
            return pair
    return next(reversed(pair_weights))


def weighted_choice_index(rng: random.Random, weights: list[float]) -> int:
    total = sum(weights)
    if total <= 0:
        return rng.randrange(len(weights))
    mark = rng.uniform(0, total)
    upto = 0.0
    for i, w in enumerate(weights):
        upto += w
        if upto >= mark:
            return i
    return len(weights) - 1


def sample_joined_at(rng: random.Random) -> date:
    span_days = max(1, (DEMO_DATE - SERVICE_LAUNCH).days)
    frac = rng.random() ** EARLY_ADOPTER_EXPONENT
    offset = int(frac * span_days)
    return SERVICE_LAUNCH + timedelta(days=offset)


# --------------------------------------------------------------------------
# SPEC §3-1: cohort dense 분위수 캘리브레이션 (zero_pct 판정 → 양수부 역CDF)
# --------------------------------------------------------------------------
CALIBRATED_PAIRS_V3: dict[tuple[str, str], dict[str, Any]] = {
    ("교통", "택시"): {"column": "교통_택시이용금액", "style": "variable", "count_range": (1, 14)},
    ("교통", "대중교통"): {"column": "교통_버스지하철이용금액", "style": "variable", "count_range": (8, 40)},
    ("온라인쇼핑", "인터넷쇼핑"): {"column": "쇼핑_온라인_이용금액", "style": "variable", "count_range": (2, 10)},
    ("생활", "마트"): {"column": "쇼핑_마트_이용금액", "style": "variable", "count_range": (1, 8)},
    ("생활", "편의점"): {"column": "쇼핑_편의점_이용금액", "style": "variable", "count_range": (2, 15)},
    ("문화/여가", "공연/영화"): {"column": "여유_공연이용금액", "style": "variable", "count_range": (0, 4)},
    ("여행/숙박", "숙박"): {"column": "여유_숙박이용금액", "style": "variable", "count_range": (0, 2), "region_mode": "any"},
    ("의료/건강", "약국"): {"column": "이용금액_의료", "style": "variable", "count_range": (0, 5)},
    ("생활", "통신"): {"column": "납부_통신비이용금액", "style": "fixed", "clip": (20_000, 150_000)},
    ("금융", "보험"): {"column": "납부_보험료이용금액", "style": "fixed", "clip": (15_000, 200_000)},
    ("생활", "서비스구독"): {"column": "RP금액_B0M", "style": "fixed", "clip": (4_900, 120_000)},
    ("주거", "월세/관리비"): {"column": "납부_관리비이용금액", "style": "supplement", "clip": (0, 300_000)},
}

FOOD_SPLIT_SOURCE_COLUMN = "이용금액_요식"
BASE_FOOD_SHARES = {"한식": 0.55, "카페": 0.20, "배달": 0.18, "디저트": 0.07}
FOOD_LABEL_TO_PAIR = {
    "한식": ("식비", "한식"),
    "카페": ("카페/간식", "커피/음료"),
    "배달": ("식비", "배달"),
    "디저트": ("카페/간식", "디저트/떡"),
}
FOOD_LABEL_COUNT_RANGE = {"한식": (8, 25), "카페": (4, 20), "배달": (2, 12), "디저트": (1, 8)}
# ★가정(SPEC §3-2/§8): 생활태그별 ±조정(합은 재정규화). 근거 없는 개인화이므로 폭을 작게 유지.
LIFESTYLE_FOOD_ADJUST = {
    "카페선호": {"카페": 0.10, "한식": -0.06, "배달": -0.04},
    "배달선호": {"배달": 0.10, "한식": -0.07, "디저트": -0.03},
    "자취요리": {"한식": 0.08, "배달": -0.08},
    "무지출챌린지": {"디저트": -0.03, "카페": -0.05, "한식": 0.08},
    "가성비": {"디저트": -0.02, "카페": -0.03, "한식": 0.05},
}


def _load_dense_index() -> dict[tuple[str, str], dict[str, Any]]:
    dense = pd.read_parquet(DENSE_QUANTILES_PATH)
    summary = pd.read_parquet(AMOUNT_QUANTILES_PATH).set_index(["cohort", "column"])
    needed_cols = {cfg["column"] for cfg in CALIBRATED_PAIRS_V3.values()} | {FOOD_SPLIT_SOURCE_COLUMN}
    dense = dense[dense["column"].isin(needed_cols)]
    index: dict[tuple[str, str], dict[str, Any]] = {}
    for (cohort, column), grp in dense.groupby(["cohort", "column"]):
        zero_pct = float(summary.loc[(cohort, column), "zero_pct"])
        p99 = float(summary.loc[(cohort, column), "p99"])
        pos = grp[grp["value"] > 0].sort_values("value")
        pos_vals = pos["value"].to_numpy(dtype=float)
        n = len(pos_vals)
        pos_q = (np.arange(n) + 0.5) / n if n else np.array([], dtype=float)
        index[(cohort, column)] = {"zero_pct": zero_pct, "p99": p99, "pos_q": pos_q, "pos_vals": pos_vals}
    return index


DENSE_INDEX = _load_dense_index()


def sample_dense_amount(rng: random.Random, cohort: str, column: str) -> float:
    spec = DENSE_INDEX[(cohort, column)]
    if len(spec["pos_vals"]) == 0 or rng.random() < spec["zero_pct"]:
        return 0.0
    u = rng.random()
    value = float(np.interp(u, spec["pos_q"], spec["pos_vals"]))
    cap = max(spec["p99"] * 1.5, 1000.0)
    return min(max(value, 500.0), cap)


def sample_calibrated_amount_v3(rng: random.Random, cohort: str, pair: tuple[str, str]) -> float:
    cfg = CALIBRATED_PAIRS_V3[pair]
    value = sample_dense_amount(rng, cohort, cfg["column"])
    if cfg.get("style") != "variable" and value > 0:
        lo, hi = cfg.get("clip", (0, value))
        value = min(max(value, lo), hi)
    return value


def sample_food_split(rng: random.Random, cohort: str, lifestyle_tags: list[str]) -> dict[str, float]:
    total = sample_dense_amount(rng, cohort, FOOD_SPLIT_SOURCE_COLUMN)
    if total <= 0:
        return {}
    shares = dict(BASE_FOOD_SHARES)
    for tag, adj in LIFESTYLE_FOOD_ADJUST.items():
        if tag in lifestyle_tags:
            for k, v in adj.items():
                shares[k] = shares.get(k, 0.0) + v
    shares = {k: max(0.02, v) for k, v in shares.items()}
    s = sum(shares.values())
    shares = {k: v / s for k, v in shares.items()}
    return {k: total * v for k, v in shares.items()}


# --------------------------------------------------------------------------
# SPEC §3-4: price_table.csv 실시세 기반 투자 유니버스
# --------------------------------------------------------------------------
ETF_TICKERS = {"069500.KS", "133690.KS", "229200.KS", "360750.KS", "QQQ", "SPY", "VOO", "SCHD"}
CRYPTO_TICKERS = {"BTC-USD", "ETH-USD"}
FX_TICKER = "KRW=X"


def _load_ticker_meta() -> dict[str, dict[str, Any]]:
    df = pd.read_csv(PRICE_TABLE_PATH)
    meta: dict[str, dict[str, Any]] = {}
    for ticker, grp in df.groupby("ticker"):
        row = grp.iloc[0]
        meta[ticker] = {"name_kr": row["name_kr"], "market": row["market"], "currency": row["currency"]}
    return meta


def _load_price_index() -> dict[tuple[str, str], list[tuple[str, float]]]:
    df = pd.read_csv(PRICE_TABLE_PATH)
    idx: dict[tuple[str, str], list[tuple[str, float]]] = {}
    for (ticker, interval), grp in df.groupby(["ticker", "interval"]):
        grp = grp.sort_values("date")
        idx[(ticker, interval)] = list(zip(grp["date"].tolist(), grp["close"].tolist()))
    return idx


TICKER_META = _load_ticker_meta()
PRICE_INDEX = _load_price_index()


def get_month_close(ticker: str, month: str, interval: str = "1mo") -> float | None:
    series = PRICE_INDEX.get((ticker, interval), [])
    if not series:
        return None
    target = f"{month}-01"
    for dt, close in series:
        if dt == target:
            return float(close)
    candidates = [c for dt, c in series if dt.startswith(month)]
    if candidates:
        return float(candidates[-1])
    return float(series[-1][1])


def eligible_tickers(risk_score: int) -> list[str]:
    if risk_score <= 1:
        return ["069500.KS", "QQQ", "VOO", "SCHD"]
    if risk_score == 2:
        return ["069500.KS", "QQQ", "VOO", "SCHD", "133690.KS", "005930.KS", "035420.KS"]
    if risk_score == 3:
        return ["069500.KS", "133690.KS", "360750.KS", "SCHD", "QQQ", "005930.KS", "035420.KS", "AAPL", "MSFT"]
    if risk_score == 4:
        return [
            "005930.KS", "035420.KS", "035720.KS", "000660.KS", "AAPL", "MSFT",
            "NVDA", "GOOGL", "133690.KS", "229200.KS",
        ]
    return [
        "005930.KS", "035720.KS", "000660.KS", "373220.KS", "NVDA", "TSLA",
        "PLTR", "BTC-USD", "ETH-USD", "229200.KS",
    ]


# --------------------------------------------------------------------------
# SPEC §3-3: bank_products_curated.csv (은행수신상품.csv 큐레이션 결과) 로딩
# --------------------------------------------------------------------------
def _load_bank_products_curated() -> list[dict[str, Any]]:
    df = pd.read_csv(BANK_PRODUCTS_CURATED_PATH, encoding="utf-8-sig")
    return df.to_dict("records")


BANK_PRODUCTS_CURATED = _load_bank_products_curated()
HANA_BIAS_PIDS = {f"P{i:04d}" for i in range(2, 14)}  # P0002~P0013 (SPEC §5 쇼케이스 친구그룹)
HOUSING_GOALS = {"내집마련 준비", "내집마련", "청약 당첨", "목돈 만들기", "전세보증금"}


# --------------------------------------------------------------------------
# SPEC §2: 아키타입 7종 (2,000명 = 20대 1,600 + 30대 초반 400)
# --------------------------------------------------------------------------
ARCHETYPES_V3: list[dict[str, Any]] = [
    {
        "name": "대학생/알바", "count": 480, "age": (19, 24), "cohort": "20s",
        "income_kind": "composite", "allowance_range": (300_000, 700_000),
        "parttime_range": (300_000, 900_000), "parttime_prob": 0.85,
        "spend_ratio": (0.70, 1.05), "saving_rate": (0.02, 0.15), "invest_rate": (0.01, 0.06),
        "invest_participation": 0.50, "risk": (1, 3), "rows": (10, 22), "dependent_prob": 0.03,
        "income_regularity": "불규칙",
        "jobs": ["대학생", "대학생(휴학)", "대학생/편의점 아르바이트", "대학생/카페 아르바이트"],
        "households": ["부모동거", "쉐어하우스", "1인가구"],
        "goals": ["여행자금", "등록금 완충", "자취 독립 자금", "비상금"],
        "lifestyle": ["가성비", "캠퍼스생활", "간편결제선호", "카페선호", "배달선호", "무지출챌린지"],
        "money_worries": ["용돈 부족", "등록금/생활비 부담", "저축 습관 없음", "과소비 걱정"],
    },
    {
        "name": "취준·지원", "count": 240, "age": (23, 29), "cohort": "20s",
        "income_kind": "composite", "allowance_range": (200_000, 600_000),
        "parttime_range": (200_000, 700_000), "parttime_prob": 0.45,
        "spend_ratio": (0.75, 1.15), "saving_rate": (0.0, 0.10), "invest_rate": (0.0, 0.04),
        "invest_participation": 0.40, "risk": (1, 2), "rows": (8, 18), "dependent_prob": 0.05,
        "income_regularity": "불규칙",
        "jobs": ["취업준비생", "국비교육 수강생", "고시/공무원 준비생"],
        "households": ["부모동거", "1인가구", "고시원"],
        "goals": ["취업준비비 마련", "자격증 시험비", "비상금"],
        "lifestyle": ["절약", "가성비", "스터디카페", "무지출챌린지", "배달선호"],
        "money_worries": ["불확실한 미래", "생활비 부족", "시험/자격증 비용 부담"],
    },
    {
        "name": "사회초년생", "count": 480, "age": (24, 29), "cohort": "20s",
        "income_kind": "lognormal", "income_median": 2_750_000, "income_sigma": 0.28,
        "p_main": 0.87, "p_high": 0.08, "p_low": 0.05, "income_low_range": (400_000, 1_200_000),
        "pareto_alpha": 2.6, "pareto_mult": 1.7,
        "spend_ratio": (0.50, 0.82), "saving_rate": (0.10, 0.32), "invest_rate": (0.05, 0.20),
        "invest_participation": 0.90, "risk": (2, 4), "rows": (12, 26), "dependent_prob": 0.06,
        "income_regularity": "정기",
        "jobs": ["주니어 마케터", "신입 개발자", "영업관리 사원", "디자이너", "은행원"],
        "households": ["1인가구", "부모동거", "쉐어하우스"],
        "goals": ["독립자금", "비상금", "첫 투자", "여행"],
        "lifestyle": ["출퇴근", "구독다수", "카페선호", "자취요리", "점심외식"],
        "money_worries": ["월세/생활비 부담", "저축 습관 만들기", "투자 시작 고민"],
    },
    {
        "name": "20대 후반 직장인", "count": 240, "age": (27, 29), "cohort": "20s",
        "income_kind": "lognormal", "income_median": 3_150_000, "income_sigma": 0.25,
        "p_main": 0.88, "p_high": 0.08, "p_low": 0.04, "income_low_range": (1_200_000, 2_000_000),
        "pareto_alpha": 2.6, "pareto_mult": 1.7,
        "spend_ratio": (0.48, 0.78), "saving_rate": (0.15, 0.38), "invest_rate": (0.08, 0.25),
        "invest_participation": 0.93, "risk": (2, 4), "rows": (12, 28), "dependent_prob": 0.08,
        "income_regularity": "정기",
        "jobs": ["대기업 사무직", "선임 개발자", "브랜드 매니저", "데이터 분석가"],
        "households": ["1인가구", "신혼/동거", "부모동거"],
        "goals": ["내집마련 준비", "결혼자금", "여행", "커리어전환"],
        "lifestyle": ["도심생활", "모바일뱅킹", "카페선호", "외식", "자기관리"],
        "money_worries": ["내집마련 부담", "결혼자금 마련", "투자 리밸런싱"],
    },
    {
        "name": "프리랜서/크리에이터", "count": 160, "age": (22, 29), "cohort": "20s",
        "income_kind": "lognormal", "income_median": 2_200_000, "income_sigma": 0.45,
        "p_main": 0.75, "p_high": 0.15, "p_low": 0.10, "income_low_range": (300_000, 1_200_000),
        "pareto_alpha": 2.2, "pareto_mult": 2.0,
        "spend_ratio": (0.42, 0.90), "saving_rate": (0.05, 0.25), "invest_rate": (0.03, 0.20),
        "invest_participation": 0.70, "risk": (2, 4), "rows": (10, 24), "dependent_prob": 0.07,
        "income_regularity": "불규칙",
        "jobs": ["프리랜서 디자이너", "프리랜서 개발자", "1인 크리에이터", "강사"],
        "households": ["1인가구", "쉐어하우스", "부모동거"],
        "goals": ["수입 안정화 자금", "세금 준비", "장비구매", "비상금"],
        "lifestyle": ["불규칙수입", "카페선호", "배달선호", "자기계발", "무지출챌린지"],
        "money_worries": ["수입 변동성", "세금 신고 부담", "건강보험/연금 자비부담"],
    },
    {
        "name": "30대 초반 직장인", "count": 280, "age": (30, 34), "cohort": "30s",
        "income_kind": "lognormal", "income_median": 3_230_000, "income_sigma": 0.30,
        "p_main": 0.86, "p_high": 0.09, "p_low": 0.05, "income_low_range": (1_500_000, 2_200_000),
        "pareto_alpha": 2.5, "pareto_mult": 1.8,
        "spend_ratio": (0.45, 0.75), "saving_rate": (0.18, 0.40), "invest_rate": (0.08, 0.28),
        "invest_participation": 0.92, "risk": (2, 4), "rows": (14, 30), "dependent_prob": 0.18,
        "income_regularity": "정기",
        "jobs": ["대리/과장급 사무직", "시니어 개발자", "팀 리드", "공무원"],
        "households": ["1인가구", "신혼/동거", "부모동거"],
        "goals": ["내집마련", "결혼자금", "자녀 준비 자금", "은퇴자금 마련"],
        "lifestyle": ["도심생활", "외식", "자취요리", "자기계발", "가족부양"],
        "money_worries": ["주거비 부담", "결혼/육아 준비", "노후 대비"],
    },
    {
        "name": "30대 초반 절약·청약형", "count": 120, "age": (30, 34), "cohort": "30s",
        "income_kind": "lognormal", "income_median": 3_100_000, "income_sigma": 0.25,
        "p_main": 0.88, "p_high": 0.06, "p_low": 0.06, "income_low_range": (1_500_000, 2_200_000),
        "pareto_alpha": 2.5, "pareto_mult": 1.6,
        "spend_ratio": (0.28, 0.52), "saving_rate": (0.35, 0.58), "invest_rate": (0.03, 0.15),
        "invest_participation": 0.80, "risk": (1, 3), "rows": (8, 18), "dependent_prob": 0.20,
        "income_regularity": "정기",
        "jobs": ["공공기관 계약직", "회계 담당자", "품질관리 사원", "교직원"],
        "households": ["부모동거", "1인가구", "신혼/동거"],
        "goals": ["청약 당첨", "내집마련", "목돈 만들기"],
        "lifestyle": ["무지출챌린지", "가성비", "자취요리", "청약저축", "도시락"],
        "money_worries": ["청약 가점 관리", "목돈 마련 속도", "금리 변화 대응"],
    },
]
assert sum(a["count"] for a in ARCHETYPES_V3) == 2000

# SPEC §5: P0001은 동일 파이프라인에서 파라미터만 고정(별도 코드패스 금지).
PERSONA_OVERRIDES: dict[str, dict[str, Any]] = {
    "P0001": {
        "age": 21,
        "allowance_range": (500_000, 500_000),
        "parttime_range": (600_000, 800_000),
        "parttime_prob": 1.0,
        "invest_participation": False,
    }
}

RESIDUAL_PAIRS_V3 = [("교육/학습", "학원/강의"), ("뷰티/미용", "화장품"), ("문화/여가", "도서"), ("패션/쇼핑", "패션")]
RESIDUAL_CAT_TO_PAIR = {cat: (cat, sub) for cat, sub in RESIDUAL_PAIRS_V3}
RESIDUAL_CATEGORY_WEIGHTS: dict[str, dict[str, float]] = {
    "대학생/알바": {"교육/학습": 40, "뷰티/미용": 20, "문화/여가": 20, "패션/쇼핑": 20},
    "취준·지원": {"교육/학습": 55, "뷰티/미용": 10, "문화/여가": 15, "패션/쇼핑": 20},
    "사회초년생": {"교육/학습": 15, "뷰티/미용": 30, "문화/여가": 20, "패션/쇼핑": 35},
    "20대 후반 직장인": {"교육/학습": 15, "뷰티/미용": 25, "문화/여가": 25, "패션/쇼핑": 35},
    "프리랜서/크리에이터": {"교육/학습": 35, "뷰티/미용": 15, "문화/여가": 25, "패션/쇼핑": 25},
    "30대 초반 직장인": {"교육/학습": 15, "뷰티/미용": 20, "문화/여가": 30, "패션/쇼핑": 35},
    "30대 초반 절약·청약형": {"교육/학습": 15, "뷰티/미용": 15, "문화/여가": 30, "패션/쇼핑": 40},
}
RESIDUAL_WEIGHTS_BY_ARCHETYPE_V3 = {
    arch_name: {RESIDUAL_CAT_TO_PAIR[cat]: w for cat, w in weights.items()}
    for arch_name, weights in RESIDUAL_CATEGORY_WEIGHTS.items()
}
RESIDUAL_BASE_RANGES = {
    "교육/학습": (12_000, 180_000),
    "뷰티/미용": (8_000, 80_000),
    "문화/여가": (7_000, 65_000),
    "패션/쇼핑": (12_000, 150_000),
}


def amount_for_category(rng: random.Random, category: str, archetype: str, income: int) -> int:
    lo, hi = RESIDUAL_BASE_RANGES.get(category, (5_000, 50_000))
    if income < 1_000_000:
        hi = int(hi * 0.6)
    elif income < 2_000_000:
        hi = int(hi * 0.8)
    if archetype == "30대 초반 절약·청약형":
        hi = int(hi * 0.75)
    hi = max(hi, lo + 500)
    amount = int(rng.triangular(lo, hi, lo + (hi - lo) * 0.3))
    return int(round(amount / 100) * 100)


def sample_income_lognorm_pareto(rng: random.Random, arch: dict[str, Any]) -> int:
    u = rng.random()
    if u < arch["p_low"]:
        lo, hi = arch["income_low_range"]
        val = rng.uniform(lo, hi)
    elif u < arch["p_low"] + arch["p_high"]:
        base = arch["income_median"] * arch.get("pareto_mult", 1.6)
        alpha = arch.get("pareto_alpha", 2.5)
        val = base * (1 + rng.paretovariate(alpha) * 0.3)
        val = min(val, arch["income_median"] * 4.5)
    else:
        mu = math.log(arch["income_median"])
        sigma = arch["income_sigma"]
        val = rng.lognormvariate(mu, sigma)
    return int(round(val / 10_000) * 10_000)


def band_income(income: int) -> str:
    if income < 1_500_000:
        return "150만원 미만"
    if income < 2_500_000:
        return "150~250만원"
    if income < 3_500_000:
        return "250~350만원"
    if income < 5_000_000:
        return "350~500만원"
    if income < 7_000_000:
        return "500~700만원"
    return "700만원 이상"


def persona_distribution() -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for arch in ARCHETYPES_V3:
        items.extend([arch] * arch["count"])
    assert len(items) == 2000
    if PERSONA_LIMIT is not None:
        return items[:PERSONA_LIMIT]
    return items


# --------------------------------------------------------------------------
# 데이터 구조
# --------------------------------------------------------------------------
@dataclass
class Account:
    kind: str
    account_id: str
    name: str
    display_name: str
    balance: float
    opening_balance: float = 0.0


@dataclass
class Card:
    card_id: str
    card_name: str
    card_num: str


@dataclass
class PersonaBundle:
    profile: dict[str, Any]
    accounts: dict[str, Account]
    cards: list[Card]
    ledger_rows: list[dict[str, Any]] = field(default_factory=list)
    bank_trans: dict[str, list[dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    card_approved: dict[str, list[dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    card_purchase: dict[str, list[dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    efinance_trans: dict[str, list[dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    efinance_wallet_trans: dict[str, list[dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    invest_trans: list[dict[str, Any]] = field(default_factory=list)
    portfolio: list[dict[str, Any]] = field(default_factory=list)
    fixed_schedule: dict[str, Any] | None = None
    savings_meta: dict[str, Any] | None = None
    income_day_cache: int | None = None
    monthly_balance: dict[str, dict[str, float]] = field(default_factory=lambda: defaultdict(dict))
    calibration_samples: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))
    holdings: dict[str, dict[str, Any]] = field(default_factory=dict)


ACCOUNT_KEYS_ALL = ["main", "savings", "housing", "wallet_kakao", "wallet_naver", "invest"]


def account_keys(bundle: PersonaBundle) -> list[str]:
    return [k for k in ACCOUNT_KEYS_ALL if k in bundle.accounts]


def build_profile(idx: int, arch: dict[str, Any]) -> dict[str, Any]:
    pid = f"P{idx:04d}"
    rng = rng_for(pid, "profile")
    override = PERSONA_OVERRIDES.get(pid, {})
    age = override.get("age", rng.randint(*arch["age"]))
    cohort = arch["cohort"]

    income_components = None
    if arch["income_kind"] == "composite":
        allowance_range = override.get("allowance_range", arch["allowance_range"])
        parttime_range = override.get("parttime_range", arch["parttime_range"])
        parttime_prob = override.get("parttime_prob", arch["parttime_prob"])
        income_components = {
            "allowance_range": allowance_range,
            "parttime_range": parttime_range,
            "parttime_prob": parttime_prob,
        }
        allowance_mid = sum(allowance_range) / 2
        parttime_mid = sum(parttime_range) / 2 * parttime_prob
        income = int(round((allowance_mid + parttime_mid) / 10_000) * 10_000)
    else:
        income = sample_income_lognorm_pareto(rng, arch)

    spend_ratio = round(rng.uniform(*arch["spend_ratio"]), 3)
    saving_rate = round(rng.uniform(*arch["saving_rate"]), 3)
    invest_rate = round(rng.uniform(*arch["invest_rate"]), 3)
    risk_score = rng.randint(*arch["risk"])
    household = rng.choice(arch["households"])
    household_size = {
        "부모동거": rng.choice([3, 4]), "쉐어하우스": rng.choice([2, 3]), "1인가구": 1,
        "신혼/동거": 2, "고시원": 1,
    }[household]
    job = rng.choice(arch["jobs"])
    goal = rng.choice(arch["goals"])
    lifestyle = sorted(set(rng.sample(arch["lifestyle"], k=min(len(arch["lifestyle"]), 2))))
    money_worry = rng.choice(arch["money_worries"])
    dependents = "있음" if rng.random() < arch.get("dependent_prob", 0.08) else "없음"
    invest_participation = override.get("invest_participation")
    if invest_participation is None:
        invest_participation = rng.random() < arch["invest_participation"]
    region = rng.choice(REGION_OPTIONS)
    target_rows = max(4, rng.randint(*arch["rows"]))
    joined_at = DEMO_DATE if pid == "P0001" else sample_joined_at(rng)

    return {
        "persona_id": pid,
        "synthetic_name": f"가상청년 {pid}",
        "age": age,
        "birth_year": 2026 - age,
        "archetype": arch["name"],
        "cohort": cohort,
        "job": job,
        "region": region,
        "monthly_income_krw": income,
        "income_band": band_income(income),
        "income_regularity": arch["income_regularity"],
        "income_components": income_components,
        "target_monthly_spend_krw": int(round(income * spend_ratio / 10_000) * 10_000),
        "target_saving_rate": saving_rate,
        "target_investment_rate": invest_rate if invest_participation else 0.0,
        "invest_participation": bool(invest_participation),
        "risk_score": risk_score,
        "risk_attitude": RISK_LABELS[risk_score - 1],
        "household_type": household,
        "household_size": household_size,
        "lifestyle_tags": lifestyle,
        "financial_goal": goal,
        "money_worry": money_worry,
        "dependents": dependents,
        "target_ledger_rows": target_rows,
        "joined_at": ymd_dash(joined_at),
        "data_month": MONTHS[-1],
        "data_range": f"{MONTHS[0]}~{MONTHS[-1]}",
        "demo_date": ymd_dash(DEMO_DATE),
        "is_synthetic": True,
    }


def build_savings_meta(profile: dict[str, Any]) -> dict[str, Any]:
    pid = profile["persona_id"]
    rng = rng_for(pid, "savings_product")
    hana_bias = pid in HANA_BIAS_PIDS

    savings_pool = [r for r in BANK_PRODUCTS_CURATED if r["product_type"] in ("적금", "파킹")]
    weights = []
    for r in savings_pool:
        w = max(float(r["curation_score"]), 0.1)
        if hana_bias and r["bank"] == "하나은행":
            w *= 6.0
        weights.append(w)
    primary = savings_pool[weighted_choice_index(rng, weights)]

    housing_pool = [r for r in BANK_PRODUCTS_CURATED if r["product_type"] == "청약"]
    housing_weights = []
    for r in housing_pool:
        w = max(float(r["curation_score"]), 0.1)
        if profile["financial_goal"] in HOUSING_GOALS:
            w *= 2.5
        if hana_bias and r["bank"] == "하나은행":
            w *= 3.0
        housing_weights.append(w)
    housing = housing_pool[weighted_choice_index(rng, housing_weights)] if housing_pool else None

    schedule_type = rng.choice(["다음날", "특정일", "주간"])
    fixed_day = rng.choice([3, 10, 15, 20, 25, 28])
    weekday = rng.choice([0, 1, 2, 3, 4])
    early_terminate = rng.random() < 0.05
    terminate_month_idx = rng.randint(2, len(MONTHS) - 1) if (early_terminate and len(MONTHS) > 2) else None

    return {
        "primary": primary,
        "housing_product": housing,
        "schedule_type": schedule_type,
        "fixed_day": fixed_day,
        "weekday": weekday,
        "terminate_month_idx": terminate_month_idx,
        "terminated": False,
        "months_active": 0,
    }


def opening_balance_heuristics(profile: dict[str, Any], rng: random.Random) -> dict[str, float]:
    income = profile["monthly_income_krw"]
    saving_rate = profile["target_saving_rate"]
    invest_rate = profile["target_investment_rate"] or 0.02
    return {
        "main": income * rng.uniform(0.35, 0.95),
        "savings": max(50_000.0, income * saving_rate * rng.uniform(2.0, 9.0)),
        "housing": income * saving_rate * rng.uniform(0.5, 4.0) if profile["financial_goal"] in HOUSING_GOALS else income * saving_rate * rng.uniform(0.0, 1.5),
        "wallet_kakao": rng.uniform(5_000, 120_000),
        "wallet_naver": rng.uniform(2_000, 90_000),
        "invest": max(0.0, income * invest_rate * rng.uniform(0.5, 5.0)),
    }


def make_accounts(profile: dict[str, Any]) -> tuple[dict[str, Account], list[Card], dict[str, Any]]:
    pid = profile["persona_id"]
    rng = rng_for(pid, "accounts")
    main_name = rng.choice(BANK_PRODUCTS)
    opening = opening_balance_heuristics(profile, rng)
    savings_meta = build_savings_meta(profile)
    savings_name = f"{savings_meta['primary']['bank']} {savings_meta['primary']['product_name']}"
    housing_name = (
        f"{savings_meta['housing_product']['bank']} {savings_meta['housing_product']['product_name']}"
        if savings_meta["housing_product"] is not None else "주택청약종합저축"
    )
    accounts = {
        "main": Account("bank", f"{pid}-BANK-MAIN", "main", main_name, opening["main"], opening["main"]),
        "savings": Account("bank", f"{pid}-BANK-SAVE", "savings", savings_name, opening["savings"], opening["savings"]),
        "housing": Account("bank", f"{pid}-BANK-HOUSING", "housing", housing_name, opening["housing"], opening["housing"]),
        "wallet_kakao": Account("wallet", f"{pid}-WALLET-KAKAO", "wallet_kakao", "카카오페이 머니", opening["wallet_kakao"], opening["wallet_kakao"]),
        "wallet_naver": Account("wallet", f"{pid}-WALLET-NAVER", "wallet_naver", "네이버페이 머니", opening["wallet_naver"], opening["wallet_naver"]),
    }
    if profile["invest_participation"]:
        accounts["invest"] = Account(
            "invest", f"{pid}-INV-001", "invest", rng.choice(INVEST_BROKERS), opening["invest"], opening["invest"]
        )
    card_count = 1 if profile["monthly_income_krw"] < 1_700_000 else rng.choice([1, 2, 2, 3])
    chosen_names = rng.sample(CARD_NAMES, k=card_count)
    cards = [
        Card(
            card_id=f"{pid}-CARD-{i + 1:02d}",
            card_name=name,
            card_num=f"9{rng.randint(1000, 9999)}-****-****-{rng.randint(1000, 9999)}",
        )
        for i, name in enumerate(chosen_names)
    ]
    return accounts, cards, savings_meta


def new_bundle(idx: int, arch: dict[str, Any]) -> PersonaBundle:
    profile = build_profile(idx, arch)
    accounts, cards, savings_meta = make_accounts(profile)
    bundle = PersonaBundle(profile=profile, accounts=accounts, cards=cards)
    bundle.savings_meta = savings_meta
    return bundle


def add_ledger_row(
    bundle: PersonaBundle,
    d: date,
    t: time,
    typ: str,
    category: str,
    subcategory: str,
    content: str,
    amount: float,
    payment: str,
    memo: str | None,
    bucket: str,
    account_ref: str,
    api_ref: str,
    income_type: str,
    rule_id: str,
) -> dict[str, Any]:
    txid = f"{bundle.profile['persona_id']}-T{len(bundle.ledger_rows) + 1:04d}"
    row = {
        "날짜": ymd_dash(d),
        "시간": hm(t),
        "타입": typ,
        "대분류": category,
        "소분류": subcategory,
        "내용": content,
        "금액": int(round(amount)),
        "화폐": "KRW",
        "결제수단": payment,
        "메모": memo,
        "persona_id": bundle.profile["persona_id"],
        "transaction_id": txid,
        "cashflow_bucket": bucket,
        "account_ref": account_ref,
        "api_ref": api_ref,
        "income_type": income_type,
        "rule_id": rule_id,
    }
    bundle.ledger_rows.append(row)
    return row


def fake_regno(pid: str, seed_value: str) -> str:
    h = int(hashlib.md5(f"{pid}:{seed_value}:{SEED}".encode("utf-8")).hexdigest()[:9], 16)
    return f"{100 + h % 800}-{10 + (h // 7) % 80}-{10000 + (h // 13) % 80000}"


def bank_file_name(account: Account) -> str:
    return f"bank/은행-004-{clean_filename(account.display_name)}_{clean_filename(account.account_id)}.json"


def card_file_name(card: Card, kind: str) -> str:
    code = "008" if kind == "approved" else "014"
    title = "승인내역" if kind == "approved" else "매입정보"
    return f"card/카드-{code}-{clean_filename(card.card_name)}_{title}.json"


def efinance_file_name(service: str) -> str:
    return f"efinance/전금-103-{clean_filename(service)}.json"


def wallet_file_name(wallet: Account) -> str:
    return f"efinance/전금-004-{clean_filename(wallet.display_name)}.json"


def invest_file_name(account: Account) -> str:
    return f"invest/금투-003-{clean_filename(account.display_name)}.json"


def add_bank_trans(bundle: PersonaBundle, account_key: str, d: date, t: time, amount: float, trans_class: str, memo: str, txid: str | None = None) -> str:
    account = bundle.accounts[account_key]
    account.balance += amount
    trans_no = txid or f"B{bundle.profile['persona_id']}{len(bundle.bank_trans[account.account_id]) + 1:05d}"
    bundle.bank_trans[account.account_id].append(
        {
            "trans_dtime": dtime(d, t),
            "trans_no": trans_no,
            "trans_type": "03" if amount >= 0 else "02",
            "trans_class": trans_class,
            "currency_code": "KRW",
            "trans_amt": float(amount),
            "balance_amt": round(account.balance, 3),
            "paid_in_cnt": None,
            "trans_memo": memo,
        }
    )
    return f"{bank_file_name(account)}#{trans_no}"


def add_card_trans(bundle: PersonaBundle, card: Card, d: date, t: time, merchant: str, amount_abs: float, txid: str) -> str:
    approved_num = f"A{bundle.profile['persona_id']}{len(bundle.card_approved[card.card_id]) + 1:06d}"
    regno = fake_regno(bundle.profile["persona_id"], merchant)
    approved = {
        "approved_num": approved_num,
        "approved_dtime": dtime(d, t),
        "status": "01",
        "pay_type": "01",
        "trans_dtime": None,
        "merchant_name": merchant,
        "merchant_regno": regno,
        "approved_amt": float(amount_abs),
        "modified_amt": None,
        "total_install_cnt": None,
        "transaction_id": txid,
    }
    days_this_month = calendar.monthrange(d.year, d.month)[1]
    purchase = {
        "approved_num": approved_num,
        "merchant_name": merchant,
        "merchant_regno": regno,
        "purchase_dtime": dtime(d + timedelta(days=min(2, max(0, days_this_month - d.day))), t),
        "purchase_amt": float(amount_abs),
        "transaction_id": txid,
    }
    bundle.card_approved[card.card_id].append(approved)
    bundle.card_purchase[card.card_id].append(purchase)
    return f"{card_file_name(card, 'approved')}#{approved_num};{card_file_name(card, 'purchase')}#{approved_num}"


def add_efinance_trans(
    bundle: PersonaBundle,
    service: dict[str, str],
    d: date,
    t: time,
    merchant: str,
    amount_abs: float,
    title: str,
    category: str,
    txid: str,
    wallet_key: str | None = None,
) -> str:
    trans_num = f"E{bundle.profile['persona_id']}{service['service'][:1]}{len(bundle.efinance_trans[service['service']]) + 1:05d}"
    regno = fake_regno(bundle.profile["persona_id"], merchant)
    item = {
        "trans_type": "6101",
        "trans_num": trans_num,
        "trans_dtime": dtime(d, t),
        "trans_no": f"{len(bundle.efinance_trans[service['service']]) + 1:04d}",
        "currency_code": "KRW",
        "trans_amt": float(amount_abs),
        "trans_org_code": service["org_code"],
        "pay_type": "01",
        "pay_id": f"{bundle.profile['persona_id']}-{service['service']}-PAY",
        "approved_num": f"EP{bundle.profile['persona_id']}{len(bundle.efinance_trans[service['service']]) + 1:05d}",
        "card_name": None,
        "total_install_cnt": None,
        "trans_memo": "간편결제",
        "merchant_name": merchant,
        "merchant_regno": regno,
        "trans_title": title,
        "trans_category": category,
        "pay_method": "01",
        "transaction_id": txid,
    }
    bundle.efinance_trans[service["service"]].append(item)
    refs = [f"{efinance_file_name(service['service'])}#{trans_num}"]
    if wallet_key:
        wallet = bundle.accounts[wallet_key]
        wallet.balance -= amount_abs
        wallet_trans_no = f"W{bundle.profile['persona_id']}{len(bundle.efinance_wallet_trans[wallet.account_id]) + 1:05d}"
        bundle.efinance_wallet_trans[wallet.account_id].append(
            {
                "trans_type": "04",
                "trans_num": trans_num,
                "trans_dtime": dtime(d, t),
                "trans_no": wallet_trans_no,
                "currency_code": "KRW",
                "trans_amt": float(-amount_abs),
                "trans_org_code": service["org_code"],
                "trans_memo": "머니 결제",
                "merchant_name": merchant,
                "trans_title": title,
                "trans_category": category,
            }
        )
        refs.append(f"{wallet_file_name(wallet)}#{wallet_trans_no}")
    return ";".join(refs)


def _card_by_id(bundle: PersonaBundle, card_id: str | None) -> Card | None:
    if not card_id:
        return None
    for c in bundle.cards:
        if c.card_id == card_id:
            return c
    return None


def _record_spend_payment(bundle: PersonaBundle, rng: random.Random, d: date, t: time, cat: str, sub: str, merchant: str, amount: float) -> tuple[str, str, str]:
    placeholder_txid = f"{bundle.profile['persona_id']}-T{len(bundle.ledger_rows) + 1:04d}"
    payment_choice = rng.random()
    if payment_choice < 0.52 and bundle.cards:
        card = rng.choice(bundle.cards)
        api_ref = add_card_trans(bundle, card, d, t, merchant, amount, placeholder_txid)
        payment = card.card_name
        account_ref = card.card_id
    elif payment_choice < 0.82:
        service = rng.choice(PAY_SERVICES)
        wallet_key = None
        if rng.random() < 0.30:
            wallet_key = "wallet_kakao" if service["service"] == "카카오페이" else ("wallet_naver" if service["service"] == "네이버페이" else None)
        api_ref = add_efinance_trans(bundle, service, d, t, merchant, amount, f"{sub} 결제", cat, placeholder_txid, wallet_key)
        payment = service["method"]
        account_ref = f"{bundle.profile['persona_id']}-{service['service']}"
    else:
        api_ref = add_bank_trans(bundle, "main", d, t, -amount, "계좌출금", merchant)
        payment = bundle.accounts["main"].display_name
        account_ref = bundle.accounts["main"].account_id
    return payment, account_ref, api_ref


# --------------------------------------------------------------------------
# SPEC §3-5: 소득 생성 (income_type 태깅, '월급' 하드코딩 금지)
# --------------------------------------------------------------------------
def generate_income_regular(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    pid = profile["persona_id"]
    schedule_rng = rng_for(pid, "income_schedule")
    employer = pick_merchant_national(schedule_rng, "근로소득", "급여/용역")
    pay_day = schedule_rng.choice([24, 25, 26, 28])
    bundle.income_day_cache = pay_day
    if not should_emit_this_month(month, pay_day):
        return
    month_rng = rng_for(pid, month, "income")
    income = profile["monthly_income_krw"]
    d = date(*month_parts(month), clamp_day(month, pay_day))
    t = time(month_rng.randint(8, 10), month_rng.randint(0, 59), month_rng.randint(0, 59))
    api_ref = add_bank_trans(bundle, "main", d, t, income, "급여이체", employer, f"PAY{pid}{month.replace('-', '')}")
    add_ledger_row(
        bundle, d, t, "수입", "근로소득", "월급", employer, income, bundle.accounts["main"].display_name,
        pick_memo(month_rng, "근로소득", "급여", profile["archetype"]), "소득", bundle.accounts["main"].account_id,
        api_ref, "월급", "income:월급",
    )
    if month_rng.random() < 0.08:
        bonus = int(round(income * month_rng.uniform(0.3, 1.0) / 10_000) * 10_000)
        bonus_day = min(pay_day + 1, effective_days_in_month(month))
        if bonus > 0 and should_emit_this_month(month, bonus_day):
            d2 = date(*month_parts(month), clamp_day(month, bonus_day))
            t2 = time(month_rng.randint(8, 18), month_rng.randint(0, 59), month_rng.randint(0, 59))
            api_ref2 = add_bank_trans(bundle, "main", d2, t2, bonus, "상여금", employer)
            add_ledger_row(
                bundle, d2, t2, "수입", "근로소득", "상여금", employer, bonus, bundle.accounts["main"].display_name,
                None, "소득", bundle.accounts["main"].account_id, api_ref2, "상여금", "income:상여금",
            )


def generate_income_student(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    pid = profile["persona_id"]
    comp = profile["income_components"]
    schedule_rng = rng_for(pid, "income_schedule")
    allowance_day = schedule_rng.randint(1, 8)
    has_parttime_roll = schedule_rng.random() < comp["parttime_prob"]
    parttime_days = sorted(schedule_rng.sample(range(10, 28), k=schedule_rng.choice([1, 2])))
    bundle.income_day_cache = allowance_day

    month_rng = rng_for(pid, month, "income")
    alo, ahi = comp["allowance_range"]
    if should_emit_this_month(month, allowance_day):
        allowance_amt = int(round(month_rng.uniform(alo, ahi) / 10_000) * 10_000)
        d = date(*month_parts(month), clamp_day(month, allowance_day))
        t = time(month_rng.randint(9, 21), month_rng.randint(0, 59), month_rng.randint(0, 59))
        content = month_rng.choice(["부모님 용돈", "보호자 용돈이체", "가족 지원금"])
        api_ref = add_bank_trans(bundle, "main", d, t, allowance_amt, "소득입금", content)
        add_ledger_row(
            bundle, d, t, "수입", "기타수입", "용돈", content, allowance_amt, bundle.accounts["main"].display_name,
            pick_memo(month_rng, "기타수입", "급여/용역", profile["archetype"]), "소득", bundle.accounts["main"].account_id,
            api_ref, "용돈", "income:용돈",
        )

    if has_parttime_roll:
        plo, phi = comp["parttime_range"]
        for day in parttime_days:
            if not should_emit_this_month(month, day):
                continue
            amt = int(round(month_rng.uniform(plo, phi) / len(parttime_days) / 10_000) * 10_000)
            if amt <= 0:
                continue
            d = date(*month_parts(month), clamp_day(month, day))
            t = time(month_rng.randint(9, 22), month_rng.randint(0, 59), month_rng.randint(0, 59))
            content = pick_merchant_national(month_rng, "근로소득", "급여/용역")
            api_ref = add_bank_trans(bundle, "main", d, t, amt, "소득입금", content)
            add_ledger_row(
                bundle, d, t, "수입", "근로소득", "알바비", content, amt, bundle.accounts["main"].display_name,
                pick_memo(month_rng, "근로소득", "급여/용역", profile["archetype"]), "소득", bundle.accounts["main"].account_id,
                api_ref, "알바비", "income:알바비",
            )


def generate_income_jobseeker(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    pid = profile["persona_id"]
    comp = profile["income_components"]
    schedule_rng = rng_for(pid, "income_schedule")
    support_day = schedule_rng.randint(1, 10)
    has_parttime = schedule_rng.random() < 0.45
    parttime_days = sorted(schedule_rng.sample(range(10, 28), k=schedule_rng.choice([1, 2])))
    bundle.income_day_cache = support_day

    month_rng = rng_for(pid, month, "income")
    lo, hi = comp["allowance_range"]
    if month_rng.random() < 0.85 and should_emit_this_month(month, support_day):
        amt = int(round(month_rng.uniform(lo, hi) / 10_000) * 10_000)
        d = date(*month_parts(month), clamp_day(month, support_day))
        t = time(month_rng.randint(9, 21), month_rng.randint(0, 59), month_rng.randint(0, 59))
        income_type = month_rng.choice(["이월지원", "용돈"])
        content = month_rng.choice(["부모님 용돈", "가족 지원금", "이월 지원금"])
        api_ref = add_bank_trans(bundle, "main", d, t, amt, "소득입금", content)
        add_ledger_row(
            bundle, d, t, "수입", "기타수입", income_type, content, amt, bundle.accounts["main"].display_name,
            pick_memo(month_rng, "기타수입", "급여/용역", profile["archetype"]), "소득", bundle.accounts["main"].account_id,
            api_ref, income_type, f"income:{income_type}",
        )
    if has_parttime:
        plo, phi = comp["parttime_range"]
        for day in parttime_days:
            if not should_emit_this_month(month, day):
                continue
            amt = int(round(month_rng.uniform(plo, phi) / len(parttime_days) / 10_000) * 10_000)
            if amt <= 0:
                continue
            d = date(*month_parts(month), clamp_day(month, day))
            t = time(month_rng.randint(9, 22), month_rng.randint(0, 59), month_rng.randint(0, 59))
            content = pick_merchant_national(month_rng, "근로소득", "급여/용역")
            api_ref = add_bank_trans(bundle, "main", d, t, amt, "소득입금", content)
            add_ledger_row(
                bundle, d, t, "수입", "근로소득", "알바비", content, amt, bundle.accounts["main"].display_name,
                pick_memo(month_rng, "근로소득", "급여/용역", profile["archetype"]), "소득", bundle.accounts["main"].account_id,
                api_ref, "알바비", "income:알바비",
            )


def generate_income_freelancer(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    pid = profile["persona_id"]
    schedule_rng = rng_for(pid, "income_schedule")
    base_days = sorted(schedule_rng.sample(range(3, 28), k=schedule_rng.choice([2, 3, 4])))
    bundle.income_day_cache = base_days[0]
    month_rng = rng_for(pid, month, "income")
    target = profile["monthly_income_krw"]
    jitter = month_rng.lognormvariate(0, 0.35)
    month_total = max(300_000, int(round(target * jitter / 10_000) * 10_000))
    remaining = month_total
    n = len(base_days)
    for i, day in enumerate(base_days):
        if not should_emit_this_month(month, day):
            continue
        if i == n - 1:
            amt = remaining
        else:
            share = month_rng.uniform(0.15, 0.45)
            amt = max(50_000, int(round(month_total * share / 10_000) * 10_000))
            amt = min(amt, remaining - 50_000) if remaining > 100_000 else remaining
        remaining -= amt
        if amt <= 0:
            continue
        d = date(*month_parts(month), clamp_day(month, day))
        t = time(month_rng.randint(9, 20), month_rng.randint(0, 59), month_rng.randint(0, 59))
        income_type = month_rng.choice(["용역비", "프로젝트비", "강의료"])
        content = pick_merchant_national(month_rng, "기타수입", "급여/용역")
        api_ref = add_bank_trans(bundle, "main", d, t, amt, "소득입금", content)
        add_ledger_row(
            bundle, d, t, "수입", "기타수입", income_type, content, amt, bundle.accounts["main"].display_name,
            pick_memo(month_rng, "기타수입", "급여/용역", profile["archetype"]), "소득", bundle.accounts["main"].account_id,
            api_ref, income_type, f"income:{income_type}",
        )


def generate_cashback_income(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    month_rng = rng_for(profile["persona_id"], month, "cashback")
    count = month_rng.randint(0, 4)
    for _ in range(count):
        d = rand_date(month_rng, month, 1, weekend_bias=0.1)
        t = rand_time(month_rng)
        amt = month_rng.randint(20, 900)
        source = pick_merchant_national(month_rng, "금융수입", "캐시백")
        api_ref = add_bank_trans(bundle, "main", d, t, amt, "캐시백", source)
        add_ledger_row(
            bundle, d, t, "수입", "금융수입", "캐시백", source, amt, bundle.accounts["main"].display_name,
            None, "소득", bundle.accounts["main"].account_id, api_ref, "캐시백", "income:캐시백",
        )


def generate_income(bundle: PersonaBundle, month: str) -> None:
    arch = bundle.profile["archetype"]
    if arch == "대학생/알바":
        generate_income_student(bundle, month)
    elif arch == "취준·지원":
        generate_income_jobseeker(bundle, month)
    elif arch == "프리랜서/크리에이터":
        generate_income_freelancer(bundle, month)
    else:
        generate_income_regular(bundle, month)
    generate_cashback_income(bundle, month)


# --------------------------------------------------------------------------
# 고정비 (월세/관리비/통신/보험/구독) — cohort dense 캘리브레이션 + 부분월 컷오프
# --------------------------------------------------------------------------
def get_fixed_schedule(bundle: PersonaBundle) -> dict[str, Any]:
    if bundle.fixed_schedule is not None:
        return bundle.fixed_schedule
    profile = bundle.profile
    rng = rng_for(profile["persona_id"], "fixed_schedule")
    income = profile["monthly_income_krw"]
    household = profile["household_type"]
    cohort = profile["cohort"]
    archetype = profile["archetype"]

    if household == "1인가구":
        rent = int(round(rng.uniform(0.16, 0.28) * income / 10_000) * 10_000)
        rent = max(330_000, min(1_250_000, rent))
    elif household == "신혼/동거":
        rent = int(round(rng.uniform(0.10, 0.20) * income / 10_000) * 10_000)
        rent = max(250_000, min(950_000, rent))
    elif household == "쉐어하우스":
        rent = int(round(rng.uniform(0.12, 0.20) * income / 10_000) * 10_000)
        rent = max(230_000, min(650_000, rent))
    elif household == "고시원":
        rent = rng.choice([250_000, 280_000, 320_000, 380_000])
    else:  # 부모동거
        rent = rng.choice([0, 50_000, 100_000, 150_000, 200_000])
    maintenance_fee = int(round(sample_calibrated_amount_v3(rng, cohort, ("주거", "월세/관리비")) / 100) * 100)

    comm_amount = int(round(sample_calibrated_amount_v3(rng, cohort, ("생활", "통신")) / 1000) * 1000)
    comm = {
        "merchant": pick_merchant(rng, "생활", "통신", profile["region"]),
        "amount": max(20_000, comm_amount),
        "day": rng.randint(5, 25),
        "card_id": rng.choice(bundle.cards).card_id if bundle.cards and rng.random() < 0.45 else None,
    }

    subs: list[dict[str, Any]] = []
    n_subs = 2 if archetype in {"20대 후반 직장인", "30대 초반 직장인"} else 1
    for _ in range(n_subs):
        amt = int(round(sample_calibrated_amount_v3(rng, cohort, ("생활", "서비스구독")) / 100) * 100)
        subs.append(
            {
                "merchant": pick_merchant_national(rng, "생활", "서비스구독", channel="구독"),
                "amount": max(4_900, amt),
                "day": rng.randint(5, 25),
                "card_id": rng.choice(bundle.cards).card_id if bundle.cards and rng.random() < 0.6 else None,
            }
        )

    insurance = None
    if profile["age"] >= 27 or income >= 3_000_000:
        ins_amount = int(round(sample_calibrated_amount_v3(rng, cohort, ("금융", "보험")) / 100) * 100)
        insurance = {
            "merchant": pick_merchant_national(rng, "금융", "보험"),
            "amount": max(15_000, ins_amount),
            "day": rng.randint(5, 25),
            "card_id": rng.choice(bundle.cards).card_id if bundle.cards and rng.random() < 0.45 else None,
        }

    schedule = {
        "rent": rent,
        "maintenance_fee": maintenance_fee,
        "rent_day": rng.choice([1, 2, 25]),
        "rent_merchant": pick_merchant(rng, "주거", "월세/관리비", profile["region"]) if (rent + maintenance_fee) else None,
        "comm": comm,
        "subscriptions": subs,
        "insurance": insurance,
    }
    bundle.fixed_schedule = schedule
    return schedule


def generate_fixed_outflows(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    schedule = get_fixed_schedule(bundle)
    time_rng = rng_for(profile["persona_id"], month, "fixed_time")
    total_housing = schedule["rent"] + schedule["maintenance_fee"]
    if total_housing and should_emit_this_month(month, schedule["rent_day"]):
        d = date(*month_parts(month), clamp_day(month, schedule["rent_day"]))
        t = time(9, time_rng.randint(0, 59), time_rng.randint(0, 59))
        content = schedule["rent_merchant"] or "주거비 자동이체"
        api_ref = add_bank_trans(bundle, "main", d, t, -total_housing, "자동이체", content)
        add_ledger_row(
            bundle, d, t, "지출", "주거", "월세/관리비", content, -total_housing, bundle.accounts["main"].display_name,
            pick_memo(time_rng, "주거", "월세/관리비", profile["archetype"]), "소비", bundle.accounts["main"].account_id,
            api_ref, "", "fixed:월세관리비",
        )

    fixed_lines = [("생활", "통신", schedule["comm"], "통신")]
    fixed_lines += [("생활", "서비스구독", s, "구독") for s in schedule["subscriptions"]]
    if schedule["insurance"]:
        fixed_lines.append(("금융", "보험", schedule["insurance"], "보험"))

    for cat, sub, item, rule_label in fixed_lines:
        if not should_emit_this_month(month, item["day"]):
            continue
        d = date(*month_parts(month), clamp_day(month, item["day"]))
        t = time(time_rng.randint(8, 21), time_rng.randint(0, 59), time_rng.randint(0, 59))
        amt = item["amount"]
        merchant = item["merchant"]
        card = _card_by_id(bundle, item["card_id"])
        memo = pick_memo(time_rng, cat, sub, profile["archetype"])
        if card:
            placeholder_txid = f"{profile['persona_id']}-T{len(bundle.ledger_rows) + 1:04d}"
            api_ref = add_card_trans(bundle, card, d, t, merchant, amt, placeholder_txid)
            payment = card.card_name
            account_ref = card.card_id
        else:
            api_ref = add_bank_trans(bundle, "main", d, t, -amt, "자동이체", merchant)
            payment = bundle.accounts["main"].display_name
            account_ref = bundle.accounts["main"].account_id
        add_ledger_row(bundle, d, t, "지출", cat, sub, merchant, -amt, payment, memo, "소비", account_ref, api_ref, "", f"fixed:{rule_label}")


# --------------------------------------------------------------------------
# SPEC §3-3: 저축 — 실명 상품 가입, 자동저축 스케줄 3유형, 중도해지 ~5%
# --------------------------------------------------------------------------
def _one_savings_transfer(bundle: PersonaBundle, month: str, rng: random.Random, account_key: str, day: int, amount: float, product_name: str, rule_label: str) -> None:
    if amount <= 0 or not should_emit_this_month(month, day):
        return
    d = date(*month_parts(month), clamp_day(month, day))
    t = time(rng.randint(8, 20), rng.randint(0, 59), rng.randint(0, 59))
    main_ref = add_bank_trans(bundle, "main", d, t, -amount, "내계좌이체", product_name)
    target_ref = add_bank_trans(bundle, account_key, d, t, amount, "내계좌이체", product_name)
    add_ledger_row(
        bundle, d, t, "이체", "저축", "예적금/청약", product_name, -amount, bundle.accounts["main"].display_name,
        pick_memo(rng, "저축", "예적금/청약", bundle.profile["archetype"]), "저축",
        f"{bundle.accounts['main'].account_id}->{bundle.accounts[account_key].account_id}",
        f"{main_ref};{target_ref}", "", f"savings:{rule_label}",
    )


def _emit_savings_transfer(bundle: PersonaBundle, month: str, rng: random.Random, account_key: str, amount: float, product_name: str, schedule_type: str, meta: dict[str, Any], rule_label: str, fixed_day_override: int | None = None) -> None:
    if amount <= 0:
        return
    if schedule_type == "주간" and rule_label == "정기":
        weekday = meta["weekday"]
        cap = effective_days_in_month(month)
        days = [dnum for dnum in range(1, cap + 1) if date(*month_parts(month), dnum).weekday() == weekday]
        if not days:
            return
        per = amount // len(days)
        for i, dnum in enumerate(days):
            amt_i = amount - per * (len(days) - 1) if i == len(days) - 1 else per
            _one_savings_transfer(bundle, month, rng, account_key, dnum, amt_i, product_name, rule_label)
        return
    if schedule_type == "다음날" and rule_label == "정기":
        base_day = bundle.income_day_cache or 25
        day = min(base_day + 1, days_in_month(month))
    else:
        day = fixed_day_override or meta["fixed_day"]
    _one_savings_transfer(bundle, month, rng, account_key, day, amount, product_name, rule_label)


def generate_savings(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    meta = bundle.savings_meta
    income = profile["monthly_income_krw"]
    total_saving = max(30_000, int(round(income * profile["target_saving_rate"] / 10_000) * 10_000))
    month_idx = MONTHS.index(month)
    rng = rng_for(profile["persona_id"], month, "savings")

    if meta["terminate_month_idx"] is not None and month_idx == meta["terminate_month_idx"] and not meta["terminated"]:
        balance = bundle.accounts["savings"].balance
        if balance > 0 and should_emit_this_month(month, meta["fixed_day"]):
            d = date(*month_parts(month), clamp_day(month, meta["fixed_day"]))
            t = time(rng.randint(9, 18), rng.randint(0, 59), rng.randint(0, 59))
            product_name = bundle.accounts["savings"].display_name
            save_ref = add_bank_trans(bundle, "savings", d, t, -balance, "내계좌이체", f"{product_name} 중도해지")
            main_ref = add_bank_trans(bundle, "main", d, t, balance, "내계좌이체", f"{product_name} 중도해지")
            add_ledger_row(
                bundle, d, t, "이체", "저축", "예적금/청약", f"{product_name} 중도해지", balance,
                bundle.accounts["main"].display_name, "중도해지로 원금 회수", "저축",
                f"{bundle.accounts['savings'].account_id}->{bundle.accounts['main'].account_id}",
                f"{save_ref};{main_ref}", "", "savings:중도해지",
            )
            meta["terminated"] = True

    if not meta["terminated"]:
        primary_amt = int(round(total_saving * 0.65 / 10_000) * 10_000)
        if profile["financial_goal"] in HOUSING_GOALS:
            housing_amt = int(round(total_saving * 0.20 / 10_000) * 10_000)
        else:
            housing_amt = int(round(total_saving * 0.05 / 10_000) * 10_000)
        emergency_amt = max(0, total_saving - primary_amt - housing_amt)

        _emit_savings_transfer(bundle, month, rng, "savings", primary_amt, bundle.accounts["savings"].display_name, meta["schedule_type"], meta, "정기")
        if housing_amt > 0:
            _emit_savings_transfer(bundle, month, rng, "housing", housing_amt, bundle.accounts["housing"].display_name, "특정일", meta, "청약", fixed_day_override=25)
        if emergency_amt > 0:
            _emit_savings_transfer(bundle, month, rng, "savings", emergency_amt, "비상금 이체", "특정일", meta, "비상금", fixed_day_override=28)
        meta["months_active"] += 1


# --------------------------------------------------------------------------
# SPEC §3-4: 투자 — 실시세 DCA, 위험성향→포트폴리오, 미참여자는 계좌 자체 없음
# --------------------------------------------------------------------------
def generate_investments(bundle: PersonaBundle, month: str) -> None:
    if "invest" not in bundle.accounts:
        return
    profile = bundle.profile
    rng = rng_for(profile["persona_id"], month, "invest")
    income = profile["monthly_income_krw"]
    risk = profile["risk_score"]
    budget = int(round(max(30_000, income * profile["target_investment_rate"]) / 10_000) * 10_000)
    pool = eligible_tickers(risk)
    k = 1 + (1 if risk >= 3 else 0) + (1 if budget > 600_000 else 0)
    k = min(k, len(pool))
    picks = rng.sample(pool, k=max(1, k))
    fx = get_month_close(FX_TICKER, month) or 1400.0
    last_day = effective_days_in_month(month)
    remaining = budget
    for i, ticker in enumerate(picks):
        meta_t = TICKER_META[ticker]
        price_native = get_month_close(ticker, month)
        if price_native is None or price_native <= 0:
            continue
        price_krw = price_native * fx if meta_t["currency"] == "USD" else price_native
        alloc = remaining / (len(picks) - i)
        is_fractional = meta_t["currency"] == "USD" or ticker in CRYPTO_TICKERS
        if is_fractional:
            qty = round(alloc / price_krw, 6) if price_krw > 0 else 0.0
            gross = qty * price_krw
        else:
            qty = max(1, int(alloc // price_krw)) if price_krw > 0 else 0
            gross = qty * price_krw
        if qty <= 0 or gross <= 0:
            continue
        commission = max(100, int(gross * 0.00015))
        settle = gross + commission
        day = rng.randint(1, max(1, min(18, last_day)))
        d = date(*month_parts(month), day)
        t = time(rng.randint(9, 15), rng.randint(0, 59), rng.randint(0, 59))
        trans_no = f"STK{profile['persona_id']}{month.replace('-', '')}{len(bundle.invest_trans) + 1:04d}"
        is_etf = ticker in ETF_TICKERS
        is_crypto = ticker in CRYPTO_TICKERS
        invest_item = {
            "prod_name": meta_t["name_kr"],
            "prod_code": ticker,
            "trans_dtime": dtime(d, t),
            "Bod": "매수",
            "trans_no": trans_no,
            "trans_type": "101",
            "trans_type_detail": "현금매수",
            "trans_num": float(qty),
            "trans_unit": "좌" if is_etf else "주",
            "base_amt": float(price_native),
            "fx_rate": float(fx) if meta_t["currency"] == "USD" else 1.0,
            "trans_amt": float(gross),
            "settle_amt": float(settle),
            "balance_amt": round(bundle.accounts["invest"].balance + settle, 3),
            "currency_code": meta_t["currency"],
            "trans_memo": f"{meta_t['name_kr']} 매수",
            "ex_code": "001" if meta_t["currency"] == "KRW" else ("003" if is_crypto else "002"),
        }
        bundle.invest_trans.append(invest_item)
        main_ref = add_bank_trans(bundle, "main", d, t, -settle, "증권이체", f"{meta_t['name_kr']} 매수")
        api_ref = f"{main_ref};{invest_file_name(bundle.accounts['invest'])}#{trans_no}"
        sub_label = "가상자산" if is_crypto else ("해외주식/ETF" if meta_t["currency"] == "USD" else "국내주식/ETF")
        add_ledger_row(
            bundle, d, t, "이체", "투자", sub_label, f"{meta_t['name_kr']} {qty}{'좌' if is_etf else '주'} 매수",
            -settle, bundle.accounts["main"].display_name, None, "투자",
            f"{bundle.accounts['main'].account_id}->{bundle.accounts['invest'].account_id}", api_ref, "", "invest:dca",
        )
        holding = bundle.holdings.setdefault(
            ticker, {"ticker": ticker, "shares": 0.0, "purchase_amt": 0.0}
        )
        holding["shares"] += qty
        holding["purchase_amt"] += gross
        remaining -= settle
        if remaining <= 0:
            break

    if risk >= 4 and bundle.holdings and rng.random() < 0.12 and last_day >= 1:
        ticker = rng.choice(list(bundle.holdings.keys()))
        holding = bundle.holdings[ticker]
        if holding["shares"] >= 2:
            meta_t = TICKER_META[ticker]
            price_native = get_month_close(ticker, month) or 0.0
            price_krw = price_native * fx if meta_t["currency"] == "USD" else price_native
            if price_krw > 0:
                sell_shares = max(1, holding["shares"] * rng.uniform(0.15, 0.35))
                if ticker not in CRYPTO_TICKERS and ticker not in ETF_TICKERS and meta_t["currency"] == "KRW":
                    sell_shares = max(1, int(sell_shares))
                gross = sell_shares * price_krw
                settle = gross - max(100, int(gross * 0.00015))
                sell_day = max(1, min(last_day, rng.randint(min(19, last_day), last_day)))
                d = date(*month_parts(month), sell_day)
                t = time(rng.randint(9, 15), rng.randint(0, 59), rng.randint(0, 59))
                trans_no = f"STK{profile['persona_id']}{month.replace('-', '')}{len(bundle.invest_trans) + 1:04d}"
                is_etf = ticker in ETF_TICKERS
                bundle.invest_trans.append(
                    {
                        "prod_name": meta_t["name_kr"], "prod_code": ticker, "trans_dtime": dtime(d, t),
                        "Bod": "매도", "trans_no": trans_no, "trans_type": "201", "trans_type_detail": "현금매도",
                        "trans_num": float(sell_shares), "trans_unit": "좌" if is_etf else "주",
                        "base_amt": float(price_native), "fx_rate": float(fx) if meta_t["currency"] == "USD" else 1.0,
                        "trans_amt": float(gross), "settle_amt": float(settle),
                        "balance_amt": round(bundle.accounts["invest"].balance + settle, 3),
                        "currency_code": meta_t["currency"], "trans_memo": f"{meta_t['name_kr']} 일부 매도", "ex_code": "001",
                    }
                )
                holding["shares"] -= sell_shares
                holding["purchase_amt"] *= max(0.0, holding["shares"]) / (holding["shares"] + sell_shares) if (holding["shares"] + sell_shares) else 1.0
                bank_ref = add_bank_trans(bundle, "main", d, t, settle, "증권입금", f"{meta_t['name_kr']} 매도대금")
                api_ref = f"{bank_ref};{invest_file_name(bundle.accounts['invest'])}#{trans_no}"
                add_ledger_row(
                    bundle, d, t, "이체", "투자", "매도대금", f"{meta_t['name_kr']} {sell_shares:.2f} 매도", settle,
                    bundle.accounts["main"].display_name, None, "투자",
                    f"{bundle.accounts['invest'].account_id}->{bundle.accounts['main'].account_id}", api_ref, "", "invest:sell",
                )


def finalize_portfolio(bundle: PersonaBundle) -> None:
    if "invest" not in bundle.accounts:
        return
    fx = get_month_close(FX_TICKER, MONTHS[-1]) or 1400.0
    for ticker, holding in bundle.holdings.items():
        if holding["shares"] <= 0:
            continue
        meta_t = TICKER_META[ticker]
        price_native = get_month_close(ticker, MONTHS[-1]) or 0.0
        price_krw = price_native * fx if meta_t["currency"] == "USD" else price_native
        eval_amt = holding["shares"] * price_krw
        is_etf = ticker in ETF_TICKERS
        is_crypto = ticker in CRYPTO_TICKERS
        bundle.portfolio.append(
            {
                "prod_type": "201" if is_etf else ("301" if is_crypto else "101"),
                "prod_type_detail": "001",
                "prod_code": ticker,
                "ex_code": "001",
                "prod_name": meta_t["name_kr"],
                "pos_type": "01",
                "credit_type": "00",
                "is_tax_benefits": False,
                "purchase_amt": round(holding["purchase_amt"], 3),
                "holding_num": round(holding["shares"], 6),
                "trans_unit": "좌" if is_etf else "주",
                "eval_amt": round(eval_amt, 3),
                "is_execution": True,
                "currency_code": meta_t["currency"],
            }
        )


# --------------------------------------------------------------------------
# SPEC §3-2(B1): 식비 계열 앵커+분할
# --------------------------------------------------------------------------
def generate_food_spend(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    cohort = profile["cohort"]
    rng = rng_for(profile["persona_id"], month, "food")
    splits = sample_food_split(rng, cohort, profile["lifestyle_tags"])
    for label, budget in splits.items():
        if budget <= 0:
            continue
        cat, sub = FOOD_LABEL_TO_PAIR[label]
        lo, hi = FOOD_LABEL_COUNT_RANGE[label]
        count = max(1, rng.randint(lo, hi))
        shares = [rng.random() + 0.15 for _ in range(count)]
        total_share = sum(shares)
        amounts = [max(500, int(round(budget * s / total_share / 100) * 100)) for s in shares]
        amounts[-1] = max(500, amounts[-1] + (int(budget) - sum(amounts)))
        for amount in amounts:
            merchant = pick_merchant(rng, cat, sub, profile["region"])
            d = rand_date(rng, month, 1, weekend_bias=0.3 if cat == "카페/간식" else 0.15)
            t = rand_time(rng, cat)
            payment, account_ref, api_ref = _record_spend_payment(bundle, rng, d, t, cat, sub, merchant, amount)
            memo = pick_memo(rng, cat, sub, profile["archetype"])
            add_ledger_row(bundle, d, t, "지출", cat, sub, merchant, -amount, payment, memo, "소비", account_ref, api_ref, "", f"calib:요식/{label}")


# --------------------------------------------------------------------------
# 잔여(triangular) + 캘리브레이션 변동 지출(8쌍)
# --------------------------------------------------------------------------
def generate_variable_spend(bundle: PersonaBundle, month: str) -> None:
    profile = bundle.profile
    archetype = profile["archetype"]
    region = profile["region"]
    cohort = profile["cohort"]
    rng = rng_for(profile["persona_id"], month, "spend")
    target_rows = profile["target_ledger_rows"]
    pair_weights = RESIDUAL_WEIGHTS_BY_ARCHETYPE_V3.get(archetype, {})
    month_start_rows = len(bundle.ledger_rows)
    if pair_weights:
        attempts = 0
        while len(bundle.ledger_rows) - month_start_rows < target_rows and attempts < target_rows * 6:
            attempts += 1
            cat, sub = choose_weighted_pair(rng, pair_weights)
            merchant = pick_merchant(rng, cat, sub, region)
            amount = amount_for_category(rng, cat, archetype, profile["monthly_income_krw"])
            d = rand_date(rng, month, 1, weekend_bias=0.3 if cat in {"문화/여가", "패션/쇼핑"} else 0.12)
            t = rand_time(rng, cat)
            payment, account_ref, api_ref = _record_spend_payment(bundle, rng, d, t, cat, sub, merchant, amount)
            memo = pick_memo(rng, cat, sub, archetype)
            add_ledger_row(bundle, d, t, "지출", cat, sub, merchant, -amount, payment, memo, "소비", account_ref, api_ref, "", f"triangular:{sub}")

    for (cat, sub), cfg in CALIBRATED_PAIRS_V3.items():
        if cfg["style"] != "variable":
            continue
        budget_rng = rng_for(profile["persona_id"], month, "budget", cat, sub)
        budget = sample_calibrated_amount_v3(budget_rng, cohort, (cat, sub))
        bundle.calibration_samples[f"{cat} > {sub}"].append(budget)
        if budget <= 0:
            continue
        lo, hi = cfg["count_range"]
        count = budget_rng.randint(lo, hi) if hi > 0 else 0
        count = max(1, count)
        shares = [budget_rng.random() + 0.15 for _ in range(count)]
        total_share = sum(shares)
        amounts = [max(500, int(round(budget * s / total_share / 100) * 100)) for s in shares]
        amounts[-1] = max(500, amounts[-1] + (int(budget) - sum(amounts)))
        for amount in amounts:
            if cfg.get("region_mode") == "any":
                merchant = pick_merchant_any(budget_rng, cat, sub)
            else:
                merchant = pick_merchant(budget_rng, cat, sub, region)
            d = rand_date(budget_rng, month, 1, weekend_bias=0.3 if cat in {"문화/여가", "여행/숙박"} else 0.1)
            t = rand_time(budget_rng, cat)
            payment, account_ref, api_ref = _record_spend_payment(bundle, budget_rng, d, t, cat, sub, merchant, amount)
            memo = pick_memo(budget_rng, cat, sub, archetype)
            add_ledger_row(bundle, d, t, "지출", cat, sub, merchant, -amount, payment, memo, "소비", account_ref, api_ref, "", f"calib:{cat}/{sub}")


# --------------------------------------------------------------------------
# 월말 스냅샷 / 오프닝 잔액 보정 / 페르소나 생성 드라이버
# --------------------------------------------------------------------------
def snapshot_monthly_balances(bundle: PersonaBundle, month: str) -> None:
    for key in account_keys(bundle):
        bundle.monthly_balance[month][key] = bundle.accounts[key].balance


def finalize_opening_balances(bundle: PersonaBundle, buffer: float = 80_000.0) -> None:
    """오프닝 잔액 보정 + balance_amt 재계산.

    add_bank_trans는 거래를 '생성 호출 순서'(수입→고정비→저축→투자→식비→변동소비)로
    쌓으므로 각 항목의 balance_amt는 그 시점까지의 호출-순서 누적합이다. 월 스냅샷
    합계는 순서에 무관하게 정확하지만(교환법칙), 개별 거래를 날짜순으로 재생하면
    호출 순서와 달력 순서가 어긋나 불일치가 생긴다(스모크 테스트에서 발견 — 원본
    v1/v2도 동일한 특성을 가짐). 여기서 bank_trans를 trans_dtime 기준으로 재정렬해
    balance_amt를 진짜 시간순 누적합으로 다시 써서 API JSON을 거래별로도 일관되게
    만든다(전금 지갑 거래는 원본 스키마에 balance_amt 필드가 없어 대상에서 제외).
    """
    for key in account_keys(bundle):
        account = bundle.accounts[key]

        if account.kind == "wallet":
            # 전금 지갑 거래(efinance_wallet_trans)는 원본 스키마에 balance_amt 필드가
            # 없어 재기록 대상은 아니지만, 오프닝 잔액 음수 방지 보정은 동일하게 필요.
            wallet_entries = bundle.efinance_wallet_trans.get(account.account_id, [])
            tx_list = sorted(((e["trans_dtime"], e["trans_amt"]) for e in wallet_entries), key=lambda x: x[0])
            running = account.opening_balance
            min_running = running
            for _, amt in tx_list:
                running += amt
                min_running = min(min_running, running)
            offset = round(-min_running + buffer, 3) if min_running < 0 else 0.0
            if offset:
                account.opening_balance += offset
                for month in MONTHS:
                    if key in bundle.monthly_balance.get(month, {}):
                        bundle.monthly_balance[month][key] += offset
            account.balance = round(account.opening_balance + sum(amt for _, amt in tx_list), 3)
            continue

        entries = bundle.bank_trans.get(account.account_id, [])
        if not entries:
            continue
        indexed = sorted(enumerate(entries), key=lambda pair: (pair[1]["trans_dtime"], pair[0]))

        running = account.opening_balance
        min_running = running
        for _, e in indexed:
            running += e["trans_amt"]
            min_running = min(min_running, running)
        offset = round(-min_running + buffer, 3) if min_running < 0 else 0.0
        if offset:
            account.opening_balance += offset
            for month in MONTHS:
                if key in bundle.monthly_balance.get(month, {}):
                    bundle.monthly_balance[month][key] += offset

        running = account.opening_balance
        for _, e in indexed:
            running += e["trans_amt"]
            e["balance_amt"] = round(running, 3)
        account.balance = round(running, 3)


def generate_persona(idx: int, arch: dict[str, Any]) -> PersonaBundle:
    bundle = new_bundle(idx, arch)
    for month in MONTHS:
        generate_income(bundle, month)
        generate_fixed_outflows(bundle, month)
        generate_savings(bundle, month)
        generate_investments(bundle, month)
        generate_food_spend(bundle, month)
        generate_variable_spend(bundle, month)
        snapshot_monthly_balances(bundle, month)
    finalize_portfolio(bundle)
    finalize_opening_balances(bundle)
    bundle.ledger_rows.sort(key=lambda r: (r["날짜"], r["시간"], r["transaction_id"]), reverse=True)
    return bundle


# --------------------------------------------------------------------------
# write_bundle — 마이데이터 API JSON 직렬화 (원본 계승, xlsx/social은 v3 스코프 밖이라 제외)
# --------------------------------------------------------------------------
def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def response_header(tran_id: str) -> dict[str, Any]:
    return {"x-api-tran-id": tran_id, **BASE_RESPONSE}


def write_bundle(bundle: PersonaBundle) -> dict[str, Any]:
    pid = bundle.profile["persona_id"]
    root = OUTPUT_ROOT / "bundles" / pid
    root.mkdir(parents=True, exist_ok=True)
    write_json(root / "profile.json", bundle.profile)
    ledger_df = pd.DataFrame(bundle.ledger_rows, columns=LEDGER_COLUMNS)
    ledger_df.to_csv(root / "ledger.csv", index=False, encoding="utf-8-sig")

    files: dict[str, dict[str, Any]] = {}
    common = {
        **response_header(f"{pid}-정보제공-공통-002"),
        "is_scheduled": True,
        "fnd_cycle": "1m",
        "add_cycle": "1d",
        "end_date": "20271231",
        "purpose": "FinMate3 v3 합성 MyData 샘플",
        "period": f"{MONTHS[0].replace('-', '')}01-{MONTHS[-1].replace('-', '')}{days_in_month(MONTHS[-1]):02d}",
        "is_consent_trans_memo": True,
        "is_consent_merchant_name_regno": True,
        "is_consent_trans_category": True,
    }
    write_json(root / "api" / "common" / "정보제공-공통-002.json", common)
    files["정보제공-공통-002"] = {"file_name": "api/common/정보제공-공통-002.json"}

    bank_accounts = [bundle.accounts[k] for k in ["main", "savings", "housing"]]
    bank001 = {
        **response_header(f"{pid}-은행-001"),
        "search_timestamp": ymd(DEMO_DATE) + "235900",
        "reg_date": f"{MONTHS[0].replace('-', '')}01",
        "next_page": None,
        "account_cnt": len(bank_accounts),
        "account_list": [
            {
                "account_num": acct.account_id, "is_consent": True, "seqno": None,
                "is_foreign_deposit": False, "prod_name": acct.display_name, "is_minus": False,
                "account_type": "01" if acct.name == "main" else "02", "account_status": "01",
            }
            for acct in bank_accounts
        ],
    }
    write_json(root / "api" / "bank" / "은행-001-계좌_목록_조회.json", bank001)
    files["은행-001"] = {"file_name": "api/bank/은행-001-계좌_목록_조회.json"}
    for acct in bank_accounts:
        data = {
            **response_header(f"{pid}-은행-004-{acct.account_id}"),
            "next_page": None,
            "trans_cnt": len(bundle.bank_trans[acct.account_id]),
            "trans_list": sorted(bundle.bank_trans[acct.account_id], key=lambda x: x["trans_dtime"], reverse=True),
        }
        write_json(root / "api" / bank_file_name(acct), data)
    files["은행-004"] = {"file_name_pattern": "api/bank/은행-004-*.json"}

    card001 = {
        **response_header(f"{pid}-카드-001"),
        "search_timestamp": ymd(DEMO_DATE) + "235900",
        "next_page": None,
        "card_cnt": len(bundle.cards),
        "card_list": [
            {"card_id": c.card_id, "card_num": c.card_num, "is_consent": True, "card_name": c.card_name, "card_member": "1", "card_type": "02"}
            for c in bundle.cards
        ],
    }
    write_json(root / "api" / "card" / "카드-001-카드_목록_조회.json", card001)
    files["카드-001"] = {"file_name": "api/card/카드-001-카드_목록_조회.json"}
    for c in bundle.cards:
        approved = {
            **response_header(f"{pid}-카드-008-{c.card_id}"),
            "next_page": None,
            "approved_cnt": len(bundle.card_approved[c.card_id]),
            "approved_list": sorted(bundle.card_approved[c.card_id], key=lambda x: x["approved_dtime"], reverse=True),
        }
        purchase = {
            **response_header(f"{pid}-카드-014-{c.card_id}"),
            "next_page": None,
            "purchase_cnt": len(bundle.card_purchase[c.card_id]),
            "purchase_list": sorted(bundle.card_purchase[c.card_id], key=lambda x: x["purchase_dtime"], reverse=True),
        }
        write_json(root / "api" / card_file_name(c, "approved"), approved)
        write_json(root / "api" / card_file_name(c, "purchase"), purchase)
    files["카드-008"] = {"file_name_pattern": "api/card/카드-008-*.json"}
    files["카드-014"] = {"file_name_pattern": "api/card/카드-014-*.json"}

    wallets = [bundle.accounts["wallet_kakao"], bundle.accounts["wallet_naver"]]
    efin001 = {
        **response_header(f"{pid}-전금-001"),
        "search_timestamp": ymd(DEMO_DATE) + "235900",
        "next_page": None,
        "account_cnt": len(wallets),
        "account_list": [
            {"account_id": w.account_id, "is_consent": True, "fob_name": w.display_name, "account_type": "01", "account_status": "01"}
            for w in wallets
        ],
    }
    write_json(root / "api" / "efinance" / "전금-001-선불전자지급수단_목록_조회.json", efin001)
    files["전금-001"] = {"file_name": "api/efinance/전금-001-선불전자지급수단_목록_조회.json"}
    for w in wallets:
        data = {
            **response_header(f"{pid}-전금-004-{w.account_id}"),
            "next_page": None,
            "trans_cnt": len(bundle.efinance_wallet_trans[w.account_id]),
            "trans_list": sorted(bundle.efinance_wallet_trans[w.account_id], key=lambda x: x["trans_dtime"], reverse=True),
        }
        write_json(root / "api" / wallet_file_name(w), data)
    files["전금-004"] = {"file_name_pattern": "api/efinance/전금-004-*.json"}
    efin101_accounts = [
        {"account_id": f"{pid}-{svc['service']}", "is_consent": True, "account_type": "01", "account_status": "01", "account_name": svc["service"]}
        for svc in PAY_SERVICES
    ]
    efin101 = {
        **response_header(f"{pid}-전금-101"),
        "search_timestamp": ymd(DEMO_DATE) + "235900",
        "next_page": None,
        "account_cnt": len(efin101_accounts),
        "account_list": efin101_accounts,
    }
    write_json(root / "api" / "efinance" / "전금-101-계정_목록_조회.json", efin101)
    files["전금-101"] = {"file_name": "api/efinance/전금-101-계정_목록_조회.json"}
    for svc in PAY_SERVICES:
        pay_list = [{"pay_org_code": svc["org_code"], "pay_type": "01", "pay_id": f"{pid}-{svc['service']}-PAY", "is_primary": True}]
        efin102 = {**response_header(f"{pid}-전금-102-{svc['service']}"), "search_timestamp": ymd(DEMO_DATE) + "235900", "pay_cnt": len(pay_list), "pay_list": pay_list}
        efin103 = {
            **response_header(f"{pid}-전금-103-{svc['service']}"),
            "next_page": None,
            "trans_cnt": len(bundle.efinance_trans[svc["service"]]),
            "trans_list": sorted(bundle.efinance_trans[svc["service"]], key=lambda x: x["trans_dtime"], reverse=True),
        }
        write_json(root / "api" / "efinance" / f"전금-102-{clean_filename(svc['service'])}.json", efin102)
        write_json(root / "api" / efinance_file_name(svc["service"]), efin103)
    files["전금-102"] = {"file_name_pattern": "api/efinance/전금-102-*.json"}
    files["전금-103"] = {"file_name_pattern": "api/efinance/전금-103-*.json"}

    if "invest" in bundle.accounts:
        invest_acct = bundle.accounts["invest"]
        invest001 = {
            **response_header(f"{pid}-금투-001"),
            "search_timestamp": ymd(DEMO_DATE) + "235900",
            "next_page": None,
            "account_cnt": 1,
            "account_list": [
                {
                    "account_num": invest_acct.account_id, "is_consent": True, "account_name": invest_acct.display_name,
                    "account_type": "01", "issue_date": f"{MONTHS[0].replace('-', '')}15",
                    "is_tax_benefits": any(p["is_tax_benefits"] for p in bundle.portfolio),
                    "is_cma": "CMA" in invest_acct.display_name, "is_stock_trans": True, "is_account_link": True,
                }
            ],
        }
        invest002 = {
            **response_header(f"{pid}-금투-002"),
            "search_timestamp": ymd(DEMO_DATE) + "235900",
            "base_date": ymd(DEMO_DATE),
            "basic_cnt": 1,
            "basic_list": [
                {"currency_code": "KRW", "withholdings_amt": 0.0, "credit_loan_amt": 0.0, "mortgage_amt": 0.0, "avail_balance": round(max(0.0, invest_acct.balance), 3)}
            ],
        }
        invest003 = {
            **response_header(f"{pid}-금투-003-{invest_acct.account_id}"),
            "next_page": None,
            "trans_cnt": len(bundle.invest_trans),
            "trans_list": sorted(bundle.invest_trans, key=lambda x: x["trans_dtime"], reverse=True),
        }
        invest004 = {
            **response_header(f"{pid}-금투-004-{invest_acct.account_id}"),
            "search_timestamp": ymd(DEMO_DATE) + "235900",
            "next_page": None,
            "base_date": ymd(DEMO_DATE),
            "prod_cnt": len(bundle.portfolio),
            "prod_list": sorted(bundle.portfolio, key=lambda x: x["prod_code"]),
        }
        write_json(root / "api" / "invest" / "금투-001-계좌_목록_조회.json", invest001)
        write_json(root / "api" / "invest" / "금투-002-계좌_기본정보_조회.json", invest002)
        write_json(root / "api" / invest_file_name(invest_acct), invest003)
        write_json(root / "api" / "invest" / f"금투-004-{clean_filename(invest_acct.display_name)}.json", invest004)
        files["금투-001"] = {"file_name": "api/invest/금투-001-계좌_목록_조회.json"}
        files["금투-002"] = {"file_name": "api/invest/금투-002-계좌_기본정보_조회.json"}
        files["금투-003"] = {"file_name_pattern": "api/invest/금투-003-*.json"}
        files["금투-004"] = {"file_name_pattern": "api/invest/금투-004-*.json"}

    manifest = {
        "persona_id": pid,
        "generated_at": datetime(DEMO_DATE.year, DEMO_DATE.month, DEMO_DATE.day, 23, 59, 59).isoformat(timespec="seconds"),
        "seed": SEED,
        "ledger_rows": len(bundle.ledger_rows),
        "invest_participation": bundle.profile["invest_participation"],
        "savings_product": bundle.accounts["savings"].display_name,
        "housing_product": bundle.accounts["housing"].display_name,
        "joined_at": bundle.profile["joined_at"],
        "api_scope": sorted(files.keys()),
        "files": files,
    }
    write_json(root / "manifest.json", manifest)
    return manifest


# --------------------------------------------------------------------------
# 경량 검증 (원본 잔액연속성 검증 계승) — 전체 coverage/KS/k-익명성은 07_validate.py 몫
# --------------------------------------------------------------------------
def validate_balance_continuity(bundles: list[PersonaBundle]) -> dict[str, Any]:
    errors: list[str] = []
    checked_accounts = 0
    max_abs_diff = 0.0
    for bundle in bundles:
        pid = bundle.profile["persona_id"]
        for key in account_keys(bundle):
            account = bundle.accounts[key]
            tx = list(bundle.bank_trans.get(account.account_id, []))
            if account.kind == "wallet":
                tx += list(bundle.efinance_wallet_trans.get(account.account_id, []))
            tx_by_month: dict[tuple[int, int], float] = defaultdict(float)
            for e in tx:
                dt = e["trans_dtime"]
                ym_key = (int(dt[0:4]), int(dt[4:6]))
                tx_by_month[ym_key] += e["trans_amt"]
            running = account.opening_balance
            checked_accounts += 1
            for month in MONTHS:
                ym_key = month_parts(month)
                running += tx_by_month.get(ym_key, 0.0)
                snapshot = bundle.monthly_balance.get(month, {}).get(key)
                if snapshot is None:
                    errors.append(f"{pid}/{key}: missing snapshot {month}")
                    continue
                diff = abs(running - snapshot)
                max_abs_diff = max(max_abs_diff, diff)
                if diff > 1.0:
                    errors.append(f"{pid}/{key}: {month} recomputed {running:.2f} != snapshot {snapshot:.2f}")
                if running < -1.0:
                    errors.append(f"{pid}/{key}: {month} balance negative ({running:.2f})")
    return {
        "checked_accounts": checked_accounts,
        "max_abs_reconciliation_diff": round(max_abs_diff, 4),
        "error_count": len(errors),
        "errors": errors[:200],
        "status": "PASS" if not errors else "FAIL",
    }


def quick_validate(bundles: list[PersonaBundle]) -> dict[str, Any]:
    errors: list[str] = []
    for bundle in bundles:
        pid = bundle.profile["persona_id"]
        root = OUTPUT_ROOT / "bundles" / pid
        for req in ["profile.json", "ledger.csv", "manifest.json"]:
            if not (root / req).exists():
                errors.append(f"{pid}: missing {req}")
        for sub in ["api/common", "api/bank", "api/card", "api/efinance"]:
            if not (root / sub).exists():
                errors.append(f"{pid}: missing {sub}")
        has_invest_dir = (root / "api" / "invest").exists()
        if bundle.profile["invest_participation"] and not has_invest_dir:
            errors.append(f"{pid}: missing api/invest despite invest_participation")
        if not bundle.profile["invest_participation"] and has_invest_dir:
            errors.append(f"{pid}: unexpected api/invest for non-participant")
        for jp in root.rglob("*.json"):
            try:
                json.loads(jp.read_text(encoding="utf-8"))
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{pid}: JSON parse failed {jp.name}: {exc}")
    balance = validate_balance_continuity(bundles)
    return {"bundle_errors": errors[:200], "bundle_error_count": len(errors), "balance_continuity": balance}


def main() -> None:
    if OUTPUT_ROOT.exists():
        shutil.rmtree(OUTPUT_ROOT)
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

    archetypes = persona_distribution()
    bundles = [generate_persona(i + 1, arch) for i, arch in enumerate(archetypes)]
    manifests = [write_bundle(b) for b in bundles]
    validation = quick_validate(bundles)
    invest_rate_achieved = sum(1 for b in bundles if b.profile["invest_participation"]) / len(bundles)
    print(
        json.dumps(
            {
                "output_root": str(OUTPUT_ROOT),
                "bundle_count": len(bundles),
                "months": MONTHS,
                "demo_date": ymd_dash(DEMO_DATE),
                "invest_participation_rate": round(invest_rate_achieved, 4),
                "validation_status": "PASS" if validation["bundle_error_count"] == 0 and validation["balance_continuity"]["status"] == "PASS" else "FAIL",
                "bundle_error_count": validation["bundle_error_count"],
                "balance_continuity": validation["balance_continuity"]["status"],
                "balance_continuity_errors": validation["balance_continuity"]["error_count"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()

# -*- coding: utf-8 -*-
"""FinMate3 v3 — L3 파생 계산기.

입력: outputs/finmate_v3/bundles/P####/{profile.json, ledger.csv, manifest.json} (L2 산출물)
출력: outputs/finmate_v3/l3/*.parquet + *.json (앱 도메인 파생 테이블)

근거 문서: docs/METHODOLOGY.md (L3 산출물 표, 쇼케이스 P0001, 재량 범위),
docs/DATA_DICTIONARY.md (G1~G25 커버리지 갭 정의), 제품 스탯/목표 설계 원칙(스탯 공식,
목표 진행률·레이드, 이중 반영 방지)

원칙 (코드로 강제):
  1. 스탯·목표진행률·핵심 지표는 ledger.csv/profile.json 실측값에서만 계산한다. 임의 수치를
     생성하지 않는다(단, goal_history의 "과거 완료 이력"은 G22가 명시한 대로 회고적 백필
     레이어이며 rng_for로 결정적으로 생성한다 — 이는 데이터 없는 소급 목표 트래킹의 불가피한
     설계 재량이며 최종 응답에 명시한다).
  2. 퀘스트 완료 보상은 XP/포인트/상자만 지급한다. 스탯 델타는 별도의 "데이터 반영" 이벤트
     (stats_history의 일별 변화, feed_events.stat_delta)로만 표현하고 퀘스트 보상 필드에는
     스탯을 두지 않는다(스탯은 마이데이터 실측으로만 갱신 — 퀘스트 보상과 이중 반영 금지).
  3. friend_group_stats는 k(그룹 크기) < 10이면 상품 실명·집계값을 노출하지 않고 locked 상태만
     반환한다(친구그룹 k-익명성 정책).
  4. routine_summaries는 상대방의 정확 금액을 복사하지 않는다 — 비율/빈도/유지기간 필드만 갖는다.

실행:
  python3 pipeline/06_derive_l3.py --bundles-dir <dir> --out-dir <dir> [--persona-limit N] [--cluster-k 12] ...
  재실행 시 동일 SEED로 동일 출력(해시 동일)을 재현한다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import subprocess
import sys
from calendar import monthrange
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Optional

import numpy as np
import pandas as pd

# --------------------------------------------------------------------------
# 경로 / 고정 파라미터
# --------------------------------------------------------------------------
SEED = 20260713
SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
INPUTS_DIR = Path(os.environ.get("INPUTS_DIR", REPO_ROOT / "inputs"))
DEFAULT_BUNDLES_DIR = REPO_ROOT / "outputs" / "finmate_v3" / "bundles"
DEFAULT_OUT_DIR = REPO_ROOT / "outputs" / "finmate_v3" / "l3"

DEMO_DATE = datetime.strptime(os.environ.get("DEMO_DATE", "2026-07-13"), "%Y-%m-%d").date()
FULL_MONTHS = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
PARTIAL_MONTH = f"{DEMO_DATE.year:04d}-{DEMO_DATE.month:02d}"
MONTHS = FULL_MONTHS + ([PARTIAL_MONTH] if PARTIAL_MONTH not in FULL_MONTHS else [])

# 2,000명 스케일 상수(코드 상수로 고정, 스모크에서는 인원수에 비례 축소 — 최종 응답 요구사항)
FULL_SCALE_N = 2000
GOAL_HISTORY_LUMP_MIN_FULL = 300           # "자금 모으기" 달성자 최소 인원(2,000명 기준)
CLUSTER_K_FULL = 12                        # k-means k (10~15 사이, SPEC §8)
CLUSTER_MIN_SIZE_FULL = 100                # 군집당 최소 인원(2,000명 기준)
FRIEND_GROUP_K_GATE = 10                   # friend_group_stats 노출 최소 친구 수(고정, 스케일 무관)

# --------------------------------------------------------------------------
# rng_for — generate_v3.py와 동일 방식 재사용(SEED 고정 파생 rng)
# --------------------------------------------------------------------------
def rng_for(*parts: Any) -> random.Random:
    h = hashlib.sha256(("|".join(map(str, parts)) + f"|{SEED}").encode("utf-8")).hexdigest()
    return random.Random(int(h[:16], 16))


def np_rng_for(*parts: Any) -> np.random.Generator:
    h = hashlib.sha256(("|".join(map(str, parts)) + f"|{SEED}|np").encode("utf-8")).hexdigest()
    return np.random.default_rng(int(h[:16], 16))


def month_index(m: str) -> int:
    return MONTHS.index(m)


def clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def parse_ymd(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


# --------------------------------------------------------------------------
# 카테고리 분류 — 필수지출 정의: 월세, 관리비, 통신, 정기 교통, 보험, 부채상환
# --------------------------------------------------------------------------
ESSENTIAL_PAIRS = {
    ("주거", "월세/관리비"),
    ("생활", "통신"),
    ("금융", "보험"),
    ("교통", "대중교통"),
}


def is_essential_pair(cat: str, sub: str) -> bool:
    if (cat, sub) in ESSENTIAL_PAIRS:
        return True
    return ("부채" in cat) or ("대출" in cat) or ("부채" in sub) or ("대출" in sub)


# --------------------------------------------------------------------------
# IO — L2 번들 로딩
# --------------------------------------------------------------------------
@dataclass
class Bundle:
    pid: str
    profile: dict[str, Any]
    manifest: dict[str, Any]
    ledger: pd.DataFrame  # parsed, with added columns: dt(date), month(str), is_essential(bool, 소비行만 의미있음)


def load_bundles(bundles_dir: Path, limit: Optional[int] = None) -> list[Bundle]:
    pids = sorted(p.name for p in bundles_dir.iterdir() if p.is_dir() and p.name.startswith("P"))
    if limit is not None:
        pids = pids[:limit]
    bundles: list[Bundle] = []
    for pid in pids:
        bdir = bundles_dir / pid
        profile = json.loads((bdir / "profile.json").read_text(encoding="utf-8"))
        manifest_path = bdir / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
        df = pd.read_csv(bdir / "ledger.csv", encoding="utf-8-sig", dtype={"금액": "float64"})
        df["dt"] = pd.to_datetime(df["날짜"]).dt.date
        df["month"] = df["dt"].apply(lambda d: f"{d.year:04d}-{d.month:02d}")
        df["is_essential"] = df.apply(
            lambda r: is_essential_pair(str(r["대분류"]), str(r["소분류"])) if r["cashflow_bucket"] == "소비" else False,
            axis=1,
        )
        df["rule_prefix"] = df["rule_id"].fillna("").apply(lambda s: s.split(":")[0] if s else "")
        bundles.append(Bundle(pid=pid, profile=profile, manifest=manifest, ledger=df))
    return bundles


# --------------------------------------------------------------------------
# 출력 헬퍼
# --------------------------------------------------------------------------
def write_parquet(df: pd.DataFrame, out_dir: Path, name: str) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{name}.parquet"
    df.to_parquet(path, index=False)
    return path


def write_json(obj: Any, out_dir: Path, name: str) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{name}.json"
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return path


# ==========================================================================
# STAGE 1 — metrics_monthly (4대 지표 + emergency_months + 예산사용률 + 데이터충족도)
# ==========================================================================
def compute_metrics_monthly(bundles: list[Bundle]) -> tuple[pd.DataFrame, dict[str, Any]]:
    """월별 지표 + 계산 스냅샷(분자/분모/거래수/표본 tx_id) 반환.

    여윳돈 = 최근 3개월 월소득평균 - 이번달 필수지출
    소비율 = 이번달 재량지출 ÷ 여윳돈
    저축률 = 이번달 저축성 순유입 ÷ 여윳돈
    투자율 = 이번달 투자계좌 순입금 ÷ 여윳돈
    """
    rows: list[dict[str, Any]] = []
    snapshot: dict[str, Any] = {}

    for b in bundles:
        df = b.ledger
        income_by_month: dict[str, float] = {}
        essential_by_month: dict[str, float] = {}
        discretionary_by_month: dict[str, float] = {}
        saving_by_month: dict[str, float] = {}
        invest_by_month: dict[str, float] = {}
        tx_ids_by_month: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
        tx_count_by_month: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))

        for m in MONTHS:
            md = df[df["month"] == m]
            income_rows = md[md["cashflow_bucket"] == "소득"]
            income_by_month[m] = float(income_rows["금액"].sum())
            tx_ids_by_month[m]["income"] = income_rows["transaction_id"].head(10).tolist()
            tx_count_by_month[m]["income"] = int(len(income_rows))

            spend_rows = md[md["cashflow_bucket"] == "소비"]
            ess_rows = spend_rows[spend_rows["is_essential"]]
            disc_rows = spend_rows[~spend_rows["is_essential"]]
            essential_by_month[m] = float(-ess_rows["금액"].sum())
            discretionary_by_month[m] = float(-disc_rows["금액"].sum())
            tx_ids_by_month[m]["essential"] = ess_rows["transaction_id"].head(10).tolist()
            tx_ids_by_month[m]["discretionary"] = disc_rows["transaction_id"].head(10).tolist()
            tx_count_by_month[m]["essential"] = int(len(ess_rows))
            tx_count_by_month[m]["discretionary"] = int(len(disc_rows))

            sav_rows = md[md["cashflow_bucket"] == "저축"]
            saving_by_month[m] = float(-sav_rows["금액"].sum())
            tx_ids_by_month[m]["saving"] = sav_rows["transaction_id"].head(10).tolist()
            tx_count_by_month[m]["saving"] = int(len(sav_rows))

            inv_rows = md[md["cashflow_bucket"] == "투자"]
            invest_by_month[m] = float(-inv_rows["금액"].sum())
            tx_ids_by_month[m]["invest"] = inv_rows["transaction_id"].head(10).tolist()
            tx_count_by_month[m]["invest"] = int(len(inv_rows))

        cum_saving = 0.0
        target_budget = float(b.profile.get("target_monthly_spend_krw") or 0)

        for i, m in enumerate(MONTHS):
            trailing = MONTHS[max(0, i - 2): i + 1]
            income_3m_avg = float(np.mean([income_by_month[t] for t in trailing]))
            essential_3m_avg = float(np.mean([essential_by_month[t] for t in trailing]))
            essential_month = essential_by_month[m]
            disposable = income_3m_avg - essential_month
            cum_saving += saving_by_month[m]

            months_available = i + 1
            data_sufficiency = months_available >= 3

            def safe_rate(numer: float, denom: float) -> Optional[float]:
                if denom is None or denom <= 0:
                    return None
                return numer / denom

            consumption_rate = safe_rate(discretionary_by_month[m], disposable)
            saving_rate = safe_rate(saving_by_month[m], disposable)
            invest_rate = safe_rate(invest_by_month[m], disposable) if b.profile.get("invest_participation") else (
                0.0 if disposable and disposable > 0 else None
            )
            emergency_months = safe_rate(cum_saving, essential_3m_avg)
            month_spend = essential_month + discretionary_by_month[m]
            budget_usage = safe_rate(month_spend, target_budget)

            rows.append({
                "persona_id": b.pid,
                "month": m,
                "months_available": months_available,
                "data_sufficiency": data_sufficiency,
                "income_month_krw": income_by_month[m],
                "income_3m_avg_krw": income_3m_avg,
                "essential_spend_krw": essential_month,
                "essential_3m_avg_krw": essential_3m_avg,
                "disposable_income_krw": disposable,
                "discretionary_spend_krw": discretionary_by_month[m],
                "consumption_rate": consumption_rate,
                "saving_net_inflow_krw": saving_by_month[m],
                "saving_rate": saving_rate,
                "invest_net_inflow_krw": invest_by_month[m],
                "invest_rate": invest_rate,
                "invest_participation": bool(b.profile.get("invest_participation")),
                "cum_saving_balance_est_krw": cum_saving,
                "emergency_months": emergency_months,
                "month_budget_krw": target_budget,
                "month_spend_krw": month_spend,
                "budget_usage_rate": budget_usage,
                "consumption_tx_count": tx_count_by_month[m]["discretionary"],
                "saving_tx_count": tx_count_by_month[m]["saving"],
                "invest_tx_count": tx_count_by_month[m]["invest"],
                "income_tx_count": tx_count_by_month[m]["income"],
            })
            snapshot[f"{b.pid}|{m}"] = {
                "income_3m_avg": {"value": income_3m_avg, "trailing_months": trailing},
                "essential_spend": {"value": essential_month, "sample_tx_ids": tx_ids_by_month[m]["essential"]},
                "disposable_income": {"value": disposable, "formula": "income_3m_avg - essential_spend"},
                "consumption": {
                    "value": consumption_rate, "numerator": discretionary_by_month[m], "denominator": disposable,
                    "tx_count": tx_count_by_month[m]["discretionary"], "sample_tx_ids": tx_ids_by_month[m]["discretionary"],
                },
                "saving": {
                    "value": saving_rate, "numerator": saving_by_month[m], "denominator": disposable,
                    "tx_count": tx_count_by_month[m]["saving"], "sample_tx_ids": tx_ids_by_month[m]["saving"],
                },
                "invest": {
                    "value": invest_rate, "numerator": invest_by_month[m], "denominator": disposable,
                    "tx_count": tx_count_by_month[m]["invest"], "sample_tx_ids": tx_ids_by_month[m]["invest"],
                },
                "emergency_months": {
                    "value": emergency_months, "numerator": cum_saving, "denominator": essential_3m_avg,
                },
                "budget_usage": {
                    "value": budget_usage, "numerator": month_spend, "denominator": target_budget,
                },
            }

    metrics_df = pd.DataFrame(rows)
    return metrics_df, snapshot


# ==========================================================================
# STAGE 2 — stats + stats_history + level_rules
# ==========================================================================
CONSUMPTION_BAND = (0.40, 0.75)  # GOAL-SPEND-RATIO-RANGE safeBounds와 동일("적정 소비율 범위")


def goodness_consumption(rate: Optional[float]) -> Optional[float]:
    """소비율의 '적정 범위 근접도' — 낮을수록 무조건 좋은 게 아니라는 설계 원칙 반영."""
    if rate is None or (isinstance(rate, float) and math.isnan(rate)):
        return None
    lo, hi = CONSUMPTION_BAND
    if lo <= rate <= hi:
        return 1.0
    dist = (lo - rate) if rate < lo else (rate - hi)
    return max(0.0, 1.0 - dist / 0.6)


def build_level_rules(max_level: int = 60) -> pd.DataFrame:
    """XP→레벨 곡선. delta(L) = 80 + 15*L (레벨이 오를수록 다음 레벨까지 필요 XP 증가).

    재량 설계(SPEC §8): 폐쇄형 공식 없이 게임 밸런스로 결정한 완만한 2차 증가 곡선.
    """
    rows = []
    cum = 0
    for lvl in range(1, max_level + 1):
        delta = 80 + 15 * lvl
        cum += delta
        rows.append({"level": lvl, "xp_required_delta": delta, "xp_required_cumulative": cum})
    return pd.DataFrame(rows)


def level_for_xp(level_rules: pd.DataFrame, xp: float) -> tuple[int, float]:
    """누적 XP로부터 (레벨, 현재 레벨 내 진행률 0~1)을 계산."""
    cum = level_rules["xp_required_cumulative"].to_numpy()
    lvl_arr = level_rules["level"].to_numpy()
    idx = np.searchsorted(cum, xp, side="right")
    if idx == 0:
        floor_cum = 0.0
        next_cum = cum[0]
        level = 1
    elif idx >= len(cum):
        floor_cum = cum[-1]
        next_cum = cum[-1] + (level_rules["xp_required_delta"].iloc[-1])
        level = int(lvl_arr[-1]) + 1
    else:
        floor_cum = cum[idx - 1]
        next_cum = cum[idx]
        level = int(lvl_arr[idx]) + 0  # idx번째 레벨 문턱을 아직 못 넘었으므로 idx(다음 레벨의 이전 레벨) 상태
        level = int(lvl_arr[idx - 1]) + 1
    span = max(1.0, next_cum - floor_cum)
    progress = clamp((xp - floor_cum) / span, 0.0, 1.0)
    return level, progress


def _population_score_mapper(values: np.ndarray) -> Callable[[float], float]:
    """정렬된 모집단 분포에서 percentile(0~100) 매퍼 함수를 만든다(스탯 백분위 산정용)."""
    clean = np.sort(values[~np.isnan(values)])
    n = len(clean)
    if n == 0:
        return lambda v: 50.0

    def mapper(v: float) -> float:
        if v is None or (isinstance(v, float) and math.isnan(v)):
            return float("nan")
        rank = np.searchsorted(clean, v, side="right")
        return 100.0 * rank / n

    return mapper


def compute_stats_monthly(metrics_df: pd.DataFrame, profiles: dict[str, dict[str, Any]]) -> pd.DataFrame:
    """3대 금융 스탯(소비방어력/저축HP/투자공격력)을 코호트×월 백분위 기반으로 산정.

    스탯은 마이데이터(ledger)로만 갱신 — 여기서는 metrics_monthly 파생값만 사용한다.
    XP/레벨은 이 단계에서 0으로 두고, 퀘스트/퀴즈/회고 생성 후 attach_xp_and_level에서 합산한다.
    """
    df = metrics_df.copy()
    df["cohort"] = df["persona_id"].map(lambda p: profiles[p]["cohort"])
    df["goodness_consumption"] = df["consumption_rate"].apply(goodness_consumption)

    out_rows = []
    for (m, cohort), g in df.groupby(["month", "cohort"]):
        cons_mapper = _population_score_mapper(g["goodness_consumption"].to_numpy(dtype=float))
        save_mapper = _population_score_mapper(g["saving_rate"].to_numpy(dtype=float))
        invest_participants = g[g["invest_participation"]]
        inv_mapper = _population_score_mapper(invest_participants["invest_rate"].to_numpy(dtype=float)) if len(invest_participants) else (lambda v: 50.0)

        for _, row in g.iterrows():
            defense_score = cons_mapper(row["goodness_consumption"])
            saving_score = save_mapper(row["saving_rate"])
            if row["invest_participation"]:
                invest_score = inv_mapper(row["invest_rate"])
            else:
                invest_score = 0.0
            out_rows.append({
                "persona_id": row["persona_id"],
                "month": m,
                "cohort": cohort,
                "defense_score": None if pd.isna(defense_score) else round(float(defense_score), 1),
                "saving_score": None if pd.isna(saving_score) else round(float(saving_score), 1),
                "invest_score": None if pd.isna(invest_score) else round(float(invest_score), 1),
                "invest_unlocked": bool(row["invest_participation"]),
                "data_sufficiency": row["data_sufficiency"],
                "xp": 0,
                "level": 1,
                "level_progress": 0.0,
            })
    return pd.DataFrame(out_rows).sort_values(["persona_id", "month"]).reset_index(drop=True)


def attach_xp_and_level(stats_df: pd.DataFrame, xp_events: pd.DataFrame, level_rules: pd.DataFrame) -> pd.DataFrame:
    """퀘스트/퀴즈/회고/스트릭 등에서 발생한 XP 이벤트를 월말 누적치로 합산해 stats에 반영."""
    df = stats_df.copy()
    if xp_events.empty:
        df["xp"] = 0
        df["level"] = 1
        df["level_progress"] = 0.0
        return df
    ev = xp_events.copy()
    ev["month"] = ev["date"].apply(lambda d: f"{d.year:04d}-{d.month:02d}")
    cum_by_pid: dict[str, float] = defaultdict(float)
    month_end_cum: dict[tuple[str, str], float] = {}
    for pid, g in ev.sort_values("date").groupby("persona_id"):
        running = 0.0
        for _, r in g.iterrows():
            running += r["xp"]
            month_end_cum[(pid, r["month"])] = running
        cum_by_pid[pid] = running

    def cum_xp_asof(pid: str, month: str) -> float:
        best = 0.0
        for mm in MONTHS:
            if mm > month:
                break
            if (pid, mm) in month_end_cum:
                best = month_end_cum[(pid, mm)]
        return best

    xps = []
    levels = []
    progresses = []
    for _, row in df.iterrows():
        xp = cum_xp_asof(row["persona_id"], row["month"])
        lvl, prog = level_for_xp(level_rules, xp)
        xps.append(xp)
        levels.append(lvl)
        progresses.append(round(prog, 3))
    df["xp"] = xps
    df["level"] = levels
    df["level_progress"] = progresses
    return df


def compute_stats_history_daily(bundles: list[Bundle], metrics_df: pd.DataFrame, stats_df: pd.DataFrame,
                                 profiles: dict[str, dict[str, Any]], xp_events: pd.DataFrame,
                                 level_rules: pd.DataFrame) -> pd.DataFrame:
    """일별 스탯 스냅샷(G12) — 월중 누적치를 그날까지 데이터로 재계산해 실제 변화만 반영한다.

    월말 값은 metrics_monthly/stats의 월간 값과 일치하도록, 월 내 percentile 매퍼는 그 달의
    코호트 분포를 그대로 재사용한다(월말 스코어와의 정합).
    """
    metrics_idx = metrics_df.set_index(["persona_id", "month"])
    profile_by_pid = profiles

    # 월별 코호트 population goodness/saving/invest 분포 매퍼 재사용을 위해 stats 계산 때와 동일 로직 재수행
    metrics_df = metrics_df.copy()
    metrics_df["cohort"] = metrics_df["persona_id"].map(lambda p: profile_by_pid[p]["cohort"])
    metrics_df["goodness_consumption"] = metrics_df["consumption_rate"].apply(goodness_consumption)
    mappers: dict[tuple[str, str], dict[str, Callable[[float], float]]] = {}
    for (m, cohort), g in metrics_df.groupby(["month", "cohort"]):
        cons_mapper = _population_score_mapper(g["goodness_consumption"].to_numpy(dtype=float))
        save_mapper = _population_score_mapper(g["saving_rate"].to_numpy(dtype=float))
        invest_participants = g[g["invest_participation"]]
        inv_mapper = _population_score_mapper(invest_participants["invest_rate"].to_numpy(dtype=float)) if len(invest_participants) else (lambda v: 0.0)
        mappers[(m, cohort)] = {"cons": cons_mapper, "save": save_mapper, "invest": inv_mapper}

    ev = xp_events.copy()
    if not ev.empty:
        ev["month"] = ev["date"].apply(lambda d: f"{d.year:04d}-{d.month:02d}")

    rows = []
    for b in bundles:
        pid = b.pid
        cohort = b.profile["cohort"]
        df = b.ledger
        pid_ev = ev[ev["persona_id"] == pid].sort_values("date") if not ev.empty else ev
        running_xp = 0.0
        ev_ptr = 0
        ev_dates = pid_ev["date"].tolist() if not ev.empty else []
        ev_xps = pid_ev["xp"].tolist() if not ev.empty else []

        cum_saving_running = 0.0
        for m in MONTHS:
            mrow = metrics_idx.loc[(pid, m)] if (pid, m) in metrics_idx.index else None
            if mrow is None:
                continue
            disposable = mrow["disposable_income_krw"]
            essential_3m_avg = mrow["essential_3m_avg_krw"]
            md = df[df["month"] == m]
            spend = md[md["cashflow_bucket"] == "소비"]
            disc = spend[~spend["is_essential"]]
            sav = md[md["cashflow_bucket"] == "저축"]
            inv = md[md["cashflow_bucket"] == "투자"]

            y, mo = int(m[:4]), int(m[5:7])
            last_day = monthrange(y, mo)[1]
            end_day = min(last_day, DEMO_DATE.day) if (y, mo) == (DEMO_DATE.year, DEMO_DATE.month) else last_day

            disc_by_day = disc.groupby(disc["dt"].apply(lambda d: d.day))["금액"].sum()
            sav_by_day = sav.groupby(sav["dt"].apply(lambda d: d.day))["금액"].sum()
            inv_by_day = inv.groupby(inv["dt"].apply(lambda d: d.day))["금액"].sum()

            cum_disc = 0.0
            cum_sav_month = 0.0
            cum_inv_month = 0.0
            cons_mapper = mappers[(m, cohort)]["cons"]
            save_mapper = mappers[(m, cohort)]["save"]
            inv_mapper = mappers[(m, cohort)]["invest"]

            for day in range(1, end_day + 1):
                cum_disc += float(-disc_by_day.get(day, 0.0))
                cum_sav_month += float(-sav_by_day.get(day, 0.0))
                cum_inv_month += float(-inv_by_day.get(day, 0.0))
                cum_saving_running_today = cum_saving_running + cum_sav_month

                cons_rate = (cum_disc / disposable) if (disposable and disposable > 0) else None
                sav_rate = (cum_sav_month / disposable) if (disposable and disposable > 0) else None
                inv_rate = (cum_inv_month / disposable) if (disposable and disposable > 0 and b.profile.get("invest_participation")) else (0.0 if disposable and disposable > 0 else None)

                defense_score = cons_mapper(goodness_consumption(cons_rate))
                saving_score = save_mapper(sav_rate)
                invest_score = inv_mapper(inv_rate) if b.profile.get("invest_participation") else 0.0
                emergency_months_today = (cum_saving_running_today / essential_3m_avg) if essential_3m_avg and essential_3m_avg > 0 else None

                the_day = date(y, mo, day)
                while ev_ptr < len(ev_dates) and ev_dates[ev_ptr] <= the_day:
                    running_xp += ev_xps[ev_ptr]
                    ev_ptr += 1
                lvl, prog = level_for_xp(level_rules, running_xp)

                rows.append({
                    "persona_id": pid,
                    "date": the_day,
                    "month": m,
                    "defense_score": None if (defense_score is None or (isinstance(defense_score, float) and math.isnan(defense_score))) else round(float(defense_score), 1),
                    "saving_score": None if (saving_score is None or (isinstance(saving_score, float) and math.isnan(saving_score))) else round(float(saving_score), 1),
                    "invest_score": None if (invest_score is None or (isinstance(invest_score, float) and math.isnan(invest_score))) else round(float(invest_score), 1),
                    "emergency_months": None if emergency_months_today is None else round(float(emergency_months_today), 3),
                    "xp": running_xp,
                    "level": lvl,
                    "level_progress": round(prog, 3),
                })
            cum_saving_running += cum_sav_month
    return pd.DataFrame(rows)


# ==========================================================================
# STAGE 3 — features + cluster (G17: 유사그룹, k-means)
# ==========================================================================
FEATURE_COLS = [
    "age", "income_norm", "essential_ratio", "consumption_rate_c", "saving_rate_c", "invest_rate_c",
    "defense_score", "saving_score", "invest_score", "food_leisure_share", "transit_share",
    "shopping_beauty_share", "subscription_count",
]

FEATURE_LABELS_HIGH = {
    "food_leisure_share": "카페/외식 지출이 높은",
    "transit_share": "이동이 잦은",
    "shopping_beauty_share": "쇼핑/뷰티 지출이 많은",
    "subscription_count": "구독 서비스를 여러 개 쓰는",
    "saving_score": "저축을 꾸준히 늘려가는",
    "invest_score": "투자에 적극적인",
    "defense_score": "소비 관리가 안정적인",
    "essential_ratio": "고정비 부담이 큰",
    "income_norm": "소득 수준이 높은",
    "consumption_rate_c": "소비 여력을 넉넉히 쓰는",
    "saving_rate_c": "저축 비중이 높은",
    "invest_rate_c": "투자 비중이 높은",
}
FEATURE_LABELS_LOW = {
    "food_leisure_share": "카페/외식 지출을 아끼는",
    "transit_share": "이동이 적은",
    "shopping_beauty_share": "쇼핑 지출이 적은",
    "subscription_count": "구독 서비스가 적은",
    "saving_score": "저축이 아직 자리잡지 않은",
    "invest_score": "투자를 아직 시작 전인",
    "defense_score": "소비 방어력을 더 키울 여지가 있는",
    "essential_ratio": "고정비 부담이 적은",
    "income_norm": "소득 규모가 아직 작은",
    "consumption_rate_c": "소비를 알뜰하게 관리하는",
    "saving_rate_c": "저축 비중이 낮은",
    "invest_rate_c": "투자 비중이 낮은",
}


def build_features(bundles: list[Bundle], metrics_df: pd.DataFrame, stats_df: pd.DataFrame) -> pd.DataFrame:
    """행동 피처 벡터 — 페르소나별 최신 월 지표 + 전체 관측기간 카테고리 구성비."""
    latest_month = MONTHS[-1]
    metrics_latest = metrics_df[metrics_df["month"] == latest_month].set_index("persona_id")
    stats_latest = stats_df[stats_df["month"] == latest_month].set_index("persona_id")

    rows = []
    for b in bundles:
        pid = b.pid
        df = b.ledger
        total_spend = float(-df[df["cashflow_bucket"] == "소비"]["금액"].sum()) or 1.0
        food_leisure = float(-df[(df["대분류"].isin(["식비", "카페/간식"]))]["금액"].sum())
        transit = float(-df[df["대분류"] == "교통"]["금액"].sum())
        shopping_beauty = float(-df[df["대분류"].isin(["온라인쇼핑", "패션/쇼핑", "뷰티/미용"])]["금액"].sum())
        subs = df[(df["대분류"] == "생활") & (df["소분류"] == "서비스구독")]
        subscription_count = int(subs["내용"].nunique())

        mrow = metrics_latest.loc[pid] if pid in metrics_latest.index else None
        srow = stats_latest.loc[pid] if pid in stats_latest.index else None
        income = b.profile["monthly_income_krw"]

        rows.append({
            "persona_id": pid,
            "month": latest_month,
            "age": b.profile["age"],
            "cohort": b.profile["cohort"],
            "income_norm": math.log1p(income),
            "essential_ratio": (mrow["essential_spend_krw"] / mrow["income_3m_avg_krw"]) if (mrow is not None and mrow["income_3m_avg_krw"]) else 0.0,
            "consumption_rate_c": clamp(mrow["consumption_rate"], 0, 3) if (mrow is not None and mrow["consumption_rate"] is not None and not pd.isna(mrow["consumption_rate"])) else 0.0,
            "saving_rate_c": clamp(mrow["saving_rate"], -1, 1) if (mrow is not None and mrow["saving_rate"] is not None and not pd.isna(mrow["saving_rate"])) else 0.0,
            "invest_rate_c": clamp(mrow["invest_rate"], -1, 1) if (mrow is not None and mrow["invest_rate"] is not None and not pd.isna(mrow["invest_rate"])) else 0.0,
            # NaN 가드 주의: stats의 스코어는 disposable<=0인 달에 None(→float64 컬럼에서 NaN)이 되는데,
            # `is not None` 검사는 NaN을 통과시켜 k-means 입력에 NaN이 유입된다(2,000명 풀런에서 43명 발생,
            # 20명 스모크에서는 미발생). pd.isna까지 확인해 결측 시 중립값 폴백을 태운다.
            "defense_score": float(srow["defense_score"]) if (srow is not None and srow["defense_score"] is not None and not pd.isna(srow["defense_score"])) else 50.0,
            "saving_score": float(srow["saving_score"]) if (srow is not None and srow["saving_score"] is not None and not pd.isna(srow["saving_score"])) else 50.0,
            "invest_score": float(srow["invest_score"]) if (srow is not None and srow["invest_score"] is not None and not pd.isna(srow["invest_score"])) else 0.0,
            "food_leisure_share": food_leisure / total_spend,
            "transit_share": transit / total_spend,
            "shopping_beauty_share": shopping_beauty / total_spend,
            "subscription_count": subscription_count,
        })
    return pd.DataFrame(rows)


def _kmeans_sklearn_or_numpy(X: np.ndarray, k: int, seed: int) -> tuple[np.ndarray, np.ndarray]:
    """sklearn KMeans 우선 시도. 없으면 pip 설치 시도, 그래도 안 되면 numpy Lloyd's algorithm."""
    try:
        from sklearn.cluster import KMeans  # type: ignore
    except ImportError:
        try:
            subprocess.run(
                [sys.executable, "-m", "pip", "install", "--user", "--break-system-packages", "scikit-learn"],
                check=True, capture_output=True, timeout=180,
            )
            from sklearn.cluster import KMeans  # type: ignore
        except Exception:
            return _kmeans_numpy(X, k, seed)
    model = KMeans(n_clusters=k, random_state=seed, n_init=10)
    labels = model.fit_predict(X)
    return labels, model.cluster_centers_


def _kmeans_numpy(X: np.ndarray, k: int, seed: int) -> tuple[np.ndarray, np.ndarray]:
    """sklearn 미가용 시 폴백: numpy 기반 Lloyd's k-means(k-means++ 초기화, 결정적 시드)."""
    rng = np.random.default_rng(seed)
    n = X.shape[0]
    centers = np.empty((k, X.shape[1]))
    first = rng.integers(0, n)
    centers[0] = X[first]
    dist2 = np.full(n, np.inf)
    for i in range(1, k):
        dist2 = np.minimum(dist2, ((X - centers[i - 1]) ** 2).sum(axis=1))
        probs = dist2 / dist2.sum() if dist2.sum() > 0 else np.ones(n) / n
        idx = rng.choice(n, p=probs)
        centers[i] = X[idx]
    labels = np.zeros(n, dtype=int)
    for _ in range(100):
        d = ((X[:, None, :] - centers[None, :, :]) ** 2).sum(axis=2)
        new_labels = d.argmin(axis=1)
        if np.array_equal(new_labels, labels) and _ > 0:
            break
        labels = new_labels
        for j in range(k):
            members = X[labels == j]
            if len(members):
                centers[j] = members.mean(axis=0)
    return labels, centers


def compute_cluster(features_df: pd.DataFrame, k_requested: int, min_size_full: int, seed: int = SEED) -> tuple[pd.DataFrame, pd.DataFrame]:
    """features → z-score 정규화 → k-means → cluster_id 부여 + cluster_profiles 생성(G17)."""
    n = len(features_df)
    k = max(2, min(k_requested, max(2, n // 5)))
    X_raw = features_df[FEATURE_COLS].to_numpy(dtype=float)
    mu = X_raw.mean(axis=0)
    sigma = X_raw.std(axis=0)
    sigma[sigma == 0] = 1.0
    X = (X_raw - mu) / sigma

    labels, centers = _kmeans_sklearn_or_numpy(X, k, seed)

    # SPEC §8 "군집당 100명+ 확보 조건" 강제(2,000명 기준 min_size_full, 표본 크기에 비례 축소).
    # 기존 코드는 min_size_full 인자를 받기만 하고 사용하지 않아 2,000명 풀런에서 1인 군집이
    # 발생했다(개인 스탯 노출 위험 + '그룹 인원 N명' UX 결함). 소형 군집 구성원을 가장 가까운
    # 대형 군집 센트로이드로 결정적으로 재배정해 최소 크기를 보장한다(빈 군집 id는 결번 처리).
    min_size_eff = max(1, round(min_size_full * n / FULL_SCALE_N))
    for _ in range(k):
        sizes = np.bincount(labels, minlength=k)
        small = [c for c in range(k) if 0 < sizes[c] < min_size_eff]
        large = [c for c in range(k) if sizes[c] >= min_size_eff]
        if not small or not large:
            break
        for c in small:
            members = np.where(labels == c)[0]
            d = ((X[members][:, None, :] - centers[None, large, :]) ** 2).sum(axis=2)
            labels[members] = np.array(large)[d.argmin(axis=1)]
        for c in large:
            m = labels == c
            if m.any():
                centers[c] = X[m].mean(axis=0)

    features_df = features_df.copy()
    features_df["cluster_id"] = labels

    profiles_rows = []
    for c in range(k):
        mask = labels == c
        size = int(mask.sum())
        if size == 0:
            continue
        centroid_z = (centers[c] - 0) if centers.shape[0] > c else X[mask].mean(axis=0)
        # top 2 |z| 차원으로 라벨 자동 생성
        order = np.argsort(-np.abs(centroid_z))
        phrases = []
        for idx in order[:2]:
            fname = FEATURE_COLS[idx]
            if fname in ("age",):
                continue
            phrases.append(FEATURE_LABELS_HIGH[fname] if centroid_z[idx] >= 0 else FEATURE_LABELS_LOW[fname])
            if len(phrases) == 2:
                break
        label = (" ".join(phrases) + " 그룹") if phrases else "평균적인 소비·저축 패턴 그룹"

        sub = features_df[mask]
        profiles_rows.append({
            "cluster_id": c,
            "size": size,
            "avg_age": round(float(sub["age"].mean()), 1),
            "avg_defense_score": round(float(sub["defense_score"].mean()), 1),
            "avg_saving_score": round(float(sub["saving_score"].mean()), 1),
            "avg_invest_score": round(float(sub["invest_score"].mean()), 1),
            "avg_consumption_rate": round(float(sub["consumption_rate_c"].mean()), 3),
            "avg_saving_rate": round(float(sub["saving_rate_c"].mean()), 3),
            "description": label,
        })
    cluster_profiles_df = pd.DataFrame(profiles_rows)
    return features_df, cluster_profiles_df


# ==========================================================================
# STAGE 4 — goals (GoalTemplate·3단계 레이드, G3/G15/G22/G24)
# ==========================================================================
def load_goal_templates() -> list[dict[str, Any]]:
    return json.loads((INPUTS_DIR / "templates" / "goal_templates.json").read_text(encoding="utf-8"))


RANGE_TYPE_TEMPLATES = {
    "GOAL-SPEND-CAFE-RANGE", "GOAL-SPEND-DINING-RANGE", "GOAL-SPEND-RATIO-RANGE", "GOAL-SPEND-BUDGET-RANGE",
}
SOLID_TRAJECTORY_TEMPLATES = {
    "GOAL-SAVE-LUMP", "GOAL-SAVE-RATE", "GOAL-SAVE-EMERGENCY", "GOAL-SAVE-AUTOSETUP", "GOAL-SPEND-SUBSCRIPTION-CUT",
}
BEHAVIORAL_DEFERRED_TEMPLATES = {"GOAL-INVEST-CHECKUP", "GOAL-LEARN-FINANCE"}  # 퀘스트/퀴즈 생성 후 Phase B에서 채움


def bounds_of(safe_bounds: dict[str, Any]) -> tuple[float, float]:
    lo = safe_bounds.get("min", safe_bounds.get("minPercent", -1e18))
    hi = safe_bounds.get("max", safe_bounds.get("maxPercent", 1e18))
    return float(lo), float(hi)


def subscription_month_spend(bundle: Bundle, month: str) -> float:
    df = bundle.ledger
    md = df[(df["month"] == month) & (df["대분류"] == "생활") & (df["소분류"] == "서비스구독")]
    return float(-md["금액"].sum())


def auto_savings_schedule_detected(bundle: Bundle) -> bool:
    return bool((bundle.ledger["rule_id"] == "savings:정기").any())


def saving_cum_since(metrics_idx: pd.DataFrame, pid: str, start_month: str, upto_month: str) -> float:
    idx0, idx1 = month_index(start_month), month_index(upto_month)
    total = 0.0
    for mm in MONTHS[idx0: idx1 + 1]:
        if (pid, mm) in metrics_idx.index:
            total += float(metrics_idx.loc[(pid, mm)]["saving_net_inflow_krw"])
    return total


def metric_value_for_month(template_id: str, pid: str, month: str, start_month: str,
                            metrics_idx: pd.DataFrame, bundle: Bundle) -> float:
    if template_id == "GOAL-SAVE-LUMP":
        return saving_cum_since(metrics_idx, pid, start_month, month)
    if template_id == "GOAL-SAVE-RATE":
        v = metrics_idx.loc[(pid, month)]["saving_rate"] if (pid, month) in metrics_idx.index else None
        return float(v) if v is not None and not pd.isna(v) else 0.0
    if template_id == "GOAL-SAVE-EMERGENCY":
        v = metrics_idx.loc[(pid, month)]["emergency_months"] if (pid, month) in metrics_idx.index else None
        return float(v) if v is not None and not pd.isna(v) else 0.0
    if template_id == "GOAL-SAVE-AUTOSETUP":
        return 1.0 if auto_savings_schedule_detected(bundle) else 0.0
    if template_id == "GOAL-SPEND-SUBSCRIPTION-CUT":
        return subscription_month_spend(bundle, month)
    return 0.0


def goal_type_of(template: dict[str, Any]) -> str:
    return template["goalType"]


def progress_for(goal_type: str, start: float, current: float, target: float) -> float:
    if goal_type == "증가형":
        if target == start:
            return 100.0 if current >= target else 0.0
        return clamp((current - start) / (target - start) * 100.0, 0.0, 100.0)
    if goal_type == "감소형":
        if start == target:
            return 100.0 if current <= target else 0.0
        return clamp((start - current) / (start - target) * 100.0, 0.0, 100.0)
    if goal_type == "행동형":
        return clamp((current / target) * 100.0, 0.0, 100.0) if target else 0.0
    return 0.0  # 범위유지형은 별도 계산(스냅샷)


def stage_and_internal(progress: float) -> tuple[int, float]:
    if progress >= 100:
        return 3, 100.0
    if progress < 33:
        return 1, clamp(progress / 33 * 100, 0, 100)
    if progress < 66:
        return 2, clamp((progress - 33) / 33 * 100, 0, 100)
    return 3, clamp((progress - 66) / 34 * 100, 0, 100)


def build_trajectory(template_id: str, goal_type: str, pid: str, start_month: str, target: float, start_value: float,
                      metrics_idx: pd.DataFrame, bundle: Bundle) -> list[dict[str, Any]]:
    idx0 = month_index(start_month)
    traj = []
    for mm in MONTHS[idx0:]:
        cur = metric_value_for_month(template_id, pid, mm, start_month, metrics_idx, bundle)
        prog = progress_for(goal_type, start_value, cur, target)
        traj.append({"month": mm, "current_value": cur, "progress": prog})
    return traj


def alpha_target(template: dict[str, Any], baseline: float, reference: float, alpha: float) -> float:
    lo, hi = bounds_of(template["safeBounds"])
    if goal_type_of(template) == "감소형":
        v = baseline - alpha * (baseline - reference)
    else:
        v = baseline + alpha * (reference - baseline)
    return clamp(v, lo, hi)


def compute_candidates_for_template(template: dict[str, Any], baseline: float, reference: float) -> dict[str, Any]:
    mode = template["difficultyPolicy"]["mode"]
    if mode == "alpha_interpolation":
        alphas = template["difficultyPolicy"]["alpha"]
        return {
            "가볍게": round(alpha_target(template, baseline, reference, alphas["light"]), 4),
            "표준": round(alpha_target(template, baseline, reference, alphas["standard"]), 4),
            "도전": round(alpha_target(template, baseline, reference, alphas["challenge"]), 4),
        }
    if mode in ("fixed_verified_units", "fixed_action_count"):
        return template["difficultyPolicy"]["presets"]
    if mode == "user_direct_input":
        ex = template.get("exampleInstance", {})
        std = ex.get("targetAmount", 1_000_000)
        return {"가볍게": round(std * 0.6, -4), "표준": std, "도전": round(std * 1.5, -4)}
    return {}


def baseline_reference(template_id: str, pid: str, start_month: str, metrics_idx: pd.DataFrame,
                        metrics_df: pd.DataFrame, profiles: dict[str, Any], bundle: Bundle) -> tuple[float, float]:
    cohort = profiles[pid]["cohort"]
    peers = metrics_df[(metrics_df["month"] == start_month) & (metrics_df["persona_id"].map(lambda p: profiles[p]["cohort"]) == cohort)]
    if template_id == "GOAL-SAVE-RATE":
        idx = month_index(start_month)
        trailing = MONTHS[max(0, idx - 2): idx + 1]
        vals = [metrics_idx.loc[(pid, mm)]["saving_rate"] for mm in trailing if (pid, mm) in metrics_idx.index]
        vals = [v for v in vals if v is not None and not pd.isna(v)]
        baseline = float(np.mean(vals)) if vals else 0.0
        ref = float(peers["saving_rate"].quantile(0.75)) if len(peers) else baseline
        return baseline, clamp(ref, -1.0, 1.0)
    if template_id == "GOAL-SAVE-EMERGENCY":
        baseline = metric_value_for_month(template_id, pid, start_month, start_month, metrics_idx, bundle)
        ref = float(peers["emergency_months"].quantile(0.75)) if len(peers) else baseline
        return baseline, min(ref, 6.0)
    if template_id == "GOAL-SPEND-SUBSCRIPTION-CUT":
        baseline = subscription_month_spend(bundle, start_month)
        ref = baseline * 0.5
        return baseline, max(0.0, ref)
    return 0.0, 0.0


@dataclass
class GoalSeqCounter:
    n: int = 0

    def next(self, pid: str) -> str:
        self.n += 1
        return f"{pid}-GOAL-{self.n:04d}"


def build_goals(bundles: list[Bundle], metrics_df: pd.DataFrame, profiles: dict[str, Any],
                 templates: list[dict[str, Any]], n_scale: int,
                 lump_min_full: int = GOAL_HISTORY_LUMP_MIN_FULL) -> dict[str, pd.DataFrame]:
    metrics_idx = metrics_df.set_index(["persona_id", "month"])
    tpl_by_id = {t["templateId"]: t for t in templates}
    latest_month = MONTHS[-1]
    seq = GoalSeqCounter()

    active_rows: list[dict[str, Any]] = []
    history_rows: list[dict[str, Any]] = []
    candidate_rows: list[dict[str, Any]] = []
    boss_rows: list[dict[str, Any]] = []
    raid_rows: list[dict[str, Any]] = []

    lump_quota = max(3, round(lump_min_full * n_scale / FULL_SCALE_N))
    lump_achievers = 0
    forced_lump_pids: list[str] = []

    def months_available_for(pid: str) -> int:
        return int(metrics_idx.loc[(pid, latest_month)]["months_available"])

    def eligible(template: dict[str, Any], pid: str) -> bool:
        req_months = template["minimumData"].get("requiredMonths", 0)
        if months_available_for(pid) < req_months:
            return False
        tid = template["templateId"]
        if tid == "GOAL-INVEST-START":
            return not profiles[pid]["invest_participation"]
        if tid == "GOAL-INVEST-CHECKUP":
            return bool(profiles[pid]["invest_participation"])
        return True

    def add_boss_rows(goal_id: str, pid: str, template_id: str, progress: float, source_table: str,
                       start_month: str, achieved_month: Optional[str]) -> None:
        template = tpl_by_id[template_id]
        stage_now, internal_now = stage_and_internal(progress)
        for boss in template.get("bossSet", []):
            st = boss["stage"]
            cleared = st < stage_now or (st == stage_now and progress >= 100)
            boss_rows.append({
                "goal_id": goal_id, "persona_id": pid, "template_id": template_id, "stage": st,
                "boss_template_id": boss["bossTemplateId"], "boss_name": boss["name"],
                "cleared": bool(cleared), "hp_remaining_pct": 0.0 if cleared else round(100 - internal_now, 1) if st == stage_now else 100.0,
                "source_table": source_table,
            })

    def add_raid_log(goal_id: str, pid: str, template_id: str, trajectory: list[dict[str, Any]], joined_at: date) -> None:
        best_progress = 0.0
        attempt_no = 0
        rng = rng_for(pid, goal_id, "raid")
        for point in trajectory:
            mm = point["month"]
            progress = point["progress"]
            stage_now, internal_now = stage_and_internal(progress)
            prev_best_stage, _ = stage_and_internal(best_progress)
            n_retries = rng.randint(1, 3)
            y, mo = int(mm[:4]), int(mm[5:7])
            last_day = monthrange(y, mo)[1]
            sync_day = min(last_day, DEMO_DATE.day) if mm == PARTIAL_MONTH else last_day
            sync_date = date(y, mo, sync_day)
            if sync_date < joined_at:
                sync_date = joined_at
            for r in range(n_retries):
                attempt_no += 1
                is_last = r == n_retries - 1
                reached_progress = progress if is_last else max(0.0, progress - rng.uniform(2, 8))
                stage_r, internal_r = stage_and_internal(reached_progress)
                if is_last and progress >= 100 and best_progress < 100:
                    result = "goal_complete"
                elif is_last and stage_now > prev_best_stage:
                    result = "stage_clear"
                else:
                    result = "retry"
                best_progress = max(best_progress, reached_progress)
                raid_rows.append({
                    "goal_id": goal_id, "persona_id": pid, "attempt_no": attempt_no,
                    "attempt_at": sync_date, "stage": stage_r,
                    "progress_pct": round(reached_progress, 2),
                    "boss_hp_remaining_pct": round(100 - internal_r, 1),
                    "result": result, "best_progress_so_far": round(best_progress, 2),
                })

    for b in bundles:
        pid = b.pid
        joined_at = parse_ymd(b.profile["joined_at"])
        eligible_templates = [t for t in templates if eligible(t, pid)]

        # ---- goal_candidates: 모든 적격 템플릿에 대해 3후보 노출 ----
        for t in eligible_templates:
            tid = t["templateId"]
            if tid in SOLID_TRAJECTORY_TEMPLATES:
                baseline, reference = baseline_reference(tid, pid, latest_month, metrics_idx, metrics_df, profiles, b)
            else:
                baseline, reference = 0.0, 0.0
            candidates = compute_candidates_for_template(t, baseline, reference)
            candidate_rows.append({
                "persona_id": pid, "template_id": tid, "domain": t["domain"], "goal_type": t["goalType"],
                "baseline": round(baseline, 4), "reference": round(reference, 4),
                "candidates": json.dumps(candidates, ensure_ascii=False, default=str),
                "difficulty_mode": t["difficultyPolicy"]["mode"],
            })

        # ---- active_goals: ~55% 확률(쇼케이스 P0001은 강제 미설정) ----
        rng_act = rng_for(pid, "goal_activation")
        has_active = (pid != "P0001") and (rng_act.random() < 0.55) and len(eligible_templates) > 0
        if pid == "P0001":
            active_rows.append({
                "persona_id": pid, "goal_id": None, "template_id": None, "title": None, "status": "none",
                "domain": None, "goal_type": None, "user_given_name": None, "start_month": None,
                "start_value": None, "current_value": None, "target_value": None, "difficulty": None,
                "progress_pct": None, "best_progress_pct": None, "stage": None, "verification_source": None,
            })
        elif has_active:
            pick_pool = eligible_templates  # BEHAVIORAL_DEFERRED_TEMPLATES도 포함 — Phase B(퀘스트 생성 후)에서 진행률 백필
            template = pick_pool[rng_act.randrange(len(pick_pool))]
            tid = template["templateId"]
            start_idx = rng_act.randint(0, max(0, len(MONTHS) - 2))
            start_month = MONTHS[start_idx]
            if parse_ymd(f"{start_month}-01") < joined_at and joined_at.strftime("%Y-%m") in MONTHS:
                start_month = joined_at.strftime("%Y-%m")
            difficulty = rng_act.choice(["가볍게", "표준", "도전"])
            goal_id = seq.next(pid)

            if tid in SOLID_TRAJECTORY_TEMPLATES:
                baseline, reference = baseline_reference(tid, pid, start_month, metrics_idx, metrics_df, profiles, b)
                candidates = compute_candidates_for_template(template, baseline, reference)
                if tid == "GOAL-SAVE-LUMP":
                    ex = template.get("exampleInstance", {})
                    income = b.profile["monthly_income_krw"]
                    lo, hi = bounds_of(template["safeBounds"])
                    target = clamp(round(income * rng_act.uniform(1.0, 6.0), -4), lo, hi)
                    start_value = 0.0
                    user_given_name = b.profile.get("financial_goal") or ex.get("userGivenName", "목돈 모으기")
                elif tid == "GOAL-SAVE-AUTOSETUP":
                    target, start_value, user_given_name = 1.0, 0.0, None
                else:
                    target = candidates.get(difficulty, reference)
                    start_value = baseline
                    user_given_name = None
                trajectory = build_trajectory(tid, template["goalType"], pid, start_month, target, start_value, metrics_idx, b)
                last = trajectory[-1]
                progress = last["progress"]
                stage_now, _ = stage_and_internal(progress)
                best_progress = max(p["progress"] for p in trajectory)
                active_rows.append({
                    "persona_id": pid, "goal_id": goal_id, "template_id": tid, "title": template["title"],
                    "status": "active", "domain": template["domain"], "goal_type": template["goalType"],
                    "user_given_name": user_given_name, "start_month": start_month,
                    "start_value": round(start_value, 2), "current_value": round(last["current_value"], 2),
                    "target_value": round(target, 2), "difficulty": difficulty,
                    "progress_pct": round(progress, 2), "best_progress_pct": round(best_progress, 2),
                    "stage": stage_now, "verification_source": template["evidenceSource"],
                })
                add_boss_rows(goal_id, pid, tid, progress, "active", start_month, None)
                add_raid_log(goal_id, pid, tid, trajectory, joined_at)
            elif tid in BEHAVIORAL_DEFERRED_TEMPLATES:
                # Phase B에서 current_value/progress를 채운다(퀘스트/퀴즈 로그 필요)
                active_rows.append({
                    "persona_id": pid, "goal_id": goal_id, "template_id": tid, "title": template["title"],
                    "status": "active", "domain": template["domain"], "goal_type": template["goalType"],
                    "user_given_name": None, "start_month": start_month, "start_value": 0.0,
                    "current_value": 0.0, "target_value": float(template["difficultyPolicy"]["presets"][
                        {"가볍게": "light", "표준": "standard", "도전": "challenge"}[difficulty]]["count"]),
                    "difficulty": difficulty, "progress_pct": 0.0, "best_progress_pct": 0.0, "stage": 1,
                    "verification_source": template["evidenceSource"],
                })
                add_boss_rows(goal_id, pid, tid, 0.0, "active", start_month, None)
            elif tid == "GOAL-INVEST-START":
                active_rows.append({
                    "persona_id": pid, "goal_id": goal_id, "template_id": tid, "title": template["title"],
                    "status": "active", "domain": template["domain"], "goal_type": template["goalType"],
                    "user_given_name": None, "start_month": start_month, "start_value": 0.0,
                    "current_value": 0.0, "target_value": 1.0, "difficulty": difficulty,
                    "progress_pct": 0.0, "best_progress_pct": 0.0, "stage": 1,
                    "verification_source": template["evidenceSource"],
                })
                add_boss_rows(goal_id, pid, tid, 0.0, "active", start_month, None)
            else:  # 범위유지형 스냅샷(단순화 — raid_log 미생성, SPEC §8 재량)
                mrow = metrics_idx.loc[(pid, latest_month)]
                presets = template["difficultyPolicy"]["presets"][{"가볍게": "light", "표준": "standard", "도전": "challenge"}[difficulty]]
                if tid == "GOAL-SPEND-RATIO-RANGE":
                    cur_rate = mrow["consumption_rate"]
                    cur_rate = 0.0 if cur_rate is None or pd.isna(cur_rate) else float(cur_rate)
                    closeness = goodness_consumption(cur_rate)
                elif tid == "GOAL-SPEND-BUDGET-RANGE":
                    cur_rate = mrow["budget_usage_rate"]
                    cur_rate = 0.0 if cur_rate is None or pd.isna(cur_rate) else float(cur_rate)
                    closeness = 1.0 if cur_rate <= 1.0 else max(0.0, 1.0 - (cur_rate - 1.0))
                else:
                    cat = "카페/간식" if tid == "GOAL-SPEND-CAFE-RANGE" else "식비"
                    idx_now = month_index(latest_month)
                    trailing = MONTHS[max(0, idx_now - 3): idx_now]  # 이번 달 제외 최근 최대 3개월(기준선)
                    hist_vals = [float(-b.ledger[(b.ledger["month"] == mm) & (b.ledger["대분류"] == cat)]["금액"].sum()) for mm in trailing] or [0.0]
                    cat_baseline = float(np.mean(hist_vals)) if any(hist_vals) else 0.0
                    cat_current = float(-b.ledger[(b.ledger["month"] == latest_month) & (b.ledger["대분류"] == cat)]["금액"].sum())
                    lo_pct = template["safeBounds"]["minPercentOfBaseline"] / 100.0
                    hi_pct = template["safeBounds"]["maxPercentOfBaseline"] / 100.0
                    if cat_baseline <= 0:
                        closeness = 0.5
                    else:
                        ratio = cat_current / cat_baseline
                        closeness = 1.0 if lo_pct <= ratio <= hi_pct else max(0.0, 1.0 - abs(ratio - clamp(ratio, lo_pct, hi_pct)))
                closeness = closeness if closeness is not None else 0.5
                verified_units = round(presets["totalUnits"] * clamp(closeness, 0.1, 1.0))
                progress = clamp(verified_units / presets["totalUnits"] * 100, 0, 100)
                stage_now, _ = stage_and_internal(progress)
                active_rows.append({
                    "persona_id": pid, "goal_id": goal_id, "template_id": tid, "title": template["title"],
                    "status": "active", "domain": template["domain"], "goal_type": template["goalType"],
                    "user_given_name": None, "start_month": start_month, "start_value": None,
                    "current_value": verified_units, "target_value": presets["totalUnits"], "difficulty": difficulty,
                    "progress_pct": round(progress, 2), "best_progress_pct": round(progress, 2), "stage": stage_now,
                    "verification_source": template["evidenceSource"],
                })
                add_boss_rows(goal_id, pid, tid, progress, "active", start_month, None)
        else:
            active_rows.append({
                "persona_id": pid, "goal_id": None, "template_id": None, "title": None, "status": "none",
                "domain": None, "goal_type": None, "user_given_name": None, "start_month": None,
                "start_value": None, "current_value": None, "target_value": None, "difficulty": None,
                "progress_pct": None, "best_progress_pct": None, "stage": None, "verification_source": None,
            })

        # ---- goal_history: 회고적 완료 이력(백필 레이어, G22) ----
        if pid == "P0001":
            continue  # 쇼케이스: 메인퀘 이력 없음(시연 전 상태)
        rng_hist = rng_for(pid, "goal_history")
        days_since_join = (DEMO_DATE - joined_at).days
        if days_since_join < 30:
            continue
        wants_history = rng_hist.random() < 0.30
        force_lump = lump_achievers < lump_quota
        if not (wants_history or force_lump):
            continue
        solid_list = sorted(SOLID_TRAJECTORY_TEMPLATES)  # 해시 랜덤화로부터 결정적 순서 보장
        if force_lump:
            tid = "GOAL-SAVE-LUMP"
        else:
            tid = rng_hist.choice(solid_list)
        template = tpl_by_id[tid]
        start_month = joined_at.strftime("%Y-%m") if joined_at.strftime("%Y-%m") in MONTHS else MONTHS[0]
        baseline, reference = baseline_reference(tid, pid, start_month, metrics_idx, metrics_df, profiles, b)

        if tid == "GOAL-SAVE-LUMP":
            traj_full = build_trajectory(tid, "증가형", pid, start_month, 1.0, 0.0, metrics_idx, b)
            values = [p["current_value"] for p in traj_full]
            max_val = max(values) if values else 0.0
            if max_val < 100_000:
                continue
            target = max(100_000.0, round(max_val * rng_hist.uniform(0.7, 0.95), -4))
            start_value = 0.0
            user_given_name = b.profile.get("financial_goal") or "목돈 모으기"
        elif tid == "GOAL-SAVE-AUTOSETUP":
            target, start_value, user_given_name = 1.0, 0.0, None
        elif tid == "GOAL-SPEND-SUBSCRIPTION-CUT":
            values = [subscription_month_spend(b, mm) for mm in MONTHS[month_index(start_month):]]
            if not values or max(values) <= 0:
                continue
            min_val = min(values)
            target = round(min_val * 1.1, -3)
            start_value = baseline
            user_given_name = None
        else:  # GOAL-SAVE-RATE / GOAL-SAVE-EMERGENCY
            traj_full = build_trajectory(tid, "증가형", pid, start_month, 1e9, 0.0, metrics_idx, b)
            values = [p["current_value"] for p in traj_full]
            max_val = max(values) if values else 0.0
            if max_val <= 0:
                continue
            target = round(max_val * rng_hist.uniform(0.75, 0.95), 4)
            start_value = baseline
            user_given_name = None

        trajectory = build_trajectory(tid, template["goalType"], pid, start_month, target, start_value, metrics_idx, b)
        achieved_point = next((p for p in trajectory if p["progress"] >= 100.0), None)
        if achieved_point is None:
            continue
        achieved_month = achieved_point["month"]
        y, mo = int(achieved_month[:4]), int(achieved_month[5:7])
        last_day = monthrange(y, mo)[1]
        achieved_day = min(last_day, DEMO_DATE.day) if achieved_month == PARTIAL_MONTH else last_day
        achieved_at = date(y, mo, achieved_day)
        if achieved_at < joined_at:
            continue

        goal_id = seq.next(pid)
        history_rows.append({
            "persona_id": pid, "goal_id": goal_id, "template_id": tid, "title": template["title"],
            "domain": template["domain"], "goal_type": template["goalType"], "user_given_name": user_given_name,
            "start_month": start_month, "start_value": round(start_value, 2),
            "target_value": round(target, 2), "achieved_at": achieved_at,
            "joined_at": joined_at, "verification_source": template["evidenceSource"],
        })
        trimmed_traj = [p for p in trajectory if p["month"] <= achieved_month]
        add_boss_rows(goal_id, pid, tid, 100.0, "history", start_month, achieved_month)
        add_raid_log(goal_id, pid, tid, trimmed_traj, joined_at)
        if tid == "GOAL-SAVE-LUMP":
            lump_achievers += 1
            forced_lump_pids.append(pid)

    return {
        "active_goals": pd.DataFrame(active_rows),
        "goal_history": pd.DataFrame(history_rows),
        "goal_candidates": pd.DataFrame(candidate_rows),
        "boss_instances": pd.DataFrame(boss_rows),
        "raid_log": pd.DataFrame(raid_rows),
        "_lump_achiever_pids": forced_lump_pids,
    }


# ==========================================================================
# STAGE 5 — quests (G4/G5/G7/G10/G23) : quest_log, reward_boxes, titles,
#           point_ledger/point_catalog, quiz_log
# ==========================================================================
QUEST_LOOKBACK_DAYS_FULL = 45  # 2,000명 스케일 기준 조회 창(스모크에서도 동일 — 인원과 무관한 상수)


def load_quest_templates() -> list[dict[str, Any]]:
    return json.loads((INPUTS_DIR / "templates" / "quest_templates.json").read_text(encoding="utf-8"))


def load_quiz_bank() -> list[dict[str, Any]]:
    return json.loads((INPUTS_DIR / "templates" / "quiz_bank.json").read_text(encoding="utf-8"))


def week_bounds(d: date) -> tuple[date, date]:
    start = d - timedelta(days=d.weekday())
    return start, start + timedelta(days=6)


def _cat_sum_upto(ledger: pd.DataFrame, mask: pd.Series) -> float:
    return float(-ledger.loc[mask, "금액"].sum())


# mydata_sync 퀘스트의 현재값을 ledger에서 직접 집계(§4 "검증값은 실제 ledger 집계와 정합")
def agg_meal_today(b: Bundle, d: date) -> tuple[float, float, str]:
    m = (b.ledger["dt"] == d) & (b.ledger["대분류"] == "식비")
    return _cat_sum_upto(b.ledger, m), 15000.0, "le"


def agg_total_today(b: Bundle, d: date) -> tuple[float, float, str]:
    m = (b.ledger["dt"] == d) & (b.ledger["cashflow_bucket"] == "소비")
    return _cat_sum_upto(b.ledger, m), 20000.0, "le"


def agg_clothes_month(b: Bundle, d: date) -> tuple[float, float, str]:
    month = f"{d.year:04d}-{d.month:02d}"
    m = (b.ledger["month"] == month) & (b.ledger["대분류"] == "패션/쇼핑") & (b.ledger["dt"] <= d)
    return _cat_sum_upto(b.ledger, m), 30000.0, "le"


def agg_transit_taxi_month(b: Bundle, d: date) -> tuple[float, float, str]:
    month = f"{d.year:04d}-{d.month:02d}"
    m = (b.ledger["month"] == month) & (b.ledger["대분류"] == "교통") & (b.ledger["소분류"] == "택시") & (b.ledger["dt"] <= d)
    return float(m.sum()), 0.0, "le"


def agg_stock_account(b: Bundle, d: date) -> tuple[float, float, str]:
    m = (b.ledger["cashflow_bucket"] == "투자") & (b.ledger["dt"] <= d)
    return (1.0 if m.any() else 0.0), 1.0, "ge"


def agg_save_50k_week(b: Bundle, d: date) -> tuple[float, float, str]:
    ws, _ = week_bounds(d)
    m = (b.ledger["cashflow_bucket"] == "저축") & (b.ledger["dt"] >= ws) & (b.ledger["dt"] <= d) & (b.ledger["rule_id"] != "savings:중도해지")
    return _cat_sum_upto(b.ledger, m), 50000.0, "ge"


def agg_weekly_deposit_count(b: Bundle, d: date) -> tuple[float, float, str]:
    ws, _ = week_bounds(d)
    m = (b.ledger["cashflow_bucket"] == "저축") & (b.ledger["dt"] >= ws) & (b.ledger["dt"] <= d) & (b.ledger["rule_id"] != "savings:중도해지")
    return float(m.sum()), 1.0, "ge"


def agg_cafe_week(b: Bundle, d: date) -> tuple[float, float, str]:
    ws, _ = week_bounds(d)
    m = (b.ledger["대분류"] == "카페/간식") & (b.ledger["dt"] >= ws) & (b.ledger["dt"] <= d)
    return _cat_sum_upto(b.ledger, m), 30000.0, "le"


def agg_dining_month(b: Bundle, d: date) -> tuple[float, float, str]:
    month = f"{d.year:04d}-{d.month:02d}"
    m = (b.ledger["month"] == month) & (b.ledger["대분류"] == "식비") & (b.ledger["dt"] <= d)
    budget_hint = max(100_000.0, b.profile.get("target_monthly_spend_krw", 700_000) * 0.15)
    return _cat_sum_upto(b.ledger, m), budget_hint, "le"


def agg_budget_today(b: Bundle, d: date) -> tuple[float, float, str]:
    current, _, _ = agg_total_today(b, d)
    days = monthrange(d.year, d.month)[1]
    daily_budget = (b.profile.get("target_monthly_spend_krw", 700_000) / days) * 0.9
    return current, daily_budget, "le"


def agg_sub_cancel_month(b: Bundle, d: date) -> tuple[float, float, str]:
    month = f"{d.year:04d}-{d.month:02d}"
    idx = MONTHS.index(month) if month in MONTHS else 0
    prev_month = MONTHS[idx - 1] if idx > 0 else month
    cur = b.ledger[(b.ledger["month"] == month) & (b.ledger["대분류"] == "생활") & (b.ledger["소분류"] == "서비스구독") & (b.ledger["dt"] <= d)]["내용"].nunique()
    prev = b.ledger[(b.ledger["month"] == prev_month) & (b.ledger["대분류"] == "생활") & (b.ledger["소분류"] == "서비스구독")]["내용"].nunique()
    return float(max(0, prev - cur)), 1.0, "ge"


def agg_invest_first_buy(b: Bundle, d: date) -> tuple[float, float, str]:
    m = (b.ledger["rule_id"] == "invest:dca") & (b.ledger["dt"] <= d)
    return float(m.sum()), 1.0, "ge"


QUEST_AGGREGATORS: dict[str, Callable[[Bundle, date], tuple[float, float, str]]] = {
    "QUEST-SUB-MEAL-15K": agg_meal_today,
    "QUEST-SUB-TOTAL-20K": agg_total_today,
    "QUEST-SUB-CLOTHES-30K": agg_clothes_month,
    "QUEST-SUB-TRANSIT-ONLY": agg_transit_taxi_month,
    "QUEST-SUB-STOCK-ACCOUNT": agg_stock_account,
    "QUEST-SUB-SAVE-50K": agg_save_50k_week,
    "QUEST-SAVE-WEEKLY-DEPOSIT": agg_weekly_deposit_count,
    "QUEST-CONSUME-CAFE-RANGE": agg_cafe_week,
    "QUEST-CONSUME-DINING-BUDGET": agg_dining_month,
    "QUEST-CONSUME-BUDGET-TODAY": agg_budget_today,
    "QUEST-CONSUME-SUB-CANCEL": agg_sub_cancel_month,
    "QUEST-INVEST-FIRST-BUY": agg_invest_first_buy,
}


def is_met(current: float, target: float, direction: str) -> bool:
    return current <= target if direction == "le" else current >= target


def build_quests(bundles: list[Bundle], active_goals_df: pd.DataFrame, quest_templates: list[dict[str, Any]],
                  quiz_bank: list[dict[str, Any]], lookback_days: int = QUEST_LOOKBACK_DAYS_FULL,
                  showcase_today_min: int = 8) -> dict[str, pd.DataFrame]:
    active_goal_by_pid = {row["persona_id"]: row for _, row in active_goals_df.iterrows() if row["status"] == "active"}

    quest_rows: list[dict[str, Any]] = []
    xp_events: list[dict[str, Any]] = []
    point_events: list[dict[str, Any]] = []
    reward_box_rows: list[dict[str, Any]] = []
    quiz_log_rows: list[dict[str, Any]] = []

    quiz_by_category: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for q in quiz_bank:
        quiz_by_category[q["category"]].append(q)
    all_quiz = quiz_bank

    goal_template_map = {t["templateId"]: t for t in load_goal_templates()}
    seq_box = 0
    seq_quest = 0
    showcase_friends = {f"P{n:04d}" for n in range(2, 14)}

    for b in bundles:
        pid = b.pid
        joined_at = parse_ymd(b.profile["joined_at"])
        window_start = max(joined_at, DEMO_DATE - timedelta(days=lookback_days))
        rng = rng_for(pid, "quests")
        activity_level = rng.uniform(0.35, 0.9)

        pool = [t for t in quest_templates if t["active"]]
        goal_row = active_goal_by_pid.get(pid)
        preferred_ids: list[str] = []
        if goal_row is not None and goal_row["template_id"] in goal_template_map:
            preferred_ids = goal_template_map[goal_row["template_id"]].get("questTemplateIds", [])
        preferred = [t for t in pool if t["questTemplateId"] in preferred_ids]

        running_balance = 0.0

        d = window_start
        force_today_complete = pid in showcase_friends  # 쇼케이스: P0002~P0013 오늘 퀘스트 이력 보장
        while d <= DEMO_DATE:
            is_today = d == DEMO_DATE
            day_rng = rng_for(pid, "quests", d.isoformat())
            do_activity = force_today_complete if is_today else (day_rng.random() < activity_level)
            if do_activity:
                n_today = day_rng.choice([1, 1, 2, 2, 3, 4]) if not (is_today and force_today_complete) else day_rng.choice([2, 3, 3, 4])
                source_pool = preferred if (preferred and day_rng.random() < 0.4) else pool
                chosen = day_rng.sample(source_pool, k=min(n_today, len(source_pool)))
                for t in chosen:
                    seq_quest += 1
                    qid = f"{pid}-Q{seq_quest:05d}"
                    tid = t["questTemplateId"]
                    duration = t["durationDays"]
                    due_date = d + timedelta(days=duration)
                    source = "build_follow" if (t.get("buildFollowEligible") and day_rng.random() < 0.3) else "ai_recommend"
                    evidence = t["evidenceSource"]

                    if evidence == "mydata_sync" and tid in QUEST_AGGREGATORS:
                        current, target, direction = QUEST_AGGREGATORS[tid](b, min(d, DEMO_DATE))
                        met = is_met(current, target, direction)
                        if is_today and force_today_complete:
                            status = "완료" if met else ("진행중" if due_date >= DEMO_DATE else "만료")
                        else:
                            status = "완료" if met else ("만료" if due_date < DEMO_DATE else "진행중")
                    elif evidence == "quiz":
                        quiz_pool = quiz_by_category.get(t["category"], []) or all_quiz
                        quiz = quiz_pool[day_rng.randrange(len(quiz_pool))] if quiz_pool else None
                        correct = day_rng.random() < 0.85
                        current, target = (1.0 if correct else 0.0), 1.0
                        status = "완료" if correct else ("만료" if due_date < DEMO_DATE and not is_today else "진행중")
                        if quiz is not None and (status == "완료" or is_today):
                            quiz_log_rows.append({
                                "persona_id": pid, "quiz_id": quiz["quiz_id"], "category": quiz["category"],
                                "date": d, "correct": bool(correct), "quest_instance_id": qid,
                            })
                    else:  # app_event
                        completed = day_rng.random() < 0.75
                        current, target = (1.0 if completed else 0.0), 1.0
                        if is_today and force_today_complete:
                            status = "완료" if completed else "진행중"
                        else:
                            status = "완료" if completed else ("만료" if due_date < DEMO_DATE else "참여가능")

                    completed_at = d if status == "완료" else None
                    row = {
                        "persona_id": pid, "quest_instance_id": qid, "template_id": tid, "category": t["category"],
                        "title": t["title"], "assigned_date": d, "due_date": due_date, "status": status,
                        "source": source, "evidence_source": evidence,
                        "current_value": round(current, 2), "target_value": round(target, 2),
                        "xp": t["reward"]["xp"] if status == "완료" else 0,
                        "point": t["reward"]["point"] if status == "완료" else 0,
                        "box": t["reward"]["box"] if status == "완료" else "none",
                        "completed_at": completed_at,
                        "linked_goal_id": goal_row["goal_id"] if (goal_row is not None and tid in preferred_ids) else None,
                    }
                    quest_rows.append(row)

                    if status == "완료":
                        xp_events.append({"persona_id": pid, "date": d, "xp": t["reward"]["xp"], "source": f"quest:{tid}"})
                        running_balance += t["reward"]["point"]
                        point_events.append({
                            "persona_id": pid, "date": d, "delta": t["reward"]["point"], "reason": f"quest_complete:{tid}",
                            "balance_after": running_balance, "event_type": "earn",
                        })
                        if t["reward"]["box"] != "none":
                            seq_box += 1
                            box_id = f"{pid}-BOX{seq_box:05d}"
                            contents_point = {"basic": 50, "premium": 150}.get(t["reward"]["box"], 30)
                            reward_box_rows.append({
                                "box_id": box_id, "persona_id": pid, "box_tier": t["reward"]["box"],
                                "source_quest_instance_id": qid, "granted_at": d,
                                "disclosed_contents": json.dumps({"point": contents_point}, ensure_ascii=False),
                                "status": "opened", "opened_at": d,
                            })
            d += timedelta(days=1)

        # 주간 회고 XP(학습퀘와 별개, misc 단계에서 실제 retrospectives 레코드 생성 — 여기선 XP만 선반영 방지)
    quest_log_df = pd.DataFrame(quest_rows)
    xp_events_df = pd.DataFrame(xp_events)
    point_ledger_df = pd.DataFrame(point_events)
    reward_boxes_df = pd.DataFrame(reward_box_rows)
    quiz_log_df = pd.DataFrame(quiz_log_rows)

    point_catalog_df = pd.DataFrame([
        {"item_id": "PT-COFFEE-3000", "name": "카페 아메리카노 3,000원 할인쿠폰", "category": "생활편의", "cost_point": 800},
        {"item_id": "PT-CONVENIENCE-2000", "name": "편의점 2,000원 상품권", "category": "생활편의", "cost_point": 500},
        {"item_id": "PT-FINCLASS-VOUCHER", "name": "금융교육 온라인 클래스 수강권", "category": "금융교육", "cost_point": 1200},
        {"item_id": "PT-DONATION-1000", "name": "1,000원 기부하기", "category": "기부", "cost_point": 300},
    ])
    return {
        "quest_log": quest_log_df,
        "reward_boxes": reward_boxes_df,
        "point_ledger": point_ledger_df,
        "point_catalog": point_catalog_df,
        "quiz_log": quiz_log_df,
        "_xp_events": xp_events_df,
    }


# ==========================================================================
# STAGE 6 — social (G1/G2/G11/G19/G21): friendships, friend_group_stats,
#           feed_events, streaks, app_sessions, sync_events
# ==========================================================================
SHOWCASE_FRIEND_IDS = [f"P{n:04d}" for n in range(2, 14)]  # P0002~P0013


def build_friendships(features_df: pd.DataFrame, profiles: dict[str, Any]) -> set[tuple[str, str]]:
    """스몰월드 친구 그래프 — 군집 내 확률 상향. P0001은 쇼케이스 12명으로 고정(SPEC §5)."""
    pids = [p for p in features_df["persona_id"].tolist() if p != "P0001"]
    cluster_of = dict(zip(features_df["persona_id"], features_df["cluster_id"]))
    edges: set[tuple[str, str]] = set()

    for pid in pids:
        rng = rng_for(pid, "friends")
        k_target = rng.randint(4, 10)
        same = [p for p in pids if p != pid and cluster_of.get(p) == cluster_of.get(pid)]
        other = [p for p in pids if p != pid and cluster_of.get(p) != cluster_of.get(pid)]
        rng.shuffle(same)
        rng.shuffle(other)
        n_same = min(len(same), max(1, round(k_target * 0.75)))
        n_other = min(len(other), max(0, k_target - n_same))
        for p in same[:n_same] + other[:n_other]:
            edges.add(tuple(sorted((pid, p))))

    for fid in SHOWCASE_FRIEND_IDS:
        if fid in profiles:
            edges.add(tuple(sorted(("P0001", fid))))
    return edges


def friendships_to_df(edges: set[tuple[str, str]]) -> pd.DataFrame:
    rows = []
    for a, b in sorted(edges):
        rng = rng_for(a, b, "friendship_meta")
        rows.append({
            "persona_a": a, "persona_b": b, "status": "active",
            "created_at": DEMO_DATE - timedelta(days=rng.randint(1, 150)),
        })
    return pd.DataFrame(rows)


def friend_list_of(pid: str, edges: set[tuple[str, str]]) -> list[str]:
    out = []
    for a, b in sorted(edges):  # set 순회는 해시랜덤화 영향을 받으므로 정렬 후 순회(결정성)
        if a == pid:
            out.append(b)
        elif b == pid:
            out.append(a)
    return out


def build_friend_group_stats(edges: set[tuple[str, str]], stats_df: pd.DataFrame, manifests: dict[str, Any],
                              profiles: dict[str, Any], k_gate: int = FRIEND_GROUP_K_GATE) -> pd.DataFrame:
    """친구 그룹 집계 — k<10이면 어떤 집계값도 노출하지 않는다(친구그룹 k-익명성 정책, G21)."""
    latest_month = MONTHS[-1]
    stats_latest = stats_df[stats_df["month"] == latest_month].set_index("persona_id")
    all_pids = list(profiles.keys())
    rows = []
    for pid in all_pids:
        friends = friend_list_of(pid, edges)
        k = len(friends)
        if k < k_gate:
            rows.append({
                "persona_id": pid, "friend_count": k, "locked": True,
                "scored_friend_count": None,
                "avg_defense_score": None, "avg_saving_score": None, "avg_invest_score": None,
                "top_savings_product": None, "top_savings_product_share": None,
            })
            continue
        # NaN 가드: stats의 스코어는 여윳돈<=0인 달에 None(→float64 컬럼에서 NaN)이 된다.
        # `is not None`은 NaN을 걸러내지 못하므로(NaN is not None == True) 반드시 pd.notna로 판정한다.
        # 한 명이라도 NaN이 섞이면 np.mean이 NaN이 되어 그룹 통계 전체가 오염된다.
        def scored(col: str) -> list[float]:
            return [float(stats_latest.loc[f][col]) for f in friends
                    if f in stats_latest.index and pd.notna(stats_latest.loc[f][col])]

        defense_vals = scored("defense_score")
        saving_vals = scored("saving_score")
        invest_vals = scored("invest_score")
        products = [manifests.get(f, {}).get("savings_product") for f in friends if manifests.get(f, {}).get("savings_product")]
        top_product, top_share = None, None
        if products:
            counts = pd.Series(products).value_counts()
            top_product = counts.index[0]
            top_share = round(float(counts.iloc[0]) / len(products), 3)
        rows.append({
            "persona_id": pid, "friend_count": k, "locked": False,
            # 스코어가 정의된 친구 수(여윳돈<=0이라 스탯이 없는 친구는 평균에서 제외된다)
            "scored_friend_count": len(defense_vals),
            "avg_defense_score": round(float(np.mean(defense_vals)), 1) if defense_vals else None,
            "avg_saving_score": round(float(np.mean(saving_vals)), 1) if saving_vals else None,
            "avg_invest_score": round(float(np.mean(invest_vals)), 1) if invest_vals else None,
            "top_savings_product": top_product, "top_savings_product_share": top_share,
        })
    return pd.DataFrame(rows)


def build_streaks(bundles: list[Bundle], quest_log_df: pd.DataFrame, metrics_df: pd.DataFrame,
                   edges: set[tuple[str, str]]) -> pd.DataFrame:
    """개인 연속일 / 저축 연속개월 / 친구 페어 연속일 스트릭(G11)."""
    rows = []
    completed = quest_log_df[quest_log_df["status"] == "완료"]
    active_days_by_pid: dict[str, set[date]] = defaultdict(set)
    for _, r in completed.iterrows():
        active_days_by_pid[r["persona_id"]].add(r["assigned_date"])

    def consecutive_run_ending(days: set[date], end: date) -> int:
        n = 0
        cur = end
        while cur in days:
            n += 1
            cur -= timedelta(days=1)
        return n

    def best_run(days: set[date]) -> int:
        if not days:
            return 0
        sorted_days = sorted(days)
        best = cur = 1
        for i in range(1, len(sorted_days)):
            if (sorted_days[i] - sorted_days[i - 1]).days == 1:
                cur += 1
                best = max(best, cur)
            else:
                cur = 1
        return best

    for b in bundles:
        pid = b.pid
        days = active_days_by_pid.get(pid, set())
        current = consecutive_run_ending(days, DEMO_DATE)
        best = max(best_run(days), current)
        rows.append({
            "streak_type": "personal_daily", "persona_id": pid, "partner_persona_id": None,
            "current_streak": current, "best_streak": best, "unit": "일",
        })

    for pid, g in metrics_df.groupby("persona_id"):
        g_sorted = g.sort_values("month")
        months_positive = g_sorted["saving_net_inflow_krw"] > 0
        current = 0
        for v in months_positive.iloc[::-1]:
            if v:
                current += 1
            else:
                break
        best = cur = 0
        for v in months_positive:
            if v:
                cur += 1
                best = max(best, cur)
            else:
                cur = 0
        rows.append({
            "streak_type": "saving_monthly", "persona_id": pid, "partner_persona_id": None,
            "current_streak": current, "best_streak": max(best, current), "unit": "개월",
        })

    for a, c in sorted(edges):  # set 순회 결정성 확보
        days_a = active_days_by_pid.get(a, set())
        days_c = active_days_by_pid.get(c, set())
        both = days_a & days_c
        current = consecutive_run_ending(both, DEMO_DATE)
        best = max(best_run(both), current)
        if best == 0:
            continue
        rows.append({
            "streak_type": "pair_daily", "persona_id": a, "partner_persona_id": c,
            "current_streak": current, "best_streak": best, "unit": "일",
        })
        rows.append({
            "streak_type": "pair_daily", "persona_id": c, "partner_persona_id": a,
            "current_streak": current, "best_streak": best, "unit": "일",
        })
    return pd.DataFrame(rows)


FEED_TEMPLATES = {
    "saving_score": "{name}가 저축 관리를 꾸준히 이어가고 있어요",
    "defense_score": "{name}가 소비 관리를 잘 해내고 있어요",
    "stage_clear": "{name}가 목표 레이드 단계를 클리어했어요",
}


def build_feed_events(edges: set[tuple[str, str]], stats_history_df: pd.DataFrame, raid_log_df: pd.DataFrame,
                       profiles: dict[str, Any], lookback_days: int = 14) -> pd.DataFrame:
    """친구의 행동 완료 이벤트(정확 금액 없이) + stat_delta(G19)."""
    rows = []
    window_start = DEMO_DATE - timedelta(days=lookback_days)
    sh = stats_history_df[stats_history_df["date"] >= window_start].sort_values(["persona_id", "date"])

    best_delta_by_pid: dict[str, dict[str, Any]] = {}
    for pid, g in sh.groupby("persona_id"):
        g = g.reset_index(drop=True)
        for col, key in (("saving_score", "saving_score"), ("defense_score", "defense_score")):
            deltas = g[col].diff()
            if deltas.isna().all():
                continue
            idx = deltas.idxmax()
            if pd.isna(idx):
                continue
            delta_val = deltas.loc[idx]
            if delta_val and delta_val >= 5:
                cur = best_delta_by_pid.get(pid)
                if cur is None or delta_val > cur["delta"]:
                    best_delta_by_pid[pid] = {"delta": float(delta_val), "date": g.loc[idx, "date"], "metric": key}

    stage_clear_by_pid: dict[str, dict[str, Any]] = {}
    if not raid_log_df.empty:
        clears = raid_log_df[raid_log_df["result"].isin(["stage_clear", "goal_complete"])]
        for pid, g in clears.groupby("persona_id"):
            last = g.sort_values("attempt_at").iloc[-1]
            stage_clear_by_pid[pid] = {"date": last["attempt_at"], "stage": int(last["stage"])}

    friend_map: dict[str, list[str]] = defaultdict(list)
    for a, c in sorted(edges):  # set 순회 결정성 확보
        friend_map[a].append(c)
        friend_map[c].append(a)

    for viewer, friends in friend_map.items():
        events_for_viewer = []
        for subj in friends:
            if subj in stage_clear_by_pid:
                info = stage_clear_by_pid[subj]
                events_for_viewer.append({
                    "viewer_persona_id": viewer, "subject_persona_id": subj, "event_type": "goal_stage_clear",
                    "message": FEED_TEMPLATES["stage_clear"].format(name=subj), "stat_delta": None,
                    "event_date": info["date"],
                })
            if subj in best_delta_by_pid:
                info = best_delta_by_pid[subj]
                events_for_viewer.append({
                    "viewer_persona_id": viewer, "subject_persona_id": subj, "event_type": f"stat_up:{info['metric']}",
                    "message": FEED_TEMPLATES[info["metric"]].format(name=subj), "stat_delta": round(info["delta"], 1),
                    "event_date": info["date"],
                })
        events_for_viewer.sort(key=lambda e: e["event_date"], reverse=True)
        rows.extend(events_for_viewer[:5])
    return pd.DataFrame(rows)


def build_app_sessions(bundles: list[Bundle]) -> pd.DataFrame:
    """가입일 이후 행동 모델(G1) — 일별 세션 수·길이."""
    rows = []
    for b in bundles:
        joined_at = parse_ymd(b.profile["joined_at"])
        d = joined_at
        while d <= DEMO_DATE:
            day_rng = rng_for(b.pid, "sessions", d.isoformat())
            if day_rng.random() < 0.8:
                n_sessions = day_rng.choice([1, 1, 2, 2, 3])
                total_minutes = round(sum(day_rng.uniform(0.5, 6.0) for _ in range(n_sessions)), 1)
                rows.append({"persona_id": b.pid, "date": d, "session_count": n_sessions, "total_minutes": total_minutes})
            d += timedelta(days=1)
    return pd.DataFrame(rows)


def build_sync_events(bundles: list[Bundle], app_sessions_df: pd.DataFrame) -> pd.DataFrame:
    """마이데이터 동기화 로그(G2) — 온보딩 최초 연결 + 세션과 연동된 주기 동기화."""
    rows = []
    sessions_by_pid = {pid: set(g["date"]) for pid, g in app_sessions_df.groupby("persona_id")}
    for b in bundles:
        pid = b.pid
        joined_at = parse_ymd(b.profile["joined_at"])
        rows.append({
            "persona_id": pid, "sync_at": datetime.combine(joined_at, datetime.min.time()).replace(hour=9),
            "sync_type": "onboarding_initial", "new_tx_count": int((b.ledger["dt"] <= joined_at).sum()),
        })
        session_days = sorted(sessions_by_pid.get(pid, set()))
        prev_date = joined_at
        for d in session_days:
            if d <= joined_at:
                continue
            new_count = int(((b.ledger["dt"] > prev_date) & (b.ledger["dt"] <= d)).sum())
            if new_count > 0:
                rng = rng_for(pid, "sync", d.isoformat())
                rows.append({
                    "persona_id": pid, "sync_at": datetime.combine(d, datetime.min.time()).replace(hour=rng.randint(7, 23)),
                    "sync_type": "periodic", "new_tx_count": new_count,
                })
            prev_date = d
    return pd.DataFrame(rows)


# ==========================================================================
# STAGE 4B — 행동형 목표(GOAL-INVEST-CHECKUP/GOAL-LEARN-FINANCE) 진행률 백필
# 퀘스트 로그 생성 후에만 계산 가능하므로 별도 패스로 분리.
# ==========================================================================
GOAL_QUEST_LINK = {
    "GOAL-INVEST-CHECKUP": ["QUEST-INVEST-DIVERSIFY-CHECK", "QUEST-INVEST-REPORT-READ", "QUEST-INVEST-RISK-CHECK"],
    "GOAL-LEARN-FINANCE": ["QUEST-LEARN-QUIZ3", "QUEST-SUB-ETF-QUIZ", "QUEST-SUB-QUIZ-STREAK7",
                           "QUEST-LEARN-SAVING-VS-DEPOSIT", "QUEST-LEARN-WEEKLY-RETRO", "QUEST-LEARN-DAILY-RECORD"],
}


def backfill_behavioral_goal_progress(active_goals_df: pd.DataFrame, boss_instances_df: pd.DataFrame,
                                       quest_log_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    active_goals_df = active_goals_df.copy()
    boss_instances_df = boss_instances_df.copy()
    completed = quest_log_df[quest_log_df["status"] == "완료"]
    for i, row in active_goals_df.iterrows():
        tid = row["template_id"]
        if tid not in GOAL_QUEST_LINK:
            continue
        qt_ids = set(GOAL_QUEST_LINK[tid])
        cnt = int(len(completed[(completed["persona_id"] == row["persona_id"]) & (completed["template_id"].isin(qt_ids))]))
        target = row["target_value"] or 1.0
        progress = clamp(cnt / target * 100.0, 0.0, 100.0)
        stage_now, internal_now = stage_and_internal(progress)
        active_goals_df.at[i, "current_value"] = float(cnt)
        active_goals_df.at[i, "progress_pct"] = round(progress, 2)
        active_goals_df.at[i, "best_progress_pct"] = round(progress, 2)
        active_goals_df.at[i, "stage"] = stage_now

        goal_id = row["goal_id"]
        mask = boss_instances_df["goal_id"] == goal_id
        for bi in boss_instances_df[mask].index:
            st = boss_instances_df.at[bi, "stage"]
            cleared = st < stage_now or (st == stage_now and progress >= 100)
            boss_instances_df.at[bi, "cleared"] = bool(cleared)
            boss_instances_df.at[bi, "hp_remaining_pct"] = 0.0 if cleared else (round(100 - internal_now, 1) if st == stage_now else 100.0)
    return active_goals_df, boss_instances_df


# ==========================================================================
# STAGE 7A — titles (G5)
# ==========================================================================
TITLE_CATALOG = [
    {"title_id": "TT-FIRST-STEP", "name": "첫 걸음 모험가", "criteria_desc": "퀘스트 1회 이상 완료"},
    {"title_id": "TT-DILIGENT", "name": "성실 모험가", "criteria_desc": "누적 완료 퀘스트 30회 이상"},
    {"title_id": "TT-SAVING-MASTER", "name": "저축의 달인", "criteria_desc": "저축 연속 3개월 이상 유지"},
    {"title_id": "TT-LEVEL-UP", "name": "레벨업 도전자", "criteria_desc": "레벨 5 이상 도달"},
    {"title_id": "TT-GOAL-ACHIEVER", "name": "첫 목표 달성자", "criteria_desc": "완료된 메인퀘 1건 이상"},
    {"title_id": "TT-BUDDY", "name": "든든한 친구", "criteria_desc": "친구 페어 스트릭 3일 이상"},
    {"title_id": "TT-QUIZ-KING", "name": "금융 퀴즈왕", "criteria_desc": "퀴즈 정답 10회 이상"},
    {"title_id": "TT-RETRO-WRITER", "name": "회고왕", "criteria_desc": "주간 회고 4건 이상 작성"},
]


def build_titles(quest_log_df: pd.DataFrame, goal_history_df: pd.DataFrame, streaks_df: pd.DataFrame,
                  final_stats_latest: pd.DataFrame, quiz_log_df: pd.DataFrame, retrospectives_df: pd.DataFrame,
                  all_pids: list[str]) -> dict[str, pd.DataFrame]:
    earned = []
    completed = quest_log_df[quest_log_df["status"] == "완료"]
    quest_counts = completed.groupby("persona_id").size()
    first_completed = completed.groupby("persona_id")["assigned_date"].min()
    saving_streak_best = streaks_df[streaks_df["streak_type"] == "saving_monthly"].set_index("persona_id")["best_streak"]
    pair_streak_best = streaks_df[streaks_df["streak_type"] == "pair_daily"].groupby("persona_id")["best_streak"].max()
    level_by_pid = final_stats_latest.set_index("persona_id")["level"] if "level" in final_stats_latest.columns else pd.Series(dtype=float)
    quiz_correct_counts = quiz_log_df[quiz_log_df["correct"]].groupby("persona_id").size() if not quiz_log_df.empty else pd.Series(dtype=int)
    goal_achievers = set(goal_history_df["persona_id"]) if not goal_history_df.empty else set()
    retro_counts = retrospectives_df.groupby("persona_id").size() if not retrospectives_df.empty else pd.Series(dtype=int)

    for pid in all_pids:
        if pid in quest_counts.index:
            earned.append({"persona_id": pid, "title_id": "TT-FIRST-STEP", "earned_at": first_completed.get(pid)})
        if quest_counts.get(pid, 0) >= 30:
            earned.append({"persona_id": pid, "title_id": "TT-DILIGENT", "earned_at": DEMO_DATE})
        if saving_streak_best.get(pid, 0) >= 3:
            earned.append({"persona_id": pid, "title_id": "TT-SAVING-MASTER", "earned_at": DEMO_DATE})
        if level_by_pid.get(pid, 1) >= 5:
            earned.append({"persona_id": pid, "title_id": "TT-LEVEL-UP", "earned_at": DEMO_DATE})
        if pid in goal_achievers:
            earned.append({"persona_id": pid, "title_id": "TT-GOAL-ACHIEVER", "earned_at": DEMO_DATE})
        if pair_streak_best.get(pid, 0) >= 3:
            earned.append({"persona_id": pid, "title_id": "TT-BUDDY", "earned_at": DEMO_DATE})
        if quiz_correct_counts.get(pid, 0) >= 10:
            earned.append({"persona_id": pid, "title_id": "TT-QUIZ-KING", "earned_at": DEMO_DATE})
        if retro_counts.get(pid, 0) >= 4:
            earned.append({"persona_id": pid, "title_id": "TT-RETRO-WRITER", "earned_at": DEMO_DATE})

    return {"title_catalog": pd.DataFrame(TITLE_CATALOG), "titles_earned": pd.DataFrame(earned)}


# ==========================================================================
# STAGE 7B — misc: routine_summaries, retrospectives, bookmarks,
#            privacy_settings, budgets, balance_monthly
# ==========================================================================
def detect_savings_schedule(bundle: Bundle) -> tuple[str, int]:
    """저축 자동이체 빈도 패턴을 ledger 날짜만으로 감지(상대 금액 미사용, G25)."""
    rows = bundle.ledger[bundle.ledger["rule_id"] == "savings:정기"]
    months_active = rows["month"].nunique()
    if len(rows) == 0:
        return "미감지", 0
    days_of_month = rows["dt"].apply(lambda d: d.day)
    weekdays = rows["dt"].apply(lambda d: d.weekday())
    if weekdays.nunique() == 1 and len(rows) >= 3:
        weekday_kr = ["월", "화", "수", "목", "금", "토", "일"][int(weekdays.iloc[0])]
        return f"매주 {weekday_kr}요일", months_active
    if days_of_month.std(ddof=0) <= 2.0:
        return f"매월 {int(days_of_month.mode().iloc[0])}일경", months_active
    return "수입 다음날", months_active


def build_routine_summaries(bundles: list[Bundle], metrics_df: pd.DataFrame) -> pd.DataFrame:
    latest_month = MONTHS[-1]
    metrics_idx = metrics_df.set_index(["persona_id", "month"])
    rows = []
    for b in bundles:
        pid = b.pid
        freq, months_active = detect_savings_schedule(b)
        saving_rate = None
        if (pid, latest_month) in metrics_idx.index:
            v = metrics_idx.loc[(pid, latest_month)]["saving_rate"]
            saving_rate = None if v is None or pd.isna(v) else round(float(v) * 100, 1)
        if months_active > 0:
            rows.append({
                "persona_id": pid, "routine": "자동저축", "frequency": freq,
                "ratio_pct": saving_rate, "maintained_months": int(months_active),
            })

        cafe_rows = b.ledger[b.ledger["대분류"] == "카페/간식"]
        total_disc = float(-b.ledger[(b.ledger["cashflow_bucket"] == "소비") & (~b.ledger["is_essential"])]["금액"].sum()) or 1.0
        n_months_obs = b.ledger["month"].nunique()
        if len(cafe_rows) >= 3 and n_months_obs > 0:
            weekly_count = round(len(cafe_rows) / max(1, n_months_obs) / 4.33, 1)
            ratio_pct = round(float(-cafe_rows["금액"].sum()) / total_disc * 100, 1)
            rows.append({
                "persona_id": pid, "routine": "카페 방문", "frequency": f"주 {weekly_count}회",
                "ratio_pct": ratio_pct, "maintained_months": int(n_months_obs),
            })
    return pd.DataFrame(rows)


RETRO_TEMPLATE = "이번 주 소비 {spend:,.0f}원, 저축 {saving:,.0f}원을 기록했어요. {comment}"
RETRO_COMMENTS_GOOD = ["예산 안에서 잘 관리했어요.", "저축 루틴을 잘 지켰어요.", "지난 주보다 안정적이었어요."]
RETRO_COMMENTS_WATCH = ["다음 주엔 카페/외식 지출을 조금 줄여봐요.", "예산 사용률이 조금 높았어요.", "무리하지 않는 선에서 다시 점검해봐요."]
USER_NOTE_SAMPLES = ["생각보다 잘 지켰다", "다음주엔 더 아껴보자", "이번주는 좀 풀렸다", None, None]


def build_retrospectives(bundles: list[Bundle]) -> pd.DataFrame:
    rows = []
    for b in bundles:
        joined_at = parse_ymd(b.profile["joined_at"])
        rng = rng_for(b.pid, "retro")
        week_start = joined_at - timedelta(days=joined_at.weekday())
        while week_start <= DEMO_DATE:
            week_end = week_start + timedelta(days=6)
            wd = b.ledger[(b.ledger["dt"] >= week_start) & (b.ledger["dt"] <= min(week_end, DEMO_DATE))]
            spend = float(-wd[wd["cashflow_bucket"] == "소비"]["금액"].sum())
            saving = float(-wd[wd["cashflow_bucket"] == "저축"]["금액"].sum())
            if len(wd) == 0:
                week_start += timedelta(days=7)
                continue
            comment = rng.choice(RETRO_COMMENTS_GOOD) if saving > 0 else rng.choice(RETRO_COMMENTS_WATCH)
            rows.append({
                "persona_id": b.pid, "week_start": week_start, "week_end": week_end,
                "ai_draft_text": RETRO_TEMPLATE.format(spend=spend, saving=saving, comment=comment),
                "user_note": rng.choice(USER_NOTE_SAMPLES),
            })
            week_start += timedelta(days=7)
    return pd.DataFrame(rows)


def build_bookmarks(profiles: dict[str, Any], goal_history_df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    achievers = goal_history_df["persona_id"].unique().tolist() if not goal_history_df.empty else []
    for pid in profiles:
        rng = rng_for(pid, "bookmarks")
        candidates = [a for a in achievers if a != pid]
        if not candidates or rng.random() > 0.3:
            continue
        n = min(len(candidates), rng.randint(1, 2))
        for target in rng.sample(candidates, k=n):
            rows.append({"persona_id": pid, "bookmarked_persona_id": target, "bookmarked_at": DEMO_DATE - timedelta(days=rng.randint(0, 30))})
    return pd.DataFrame(rows)


def build_privacy_settings(profiles: dict[str, Any]) -> pd.DataFrame:
    rows = []
    scopes = ["stats_visibility", "feed_visibility", "friend_compare_visibility", "goal_visibility"]
    for pid in profiles:
        rng = rng_for(pid, "privacy")
        row = {"persona_id": pid}
        for scope in scopes:
            row[scope] = "private" if rng.random() < 0.1 else "friends"
        rows.append(row)
    return pd.DataFrame(rows)


def build_budgets(bundles: list[Bundle], metrics_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    metrics_idx = metrics_df.set_index(["persona_id", "month"])
    monthly_rows = []
    daily_rows = []
    for b in bundles:
        pid = b.pid
        budget = float(b.profile.get("target_monthly_spend_krw") or 0)
        for m in MONTHS:
            if (pid, m) not in metrics_idx.index:
                continue
            row = metrics_idx.loc[(pid, m)]
            monthly_rows.append({
                "persona_id": pid, "month": m, "month_budget_krw": budget,
                "month_spend_krw": row["month_spend_krw"], "usage_rate": row["budget_usage_rate"],
            })
            y, mo = int(m[:4]), int(m[5:7])
            last_day = monthrange(y, mo)[1]
            end_day = min(last_day, DEMO_DATE.day) if m == PARTIAL_MONTH else last_day
            md = b.ledger[(b.ledger["month"] == m) & (b.ledger["cashflow_bucket"] == "소비")]
            spend_by_day = md.groupby(md["dt"].apply(lambda d: d.day))["금액"].sum()
            cum_spend = 0.0
            for day in range(1, end_day + 1):
                cum_spend += float(-spend_by_day.get(day, 0.0))
                remaining_days = max(1, last_day - day + 1)
                daily_budget = max(0.0, (budget - cum_spend)) / remaining_days
                daily_rows.append({
                    "persona_id": pid, "date": date(y, mo, day), "month": m,
                    "cumulative_spend_krw": round(cum_spend, 0), "daily_budget_krw": round(daily_budget, 0),
                })
    return pd.DataFrame(monthly_rows), pd.DataFrame(daily_rows)


def build_balance_monthly(metrics_df: pd.DataFrame) -> pd.DataFrame:
    """총자산 곡선 — 절대 개설잔액은 L2 산출물(ledger/profile)에 노출되지 않으므로,
    관측 시작 시점(2026-01)을 0으로 둔 '누적 순자산 변화'로 근사한다(SPEC §8 재량, 최종
    응답에 한계로 명시). 저축/투자 계좌 간 이체는 자산 재배치일 뿐이므로 소득-소비(essential+
    discretionary)만 누적하고, 저축/투자 순유입은 누적에 포함하지 않는다(이미 소득에서 소비를
    뺀 값에 반영되어 있음 — 이중계산 방지).
    """
    rows = []
    for pid, g in metrics_df.sort_values("month").groupby("persona_id"):
        cum = 0.0
        for _, row in g.iterrows():
            month_net = row["income_month_krw"] - row["month_spend_krw"]
            cum += month_net
            rows.append({
                "persona_id": pid, "month": row["month"],
                "month_net_change_krw": round(month_net, 0),
                "cumulative_net_asset_change_krw": round(cum, 0),
            })
    return pd.DataFrame(rows)


# ==========================================================================
# 파이프라인 오케스트레이션
# ==========================================================================
@dataclass
class PipelineParams:
    bundles_dir: Path
    persona_limit: Optional[int] = None
    cluster_k: int = CLUSTER_K_FULL
    cluster_min_size: int = CLUSTER_MIN_SIZE_FULL
    goal_history_lump_min: int = GOAL_HISTORY_LUMP_MIN_FULL
    quest_lookback_days: int = QUEST_LOOKBACK_DAYS_FULL
    friend_group_k_gate: int = FRIEND_GROUP_K_GATE


def run_pipeline(params: PipelineParams) -> dict[str, Any]:
    bundles = load_bundles(params.bundles_dir, limit=params.persona_limit)
    profiles = {b.pid: b.profile for b in bundles}
    manifests = {b.pid: b.manifest for b in bundles}
    n = len(bundles)
    n_scale = n  # build_goals가 n_scale/FULL_SCALE_N 비율로 축소

    # Stage 1
    metrics_df, metrics_snapshot = compute_metrics_monthly(bundles)

    # Stage 2 (1차 — XP 없이)
    stats_df = compute_stats_monthly(metrics_df, profiles)
    level_rules_df = build_level_rules()

    # Stage 4 — goals (metrics/stats 기반, 퀘스트보다 먼저)
    goal_templates = load_goal_templates()
    goals = build_goals(bundles, metrics_df, profiles, goal_templates, n_scale=n_scale,
                         lump_min_full=params.goal_history_lump_min)

    # Stage 5 — quests (goal 연계, XP/포인트 이벤트 산출)
    quest_templates = load_quest_templates()
    quiz_bank = load_quiz_bank()
    quests = build_quests(bundles, goals["active_goals"], quest_templates, quiz_bank,
                           lookback_days=params.quest_lookback_days)
    quest_log_df = quests["quest_log"]

    # Stage 4B — 행동형 목표 진행률 백필
    active_goals_df, boss_instances_df = backfill_behavioral_goal_progress(
        goals["active_goals"], goals["boss_instances"], quest_log_df
    )

    # Stage 2 최종 — XP/레벨 합산 + 일별 스냅샷
    stats_df = attach_xp_and_level(stats_df, quests["_xp_events"], level_rules_df)
    stats_history_df = compute_stats_history_daily(bundles, metrics_df, stats_df, profiles, quests["_xp_events"], level_rules_df)

    # Stage 3 — features/cluster (최종 stats 사용)
    features_df = build_features(bundles, metrics_df, stats_df)
    features_df, cluster_profiles_df = compute_cluster(features_df, params.cluster_k, params.cluster_min_size)

    # Stage 6 — social
    edges = build_friendships(features_df, profiles)
    friendships_df = friendships_to_df(edges)
    friend_group_stats_df = build_friend_group_stats(edges, stats_df, manifests, profiles, k_gate=params.friend_group_k_gate)
    streaks_df = build_streaks(bundles, quest_log_df, metrics_df, edges)
    feed_events_df = build_feed_events(edges, stats_history_df, goals["raid_log"], profiles)
    app_sessions_df = build_app_sessions(bundles)
    sync_events_df = build_sync_events(bundles, app_sessions_df)

    # Stage 7 — misc
    routine_summaries_df = build_routine_summaries(bundles, metrics_df)
    retrospectives_df = build_retrospectives(bundles)
    bookmarks_df = build_bookmarks(profiles, goals["goal_history"])
    privacy_settings_df = build_privacy_settings(profiles)
    budgets_monthly_df, budgets_daily_df = build_budgets(bundles, metrics_df)
    balance_monthly_df = build_balance_monthly(metrics_df)

    # Stage 7A — titles (모든 산출물 완성 후)
    titles = build_titles(quest_log_df, goals["goal_history"], streaks_df, stats_df[stats_df["month"] == MONTHS[-1]],
                           quests["quiz_log"], retrospectives_df, list(profiles.keys()))

    tables: dict[str, pd.DataFrame] = {
        "metrics_monthly": metrics_df,
        "stats": stats_df,
        "stats_history": stats_history_df,
        "level_rules": level_rules_df,
        "features": features_df,
        "cluster_profiles": cluster_profiles_df,
        "friendships": friendships_df,
        "friend_group_stats": friend_group_stats_df,
        "feed_events": feed_events_df,
        "streaks": streaks_df,
        "app_sessions": app_sessions_df,
        "sync_events": sync_events_df,
        "active_goals": active_goals_df,
        "goal_history": goals["goal_history"],
        "goal_candidates": goals["goal_candidates"],
        "boss_instances": boss_instances_df,
        "raid_log": goals["raid_log"],
        "quest_log": quest_log_df,
        "reward_boxes": quests["reward_boxes"],
        "point_ledger": quests["point_ledger"],
        "point_catalog": quests["point_catalog"],
        "quiz_log": quests["quiz_log"],
        "title_catalog": titles["title_catalog"],
        "titles_earned": titles["titles_earned"],
        "routine_summaries": routine_summaries_df,
        "retrospectives": retrospectives_df,
        "bookmarks": bookmarks_df,
        "privacy_settings": privacy_settings_df,
        "budgets_monthly": budgets_monthly_df,
        "budgets_daily": budgets_daily_df,
        "balance_monthly": balance_monthly_df,
    }
    return {
        "bundles": bundles, "profiles": profiles, "manifests": manifests, "edges": edges,
        "tables": tables, "metrics_snapshot": metrics_snapshot,
        "goal_templates": goal_templates, "quest_templates": quest_templates, "quiz_bank": quiz_bank,
        "lump_achiever_pids": goals["_lump_achiever_pids"],
    }


def write_all_outputs(result: dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, df in result["tables"].items():
        write_parquet(df, out_dir, name)
    write_json(result["metrics_snapshot"], out_dir, "metrics_monthly_snapshot")
    write_json(result["goal_templates"], out_dir, "goal_templates")
    write_json(result["quest_templates"], out_dir, "quest_templates")
    write_json(result["quiz_bank"], out_dir, "quiz_bank")


# ==========================================================================
# 쇼케이스 P0001 검증 (SPEC §5, 8항목)
# ==========================================================================
def run_showcase_checks(result: dict[str, Any]) -> list[tuple[str, bool, str]]:
    tables = result["tables"]
    profiles = result["profiles"]
    checks: list[tuple[str, bool, str]] = []

    p1 = profiles.get("P0001", {})
    checks.append(("① 대학생/알바 21세, joined_at=DEMO_DATE, 투자계좌 없음",
                    p1.get("age") == 21 and p1.get("archetype") == "대학생/알바" and
                    p1.get("joined_at") == DEMO_DATE.isoformat() and p1.get("invest_participation") is False,
                    f"age={p1.get('age')}, joined_at={p1.get('joined_at')}, invest={p1.get('invest_participation')}"))

    friends = friend_list_of("P0001", result["edges"])
    expected_friends = set(SHOWCASE_FRIEND_IDS)
    checks.append(("② 친구 정확히 12명(P0002~P0013)",
                    set(friends) == expected_friends and len(friends) == 12,
                    f"friends={sorted(friends)}"))

    qlog = tables["quest_log"]
    today_completed = qlog[(qlog["persona_id"].isin(SHOWCASE_FRIEND_IDS)) & (qlog["assigned_date"] == DEMO_DATE) & (qlog["status"] == "완료")]
    n_friends_today = today_completed["persona_id"].nunique()
    checks.append(("③ 친구 중 8명 이상 오늘 퀘스트 완료 이력",
                    n_friends_today >= 8, f"n={n_friends_today}"))

    ag1 = tables["active_goals"][tables["active_goals"]["persona_id"] == "P0001"]
    status_ok = len(ag1) == 1 and ag1.iloc[0]["status"] == "none"
    checks.append(("④ 메인퀘 미설정 상태(active_goals.status='none')", bool(status_ok),
                    f"status={ag1.iloc[0]['status'] if len(ag1) else 'MISSING'}"))

    gt_lump = [t for t in result["goal_templates"] if t["templateId"] == "GOAL-SAVE-LUMP"]
    checks.append(("⑤ '자금 모으기' 템플릿(GOAL-SAVE-LUMP) 존재(온보딩 시연용, 미활성 상태로만 확보)",
                    len(gt_lump) == 1, f"found={len(gt_lump)}"))

    fgs = tables["friend_group_stats"]
    fgs1 = fgs[fgs["persona_id"] == "P0001"]
    top_is_hana = len(fgs1) == 1 and not bool(fgs1.iloc[0]["locked"]) and str(fgs1.iloc[0]["top_savings_product"] or "").startswith("하나은행")
    checks.append(("⑥ 친구 그룹 인기장비 1위 = 하나은행 상품(k>=10 게이트 통과)",
                    bool(top_is_hana),
                    f"top={fgs1.iloc[0]['top_savings_product'] if len(fgs1) else 'MISSING'}, locked={fgs1.iloc[0]['locked'] if len(fgs1) else None}"))

    gh = tables["goal_history"]
    lump_achievers = gh[(gh["template_id"] == "GOAL-SAVE-LUMP") & (gh["persona_id"] != "P0001")]
    p1_feat = None
    feat_df = tables["features"].set_index("persona_id")
    if "P0001" in feat_df.index:
        p1_feat = feat_df.loc["P0001"]
    match_count = 0
    if p1_feat is not None:
        for pid in lump_achievers["persona_id"].unique():
            if pid in feat_df.index and profiles.get(pid, {}).get("cohort") == p1.get("cohort") and \
               profiles.get(pid, {}).get("archetype") == p1.get("archetype"):
                match_count += 1
    checks.append(("⑦ '자금 모으기' 달성 익명 모험가 후보 ≥3명(매칭도 높은 동일 아키타입/코호트)",
                    match_count >= 3, f"match_count={match_count}, total_lump_achievers={lump_achievers['persona_id'].nunique()}"))

    routine1 = tables["routine_summaries"][tables["routine_summaries"]["persona_id"] == "P0001"]
    no_raw_amount_cols = not any(c for c in routine1.columns if "krw" in c.lower() or "금액" in c)
    checks.append(("⑧ routine_summaries는 절대 금액 없이 비율/빈도/유지기간만 노출",
                    no_raw_amount_cols and len(routine1) > 0, f"columns={list(routine1.columns)}"))

    return checks


# ==========================================================================
# 스모크 검증 (20명 기준)
# ==========================================================================
def run_smoke_checks(result: dict[str, Any], params: PipelineParams) -> list[tuple[str, bool, str]]:
    checks: list[tuple[str, bool, str]] = []
    tables = result["tables"]

    # 1) 전 산출물 파일 존재 + 비어있지 않음(구조만 검증)
    empty_tables = [name for name, df in tables.items() if df is None or len(df) == 0]
    checks.append(("1. 전 산출물 테이블 존재 + 비어있지 않음",
                    len(empty_tables) == 0, f"empty={empty_tables}" if empty_tables else "all non-empty"))

    # 2) P0003 소비율 손계산 재현
    bundle_p3 = next((b for b in result["bundles"] if b.pid == "P0003"), None)
    recompute_ok = False
    detail = "P0003 not in sample"
    if bundle_p3 is not None:
        df = bundle_p3.ledger
        target_month = "2026-03"
        months3 = [m for m in MONTHS if MONTHS.index(m) <= MONTHS.index(target_month)][-3:]
        incomes = [float(df[(df["month"] == m) & (df["cashflow_bucket"] == "소득")]["금액"].sum()) for m in months3]
        income_3m_avg = float(np.mean(incomes))
        march = df[df["month"] == target_month]
        spend = march[march["cashflow_bucket"] == "소비"]
        essential_mask = spend.apply(lambda r: is_essential_pair(str(r["대분류"]), str(r["소분류"])), axis=1)
        essential = float(-spend[essential_mask]["금액"].sum())
        discretionary = float(-spend[~essential_mask]["금액"].sum())
        disposable = income_3m_avg - essential
        hand_rate = discretionary / disposable if disposable else None

        script_row = tables["metrics_monthly"][(tables["metrics_monthly"]["persona_id"] == "P0003") & (tables["metrics_monthly"]["month"] == target_month)]
        script_rate = float(script_row.iloc[0]["consumption_rate"]) if len(script_row) else None
        recompute_ok = (hand_rate is not None and script_rate is not None and abs(hand_rate - script_rate) < 1e-6)
        detail = f"hand={hand_rate}, script={script_rate}"
    checks.append(("2. metrics_monthly 스냅샷으로 P0003 2026-03 소비율 손계산 재현 일치", recompute_ok, detail))

    # 3) 쇼케이스 8항목
    showcase = run_showcase_checks(result)
    showcase_pass = all(ok for _, ok, _ in showcase)
    checks.append(("3. P0001 쇼케이스 항목 전체 통과", showcase_pass,
                    "; ".join(f"{name}={'OK' if ok else 'FAIL('+d+')'}" for name, ok, d in showcase)))

    # 4) 재실행 결정성(동일 파라미터로 파이프라인 재실행 후 핵심 테이블 해시 비교)
    result2 = run_pipeline(params)

    def table_hash(tables_dict: dict[str, pd.DataFrame]) -> str:
        h = hashlib.sha256()
        for name in sorted(tables_dict.keys()):
            df = tables_dict[name].copy()
            df = df.reindex(sorted(df.columns), axis=1)
            h.update(name.encode())
            h.update(pd.util.hash_pandas_object(df, index=False).values.tobytes())
        return h.hexdigest()

    hash1 = table_hash(tables)
    hash2 = table_hash(result2["tables"])
    checks.append(("4. 재실행 결정성(핵심 테이블 해시 동일)", hash1 == hash2, f"hash1={hash1[:12]}..., hash2={hash2[:12]}..."))

    # 5) quest_log mydata_sync 표본 3건 ledger 재검증
    qlog = tables["quest_log"]
    sync_rows = qlog[(qlog["evidence_source"] == "mydata_sync") & (qlog["template_id"].isin(QUEST_AGGREGATORS.keys()))]
    sample = sync_rows.sample(n=min(3, len(sync_rows)), random_state=SEED) if len(sync_rows) else sync_rows
    bundle_by_pid = {b.pid: b for b in result["bundles"]}
    sample_results = []
    all_match = True
    for _, row in sample.iterrows():
        b = bundle_by_pid[row["persona_id"]]
        recompute_current, recompute_target, _ = QUEST_AGGREGATORS[row["template_id"]](b, row["assigned_date"])
        match = abs(recompute_current - row["current_value"]) < 1e-6
        all_match = all_match and match
        sample_results.append(f"{row['persona_id']}/{row['template_id']}@{row['assigned_date']}: stored={row['current_value']}, recompute={recompute_current}, match={match}")
    checks.append(("5. quest_log mydata_sync 표본 3건 ledger 재검증 일치", all_match and len(sample) > 0,
                    " | ".join(sample_results)))

    return checks


def main() -> None:
    parser = argparse.ArgumentParser(description="FinMate3 v3 L3 파생 계산기")
    parser.add_argument("--bundles-dir", type=Path, default=DEFAULT_BUNDLES_DIR)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--persona-limit", type=int, default=None)
    parser.add_argument("--cluster-k", type=int, default=CLUSTER_K_FULL)
    parser.add_argument("--cluster-min-size", type=int, default=CLUSTER_MIN_SIZE_FULL)
    parser.add_argument("--goal-history-lump-min", type=int, default=GOAL_HISTORY_LUMP_MIN_FULL)
    parser.add_argument("--quest-lookback-days", type=int, default=QUEST_LOOKBACK_DAYS_FULL)
    parser.add_argument("--friend-group-k-gate", type=int, default=FRIEND_GROUP_K_GATE)
    parser.add_argument("--skip-smoke-checks", action="store_true")
    args = parser.parse_args()

    params = PipelineParams(
        bundles_dir=args.bundles_dir, persona_limit=args.persona_limit, cluster_k=args.cluster_k,
        cluster_min_size=args.cluster_min_size, goal_history_lump_min=args.goal_history_lump_min,
        quest_lookback_days=args.quest_lookback_days, friend_group_k_gate=args.friend_group_k_gate,
    )

    print(f"[l3_derive] bundles_dir={params.bundles_dir} out_dir={args.out_dir} persona_limit={params.persona_limit}")
    result = run_pipeline(params)
    write_all_outputs(result, args.out_dir)

    print("\n=== 산출 테이블 목록 + 행수 ===")
    for name, df in result["tables"].items():
        print(f"  {name}: {len(df)} rows, {len(df.columns)} cols")

    print("\n=== 쇼케이스 P0001 체크 ===")
    for name, ok, detail in run_showcase_checks(result):
        print(f"  [{'PASS' if ok else 'FAIL'}] {name} — {detail}")

    if not args.skip_smoke_checks:
        print("\n=== 스모크 검증 ===")
        for name, ok, detail in run_smoke_checks(result, params):
            print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
            print(f"         {detail}")


if __name__ == "__main__":
    # 결정성 방어선: set 순회는 코드에서 정렬해 고정했지만(edges/SOLID_TRAJECTORY_TEMPLATES 등),
    # 혹시 놓친 hash-randomization 의존을 방지하기 위해 PYTHONHASHSEED도 고정해 재실행한다.
    if os.environ.get("PYTHONHASHSEED") != "0":
        os.environ["PYTHONHASHSEED"] = "0"
        os.execv(sys.executable, [sys.executable] + sys.argv)
    if os.environ.get("L3_STAGE_TEST") == "1":
        pass  # 개발 중 스테이지별 임시 테스트는 git history 또는 별도 스크립트 참고
    else:
        main()

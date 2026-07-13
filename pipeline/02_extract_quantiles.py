#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
117 금융 합성데이터 — 연령 코호트별(20대/30대) 금액 분위수 추출.

inputs/quantiles/columns_spec.json에 정의된 (table, column) 97쌍의 스키마(단위/계열/
v1 카테고리 매핑)와 05_잔액정보 결측(센티널) 처리 규칙을 그대로 따르면서, 01_extract_cohort.py로
만든 20대/30대 물가반영 추출본(각 6개월 CSV, 이미 x1.1997 적용됨)을 코호트별로 풀링해
분위수를 산출하고 cohort 컬럼을 추가한다.

방법론:
  코호트당 데이터 규모가 크지 않아(20대/30대 각 수백만 행 — usecols로 필요 컬럼만 로드)
  pandas/numpy로 표본 전체에 대해 정확 분위수(linear interpolation)를 계산한다.

Sentinel 처리(columns_spec.json의 sentinel_rules를 그대로 적용):
  - 05_잔액정보: -99999999, -9999 값은 결측(미해당) 취급하여 모든 통계·분위수에서 제외.
  - 03_승인매출: sentinel 없음(0 = 정상적 무지출) — 필터 미적용.

분포 적합: scipy 설치 성공 시 lognorm/gamma(floc=0, KS statistic)으로 적합하되, 표본은
양수값에서 최대 200,000개로 제한, seed=42 고정 서브샘플로 재현성을 보장한다.

Dense 분위수 그리드: q = 0.001 ~ 0.999, step 0.001 (999점) — 생성기의 역CDF 샘플링용.
0/음수를 포함한 전체 정제된 분포(양수부만이 아님) 기준으로 산출한다.

실행: python3 pipeline/02_extract_quantiles.py [--cohort 20s|30s] [--table 03|05]
  인자 없이 실행하면 4개 조합(20s x 03, 20s x 05, 30s x 03, 30s x 05)을 순차 처리한다.
  --cohort/--table로 단일 조합만 실행할 수 있어(진행상황 로그를 남기며 백그라운드 분할
  실행) 여러 프로세스를 동시에 띄울 수도 있다. 이 경우 --merge로 부분 결과를 병합한다.

입력 위치:
  - inputs/quantiles/columns_spec.json (컬럼 스펙 + 센티널 규칙, 본 리포에 포함)
  - 01_extract_cohort.py의 출력(코호트별 물가반영 CSV). 기본 경로는
    outputs/extracted/<cohort>/이며 env EXTRACT_OUT_DIR(01과 동일 규칙) 또는
    COHORT_DIRS_OVERRIDE로 조정 가능.
"""
import argparse
import gc
import json
import os
import time
from pathlib import Path

import numpy as np
import pandas as pd

try:
    from scipy import stats
    HAVE_SCIPY = True
    SCIPY_VERSION = __import__("scipy").__version__
except ImportError:
    HAVE_SCIPY = False
    SCIPY_VERSION = None

REPO_ROOT = Path(__file__).resolve().parents[1]
INPUTS_DIR = Path(os.environ.get("INPUTS_DIR", REPO_ROOT / "inputs"))
COLUMNS_SPEC_PATH = Path(os.environ.get("COLUMNS_SPEC_PATH", INPUTS_DIR / "quantiles" / "columns_spec.json"))
OUT_DIR = Path(os.environ.get("QUANTILES_OUT_DIR", INPUTS_DIR / "quantiles"))
PARTIAL_DIR = Path(os.environ.get("QUANTILES_PARTIAL_DIR", REPO_ROOT / "outputs" / "_partial_quantiles"))

# 01_extract_cohort.py의 기본 출력 위치(EXTRACT_OUT_DIR과 동일 규칙)와 맞춘다.
_EXTRACT_OUT_DIR = os.environ.get("EXTRACT_OUT_DIR")
COHORT_DIRS = {
    "20s": Path(os.environ.get("COHORT_20S_DIR", _EXTRACT_OUT_DIR or (REPO_ROOT / "outputs" / "extracted" / "20s"))),
    "30s": Path(os.environ.get("COHORT_30S_DIR", _EXTRACT_OUT_DIR or (REPO_ROOT / "outputs" / "extracted" / "30s"))),
}
TABLE_SUBDIR = {
    "03_승인매출": "03.카드 승인매출정보",
    "05_잔액정보": "05.카드 잔액정보",
}
TABLE_FILE_SUFFIX = {
    "03_승인매출": "승인매출정보",
    "05_잔액정보": "잔액정보",
}
MONTHS = ["201807", "201808", "201809", "201810", "201811", "201812"]

QUANTILE_LEVELS = [0.01, 0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99]
DENSE_LEVELS = np.round(np.arange(0.001, 0.999 + 1e-9, 0.001), 3)  # 999 points
assert len(DENSE_LEVELS) == 999, len(DENSE_LEVELS)

CPI_FACTOR_APPLIED = 1.1997  # 입력 CSV에 이미 반영됨(2026 물가 기준) — 여기서는 재적용하지 않음
FIT_SAMPLE_MAX = 200_000
FIT_SEED = 42


def log(msg):
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def load_columns_spec():
    if not COLUMNS_SPEC_PATH.exists():
        raise SystemExit(
            f"오류: 컬럼 스펙 파일이 없습니다: {COLUMNS_SPEC_PATH}\n"
            "  inputs/quantiles/columns_spec.json (table/column/unit/family/v1_category_map 97행 "
            "+ 센티널 규칙)이 리포에 포함되어 있어야 합니다."
        )
    with open(COLUMNS_SPEC_PATH, encoding="utf-8") as f:
        spec = json.load(f)
    return spec


def load_schema_df(spec):
    return pd.DataFrame(spec["columns"])[["table", "column", "unit", "family", "v1_category_map"]]


def file_paths(cohort, table):
    d = COHORT_DIRS[cohort] / TABLE_SUBDIR[table]
    suffix = TABLE_FILE_SUFFIX[table]
    return [d / f"{m}_{suffix}.csv" for m in MONTHS]


def load_pooled(cohort, table, cols):
    frames = []
    total_rows = 0
    for fp in file_paths(cohort, table):
        if not fp.exists():
            raise SystemExit(
                f"오류: 코호트 입력 파일이 없습니다: {fp}\n"
                "  01_extract_cohort.py --cohort {cohort}를 먼저 실행하거나 COHORT_20S_DIR/"
                "COHORT_30S_DIR 환경변수로 위치를 지정하세요."
            )
        t0 = time.time()
        df = pd.read_csv(fp, usecols=cols, encoding="utf-8-sig")
        for c in cols:
            if df[c].dtype == object:
                df[c] = pd.to_numeric(df[c], errors="coerce")
            elif df[c].dtype != "float64":
                df[c] = df[c].astype("float64")
        frames.append(df)
        total_rows += len(df)
        log(f"  [{cohort}/{table}] {fp.name} 로드: {len(df):,}행 ({time.time()-t0:.1f}s)")
    pooled = pd.concat(frames, ignore_index=True)
    del frames
    gc.collect()
    log(f"  [{cohort}/{table}] 풀링 완료: 총 {total_rows:,}행")
    return pooled


def fit_distribution(v_pos):
    n_pos = len(v_pos)
    n_distinct = pd.Series(v_pos).nunique() if n_pos else 0
    if n_pos < 100 or n_distinct < 20:
        return {
            "fit_recommend": "적합생략(표본부족 또는 이산형)",
            "n_fit_sample": int(n_pos),
            "lognorm_ks": None, "gamma_ks": None,
            "lognorm_params": None, "gamma_params": None,
        }
    if n_pos > FIT_SAMPLE_MAX:
        rng = np.random.default_rng(FIT_SEED)
        idx = rng.choice(n_pos, size=FIT_SAMPLE_MAX, replace=False)
        sample = v_pos[idx]
    else:
        sample = v_pos

    ks_ln = ks_g = None
    lognorm_params = gamma_params = None
    try:
        shape, loc, scale = stats.lognorm.fit(sample, floc=0)
        ks_ln = stats.kstest(sample, "lognorm", args=(shape, loc, scale)).statistic
        lognorm_params = {"shape": float(shape), "loc": float(loc), "scale": float(scale)}
    except Exception as e:
        log(f"    lognorm fit 실패: {e}")
    try:
        a, gloc, gscale = stats.gamma.fit(sample, floc=0)
        ks_g = stats.kstest(sample, "gamma", args=(a, gloc, gscale)).statistic
        gamma_params = {"a": float(a), "loc": float(gloc), "scale": float(gscale)}
    except Exception as e:
        log(f"    gamma fit 실패: {e}")

    if ks_ln is None and ks_g is None:
        rec = "적합실패"
    elif ks_g is None or (ks_ln is not None and ks_ln <= ks_g):
        rec = "로그정규"
    else:
        rec = "감마"

    return {
        "fit_recommend": rec, "n_fit_sample": int(len(sample)),
        "lognorm_ks": ks_ln, "gamma_ks": ks_g,
        "lognorm_params": lognorm_params, "gamma_params": gamma_params,
    }


def process_column(series, apply_sentinel, sentinels):
    v = series.dropna()
    if apply_sentinel:
        for s in sentinels:
            v = v[v != s]
    n = len(v)
    if n == 0:
        stat = {"n_nonnull_nonsentinel": 0, "zero_pct": None, "positive_pct": None,
                 "min": None, "max": None}
        for q in QUANTILE_LEVELS:
            stat[f"p{str(int(q*100)).zfill(2)}"] = None
        dense_vals = np.full(len(DENSE_LEVELS), np.nan)
        fit = {"fit_recommend": None, "n_fit_sample": 0, "lognorm_ks": None,
               "gamma_ks": None, "lognorm_params": None, "gamma_params": None}
        return stat, dense_vals, fit

    arr = v.to_numpy(dtype="float64")
    zero_cnt = int((arr == 0).sum())
    pos_cnt = int((arr > 0).sum())
    stat = {
        "n_nonnull_nonsentinel": int(n),
        "zero_pct": zero_cnt / n,
        "positive_pct": pos_cnt / n,
        "min": float(arr.min()),
        "max": float(arr.max()),
    }
    qs = np.quantile(arr, QUANTILE_LEVELS)
    for q, val in zip(QUANTILE_LEVELS, qs):
        stat[f"p{str(int(q*100)).zfill(2)}"] = float(val)

    dense_vals = np.quantile(arr, DENSE_LEVELS)

    if HAVE_SCIPY:
        v_pos = arr[arr > 0]
        fit = fit_distribution(v_pos)
    else:
        fit = {"fit_recommend": None, "n_fit_sample": 0, "lognorm_ks": None,
               "gamma_ks": None, "lognorm_params": None, "gamma_params": None}
    return stat, dense_vals, fit


COL_ORDER = [
    "table", "column", "unit", "family", "v1_category_map", "cohort",
    "n_nonnull_nonsentinel", "zero_pct", "positive_pct", "min", "max",
    "p01", "p05", "p10", "p25", "p50", "p75", "p90", "p95", "p99",
    "fit_recommend", "n_fit_sample", "lognorm_ks", "gamma_ks",
    "lognorm_params", "gamma_params",
]


def run_combo(cohort, table, meta_cols, sentinels):
    sub = meta_cols[meta_cols["table"] == table]
    cols = sub["column"].tolist()
    apply_sentinel = table == "05_잔액정보"
    log(f"=== {cohort} / {table}: {len(cols)}개 컬럼, 파일 로드 시작 ===")
    t0 = time.time()
    pooled = load_pooled(cohort, table, cols)
    n_rows_loaded = len(pooled)
    log(f"=== {cohort} / {table}: 로드 완료 {n_rows_loaded:,}행 ({time.time()-t0:.1f}s) ===")

    result_rows = []
    dense_rows = []
    for _, meta_row in sub.iterrows():
        c = meta_row["column"]
        tcol = time.time()
        stat, dense_vals, fit = process_column(pooled[c], apply_sentinel, sentinels)
        rec = {
            "table": table, "column": c, "unit": meta_row["unit"],
            "family": meta_row["family"], "v1_category_map": meta_row["v1_category_map"],
            "cohort": cohort,
        }
        rec.update(stat)
        rec.update(fit)
        result_rows.append(rec)
        for q, val in zip(DENSE_LEVELS, dense_vals):
            dense_rows.append({
                "cohort": cohort, "table": table, "column": c,
                "q": float(q), "value": None if np.isnan(val) else float(val),
            })
        log(f"    [{cohort}/{table}] {c}: n={stat['n_nonnull_nonsentinel']:,} "
            f"zero%={stat['zero_pct']} p50={stat.get('p50')} fit={fit.get('fit_recommend')} "
            f"({time.time()-tcol:.2f}s)")

    elapsed = time.time() - t0
    log(f"=== {cohort} / {table}: 전체 완료, {elapsed:.1f}s ===")
    del pooled
    gc.collect()
    return result_rows, dense_rows, {"rows_loaded": n_rows_loaded, "elapsed_sec": elapsed}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cohort", choices=["20s", "30s"], default=None)
    ap.add_argument("--table", choices=["03_승인매출", "05_잔액정보"], default=None)
    ap.add_argument("--merge", action="store_true", help="부분 결과 4개를 병합해 최종 출력 생성")
    args = ap.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    PARTIAL_DIR.mkdir(parents=True, exist_ok=True)

    spec = load_columns_spec()

    if args.merge:
        do_merge(spec)
        return

    meta_cols = load_schema_df(spec)
    sentinels = spec["sentinel_rules"]["sentinel_values_excluded_from_05_stats"]
    combos = []
    if args.cohort and args.table:
        combos = [(args.cohort, args.table)]
    elif args.cohort:
        combos = [(args.cohort, t) for t in ["03_승인매출", "05_잔액정보"]]
    elif args.table:
        combos = [(c, args.table) for c in ["20s", "30s"]]
    else:
        combos = [(c, t) for c in ["20s", "30s"] for t in ["03_승인매출", "05_잔액정보"]]

    timing = {}
    for cohort, table in combos:
        result_rows, dense_rows, tinfo = run_combo(cohort, table, meta_cols, sentinels)
        timing[f"{cohort}_{table}"] = tinfo
        tag = f"{cohort}_{table.split('_')[0]}"
        pd.DataFrame(result_rows).to_parquet(PARTIAL_DIR / f"stats_{tag}.parquet", index=False)
        pd.DataFrame(dense_rows).to_parquet(PARTIAL_DIR / f"dense_{tag}.parquet", index=False)
        with open(PARTIAL_DIR / f"timing_{tag}.json", "w", encoding="utf-8") as f:
            json.dump(tinfo, f, ensure_ascii=False, indent=2)
        log(f"부분 결과 저장: {tag}")

    log("전체 조합 처리 완료. --merge로 최종 산출물을 생성하세요.")


def do_merge(spec):
    tags = [f"{c}_{t.split('_')[0]}" for c in ["20s", "30s"] for t in ["03_승인매출", "05_잔액정보"]]
    stats_frames, dense_frames, timing = [], [], {}
    for tag in tags:
        sp = PARTIAL_DIR / f"stats_{tag}.parquet"
        dp = PARTIAL_DIR / f"dense_{tag}.parquet"
        tp = PARTIAL_DIR / f"timing_{tag}.json"
        if not sp.exists():
            log(f"경고: {sp} 없음 — 해당 조합 미실행")
            continue
        stats_frames.append(pd.read_parquet(sp))
        dense_frames.append(pd.read_parquet(dp))
        if tp.exists():
            with open(tp, encoding="utf-8") as f:
                timing[tag] = json.load(f)

    out_df = pd.concat(stats_frames, ignore_index=True)[COL_ORDER]
    out_path = OUT_DIR / "amount_quantiles_by_cohort.parquet"
    out_df.to_parquet(out_path, index=False)
    log(f"저장 완료: {out_path} ({len(out_df)}행)")

    dense_df = pd.concat(dense_frames, ignore_index=True)
    dense_path = OUT_DIR / "dense_quantiles_by_cohort.parquet"
    dense_df.to_parquet(dense_path, index=False)
    log(f"저장 완료: {dense_path} ({len(dense_df)}행)")

    write_meta(spec, timing)
    write_summary(out_df)


def write_meta(spec, timing):
    meta_cols = load_schema_df(spec)

    meta = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z") or time.strftime("%Y-%m-%dT%H:%M:%S") + "Z",
        "purpose": "columns_spec.json에 정의된 컬럼 스펙을 기준으로 20대/30대 코호트별 분위수를 산출",
        "columns_spec": str(COLUMNS_SPEC_PATH.relative_to(REPO_ROOT)) if COLUMNS_SPEC_PATH.is_relative_to(REPO_ROOT) else str(COLUMNS_SPEC_PATH),
        "sentinel_handling": spec["sentinel_rules"],
        "cpi_adjustment": {
            "applied_in_input": True,
            "factor": CPI_FACTOR_APPLIED,
            "note": "입력 CSV(01_extract_cohort.py 산출물)에 이미 x1.1997 적용됨. "
                    "본 스크립트는 추가 반영하지 않음 — 산출된 분위수 값 자체가 2026 물가 기준.",
        },
        "inputs": {
            cohort: {
                "dir": str(COHORT_DIRS[cohort]),
                "months": MONTHS,
                "tables": {
                    table: {
                        "n_columns": len(meta_cols[meta_cols["table"] == table]),
                        "rows_loaded": timing.get(f"{cohort}_{table.split('_')[0]}", {}).get("rows_loaded"),
                        "elapsed_sec": round(timing.get(f"{cohort}_{table.split('_')[0]}", {}).get("elapsed_sec", 0), 1),
                    }
                    for table in ["03_승인매출", "05_잔액정보"]
                },
            }
            for cohort in ["20s", "30s"]
        },
        "quantile_method": "numpy.quantile (exact linear interpolation), cohort x table x column 풀링된 6개월치 값 기준",
        "dense_grid": {"q_min": 0.001, "q_max": 0.999, "step": 0.001, "n_points": len(DENSE_LEVELS),
                        "basis": "전체 정제된 분포(0/음수 포함, 양수부만이 아님)"},
        "distribution_fit": {
            "scipy_available": HAVE_SCIPY,
            "scipy_version": SCIPY_VERSION,
            "method": "lognorm/gamma, floc=0, KS statistic" if HAVE_SCIPY else "scipy 미설치로 생략 — 전 컬럼 fit_recommend 등 null",
            "fit_sample_max": FIT_SAMPLE_MAX,
            "fit_sample_seed": FIT_SEED,
        },
        "row_counts": {"expected": 194, "cohorts": 2, "tables_columns": 97},
    }
    meta_path = OUT_DIR / "meta.json"
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
    log(f"저장 완료: {meta_path}")


def write_summary(out_df):
    def row_for(df, table, column, cohort=None):
        m = df[(df["table"] == table) & (df["column"] == column)]
        if cohort is not None:
            m = m[m["cohort"] == cohort]
        if len(m) == 0:
            return None
        return m.iloc[0]

    focus_cols = [
        ("03_승인매출", "이용금액_요식", "요식(식비)"),
        ("03_승인매출", "쇼핑_온라인_이용금액", "쇼핑_온라인"),
        ("03_승인매출", "납부_통신비이용금액", "납부_통신비"),
        ("03_승인매출", "이용금액_신용_B0M", "이용금액_신용(전체이용)"),
        ("03_승인매출", "이용금액_쇼핑", "이용금액_쇼핑(대분류)"),
        ("03_승인매출", "이용금액_교통", "이용금액_교통"),
        ("05_잔액정보", "잔액_B0M", "카드 잔액(B0M)"),
        ("05_잔액정보", "잔액_할부_B0M", "할부 잔액(B0M)"),
    ]

    def fmt(x):
        return f"{x:,.0f}" if x is not None and pd.notnull(x) else "-"

    def fmtpct(x):
        return f"{x*100:.1f}%" if x is not None and pd.notnull(x) else "-"

    lines = []
    lines.append("# 117 금융 합성데이터 — 코호트별(20대/30대) 분위수 요약\n")
    lines.append(f"생성 시각: {time.strftime('%Y-%m-%d %H:%M:%S %z')}\n")
    lines.append(
        "20대/30대 코호트(물가반영 x1.1997 이미 적용된 추출본 기준)의 중앙값(p50)·p75를 비교한다. "
        "단위는 원.\n"
    )
    lines.append("## 핵심 비교표\n")
    lines.append("| 컬럼 | 20대 p50 | 20대 p75 | 30대 p50 | 30대 p75 | 20대 zero% | 30대 zero% |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    for table, col, label in focus_cols:
        r20 = row_for(out_df, table, col, "20s")
        r30 = row_for(out_df, table, col, "30s")
        if r20 is None or r30 is None:
            continue
        lines.append(
            f"| {label} | {fmt(r20['p50'])} | {fmt(r20['p75'])} | "
            f"{fmt(r30['p50'])} | {fmt(r30['p75'])} | {fmtpct(r20['zero_pct'])} | {fmtpct(r30['zero_pct'])} |"
        )

    lines.append("\n## 전체 컬럼 상세(20대 vs 30대, n / zero% / p50 / p75 / p99)\n")
    lines.append("| table | column | cohort | n | zero% | p50 | p75 | p99 | fit_recommend |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---|")
    for _, r in out_df.sort_values(["table", "column", "cohort"]).iterrows():
        lines.append(
            f"| {r['table']} | {r['column']} | {r['cohort']} | {r['n_nonnull_nonsentinel']:,} | "
            f"{fmtpct(r['zero_pct'])} | {fmt(r['p50'])} | {fmt(r['p75'])} | {fmt(r['p99'])} | {r['fit_recommend']} |"
        )

    summary_path = OUT_DIR / "summary.md"
    with open(summary_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    log(f"저장 완료: {summary_path}")


if __name__ == "__main__":
    main()

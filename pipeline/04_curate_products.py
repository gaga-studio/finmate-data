# -*- coding: utf-8 -*-
"""은행수신상품.csv(2,780종)에서 20대 친화 저축상품 30~40종을
큐레이션해 inputs/bank_products_curated.csv를 생성한다 (하나은행 >= 8종 포함,
도전365적금/급여하나 통장/부자씨적금 필수 포함).

선정 기준(★가정, generation_manifest에 태깅):
- 적립식(목돈마련)=적금, 자유입출식(통장식) 중 파킹통장 특성(고금리) 상품, 청약(주택청약종합저축)
- 계약기간 <= 60개월(장기 목돈운용 정기예금·펀드성 상품 제외)
- 상품명/가입대상 조건에 시니어·장병·농어민·어린이·법인 전용 등 20대와 무관한 제약이
  있으면 감점, 청년/사회초년/도약/파킹 등 키워드가 있으면 가점
- 은행당 과도한 편중 방지를 위해 상한(하나은행 제외) 적용, 하나은행은 하한 보장

원천 데이터: 117 금융 합성데이터의 "1. 합성데이터/12.금융상품정보/은행수신상품.csv"가 필요하다.
이 파일은 본 리포에 포함되어 있지 않으므로 환경변수 RAW117_DIR로 "1. 합성데이터" 디렉터리
경로를 지정해야 한다(01_extract_cohort.py와 동일한 환경변수).

실행: RAW117_DIR="/path/to/1. 합성데이터" python3 pipeline/04_curate_products.py
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]


def _resolve_raw_dir() -> Path:
    raw = os.environ.get("RAW117_DIR")
    if not raw:
        sys.exit(
            "오류: 환경변수 RAW117_DIR이 설정되어 있지 않습니다.\n"
            "  117 금융 합성데이터의 '1. 합성데이터' 디렉터리(12.금융상품정보 서브폴더를 담은 루트)를 "
            "가리키도록 지정하세요.\n"
            "  예: RAW117_DIR='/path/to/1. 합성데이터' python3 pipeline/04_curate_products.py"
        )
    p = Path(raw)
    if not p.is_dir():
        sys.exit(f"오류: RAW117_DIR 경로가 존재하지 않거나 디렉터리가 아닙니다: {p}")
    return p


SRC = _resolve_raw_dir() / "12.금융상품정보" / "은행수신상품.csv"
OUT = Path(os.environ.get("BANK_PRODUCTS_OUT", REPO_ROOT / "inputs" / "bank_products_curated.csv"))

MUST_INCLUDE_HANA = ["도전365적금", "급여하나 통장", "부자씨적금"]

POSITIVE_KEYWORDS = [
    "청년", "사회초년", "도약", "Young", "영플러스", "MZ", "든든", "머니박스",
    "파킹", "세이프박스", "저금통", "기록통장", "짠테크", "첫", "취업이룸",
    "26주", "자유적금", "내맘", "타이밍", "미소드림",
]
NEGATIVE_KEYWORDS = [
    "시니어", "장병", "군인", "농어민", "어촌", "법인", "사업자", "당좌", "어린이",
    "청소년", "신혼", "전세", "지킴이", "퇴직", "연금", "주택연금", "보훈", "학군",
    "사관", "펫", "축구", "골프",
]

EXCLUDE_TERM_MONTHS = 60


def parse_term_months(min_s: str, max_s: str) -> tuple[float, float]:
    def parse_one(s: str, default: float) -> float:
        if not isinstance(s, str) or s in ("제한없음", "nan"):
            return default
        m = re.search(r"(\d+)", s)
        return float(m.group(1)) if m else default

    lo = parse_one(min_s, 0.0)
    hi = parse_one(max_s, 999.0)
    return lo, hi


def classify_type(row: pd.Series) -> str | None:
    mode = str(row["예금입출금방식"])
    name = str(row["상품명"])
    if "청약" in name:
        return "청약"
    if mode.startswith("3:"):
        return "적금"
    if mode.startswith("1:"):
        base = row["기본금리"] if pd.notna(row["기본금리"]) else 0.0
        pref = row["최대우대금리"] if pd.notna(row["최대우대금리"]) else 0.0
        is_parking_name = any(k in name for k in ["파킹", "세이프박스", "저금통", "머니박스", "기록통장", "든든"])
        if is_parking_name or (base + pref) >= 1.5:
            return "파킹"
    return None


def score_row(row: pd.Series, ptype: str) -> float:
    name = str(row["상품명"])
    score = 0.0
    if any(k in name for k in POSITIVE_KEYWORDS):
        score += 2.0
    if any(k in name for k in NEGATIVE_KEYWORDS):
        score -= 3.0
    cond = row.get("가입대상고객_조건")
    if isinstance(cond, str):
        if any(k in cond for k in ["청년", "만 19", "만19", "사회초년", "34세", "39세"]):
            score += 2.0
        if any(k in cond for k in ["법인", "사업자", "군", "농어민", "어촌", "보훈", "퇴직", "장병"]):
            score -= 3.0
    base = row["기본금리"] if pd.notna(row["기본금리"]) else 0.0
    pref = row["최대우대금리"] if pd.notna(row["최대우대금리"]) else 0.0
    total_rate = base + pref
    score += min(total_rate, 6.0) * 0.3
    lo, hi = parse_term_months(row["계약기간개월수_최소구간"], row["계약기간개월수_최대구간"])
    if hi <= 36:
        score += 1.0
    elif hi <= 60:
        score += 0.3
    if ptype == "청약":
        score += 0.5  # 청약 위주 방침 소폭 가점(다양성 확보)
    return score


def main() -> None:
    df = pd.read_csv(SRC, encoding="utf-8-sig")
    df["product_type"] = df.apply(classify_type, axis=1)
    candidates = df[df["product_type"].notna()].copy()

    # 계약기간 60개월 초과(장기 목돈운용형) 제외 — 20대 저축 상품과 거리가 멀다.
    # 파킹(자유입출식)은 원래 약정기간 개념이 없어(제한없음=상시입출금) 이 필터를 적용하지 않는다.
    def within_term(row: pd.Series) -> bool:
        if row["product_type"] == "파킹":
            return True
        lo, hi = parse_term_months(row["계약기간개월수_최소구간"], row["계약기간개월수_최대구간"])
        return hi <= EXCLUDE_TERM_MONTHS

    candidates = candidates[candidates.apply(within_term, axis=1)]
    candidates["score"] = candidates.apply(lambda r: score_row(r, r["product_type"]), axis=1)

    # 은행×상품명 중복 제거 — 계약기간 구간별로 여러 행이 있는 경우 점수가 가장 높은 tier만 채택.
    candidates = candidates.sort_values("score", ascending=False).drop_duplicates(
        subset=["은행명", "상품명"], keep="first"
    )

    hana_pool = candidates[candidates["은행명"] == "하나은행"].copy()
    must_rows = hana_pool[hana_pool["상품명"].isin(MUST_INCLUDE_HANA)]
    assert len(must_rows) == len(MUST_INCLUDE_HANA), (
        f"필수 하나은행 상품 누락: {set(MUST_INCLUDE_HANA) - set(must_rows['상품명'])}"
    )

    hana_rest = hana_pool[~hana_pool["상품명"].isin(MUST_INCLUDE_HANA)].sort_values("score", ascending=False)
    hana_target = 10
    hana_selected = pd.concat([must_rows, hana_rest.head(max(0, hana_target - len(must_rows)))])

    others = candidates[candidates["은행명"] != "하나은행"].sort_values("score", ascending=False)
    # 은행당 상한 3(다양성 확보), 유형 다양성도 고려해 순서대로 채움.
    per_bank_cap = 3
    bank_counts: dict[str, int] = {}
    picked_rows = []
    target_total = 35
    remaining_slots = target_total - len(hana_selected)
    for _, row in others.iterrows():
        if len(picked_rows) >= remaining_slots:
            break
        bank = row["은행명"]
        if bank_counts.get(bank, 0) >= per_bank_cap:
            continue
        bank_counts[bank] = bank_counts.get(bank, 0) + 1
        picked_rows.append(row)
    others_selected = pd.DataFrame(picked_rows)

    final = pd.concat([hana_selected, others_selected], ignore_index=True)

    out_rows = []
    for _, row in final.iterrows():
        lo, hi = parse_term_months(row["계약기간개월수_최소구간"], row["계약기간개월수_최대구간"])
        out_rows.append(
            {
                "bank": row["은행명"],
                "product_name": row["상품명"],
                "product_type": row["product_type"],
                "base_rate_pct": row["기본금리"],
                "max_pref_rate_pct": row["최대우대금리"] if pd.notna(row["최대우대금리"]) else 0.0,
                "min_term_months": int(lo),
                "max_term_months": int(min(hi, 60)),
                "min_amount_krw": row["가입금액_최소구간"],
                "eligibility_note": row.get("가입대상고객_조건") if isinstance(row.get("가입대상고객_조건"), str) else "제한없음",
                "curation_score": round(row["score"], 3),
            }
        )
    out_df = pd.DataFrame(out_rows).sort_values(["bank", "product_type", "product_name"]).reset_index(drop=True)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    out_df.to_csv(OUT, index=False, encoding="utf-8-sig")

    print(f"총 {len(out_df)}종 큐레이션 완료 -> {OUT}")
    print(f"하나은행: {(out_df['bank'] == '하나은행').sum()}종")
    print(out_df["product_type"].value_counts().to_string())
    print(out_df["bank"].value_counts().to_string())


if __name__ == "__main__":
    main()

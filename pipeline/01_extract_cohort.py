#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
연령 코호트(20대/30대) 추출 + 카드 금액 물가반영(2018->2026, x1.1997)

- 카드 01~08 : 회원정보(01)에서 연령이 대상 코호트인 발급회원번호 set 구축 -> 02~08 조인 필터.
  금액컬럼 x FACTOR.
- 개인CB(09) : AGE_BAND 필터 (금액 미변경)
- 통신결합(11): AGE 필터 (금액 미변경)
- 금융상품(12): 개인 아님 -> 원본 그대로 복사

출력: 원본과 동일한 폴더 구조로 미러링.

원천 데이터: 117 금융 합성데이터의 "1. 합성데이터" 디렉터리(01.카드 회원정보 ~ 12.금융상품정보
서브폴더를 담고 있는 루트)가 필요하다. 이 디렉터리는 본 리포에 포함되어 있지 않으므로 환경변수
RAW117_DIR로 경로를 지정해야 한다.

실행:
  RAW117_DIR="/path/to/1. 합성데이터" python3 pipeline/01_extract_cohort.py --cohort 20s
  RAW117_DIR="/path/to/1. 합성데이터" python3 pipeline/01_extract_cohort.py --cohort 30s
"""
from __future__ import annotations

import argparse
import csv
import glob
import os
import shutil
import sys
import time
from pathlib import Path

csv.field_size_limit(10**9)

REPO_ROOT = Path(__file__).resolve().parents[1]
FACTOR = 1.1997

MONEY_INC = ('금액', '잔액', '평잔', '원금')
MONEY_EXC = ('율', '률', '건수', '횟수', '개월', '일수', '비율', '점수', '회차',
             '코드', '등급', '여부', '번호', '일자', '년월', '경과')

# 코호트별 필터 규칙
COHORT_CONFIG = {
    "20s": {
        "age_label": "20대",       # 01.카드 회원정보의 '연령' 컬럼 값
        "age_band": {"2"},          # 09.개인 CB정보의 AGE_BAND 값
        "telecom_ages": {"20", "25"},  # 11.통신카드CB 결합정보의 AGE 값
    },
    "30s": {
        "age_label": "30대",
        "age_band": {"3"},
        "telecom_ages": {"30"},
    },
}


def log(*a):
    print('[%s]' % time.strftime('%H:%M:%S'), *a, flush=True)


def is_money(col):
    if not any(k in col for k in MONEY_INC):
        return False
    if any(k in col for k in MONEY_EXC):
        return False
    return True


def scale_cell(s):
    if s == '':
        return s
    try:
        v = float(s)
    except ValueError:
        return s
    nv = v * FACTOR
    if s.lstrip('+-').isdigit():
        return str(int(round(nv)))
    out = ('%.4f' % round(nv, 4)).rstrip('0').rstrip('.')
    return out if out not in ('', '-') else '0'


def money_indices(header):
    return [i for i, c in enumerate(header) if is_money(c)]


def resolve_raw_dir() -> Path:
    raw = os.environ.get("RAW117_DIR")
    if not raw:
        sys.exit(
            "오류: 환경변수 RAW117_DIR이 설정되어 있지 않습니다.\n"
            "  117 금융 합성데이터의 '1. 합성데이터' 디렉터리(01.카드 회원정보 ~ "
            "12.금융상품정보 서브폴더를 담은 루트)를 가리키도록 지정하세요.\n"
            "  예: RAW117_DIR='/path/to/1. 합성데이터' python3 pipeline/01_extract_cohort.py --cohort 20s"
        )
    p = Path(raw)
    if not p.is_dir():
        sys.exit(f"오류: RAW117_DIR 경로가 존재하지 않거나 디렉터리가 아닙니다: {p}")
    return p


def outdir_for(out_root: Path, cat: str) -> Path:
    d = out_root / cat
    d.mkdir(parents=True, exist_ok=True)
    return d


# ---- 카드 01~08 ----
def process_cards(src_root: Path, out_root: Path, age_label: str):
    cat01 = '01.카드 회원정보'
    memfiles = sorted(glob.glob(os.path.join(src_root, cat01, '*.csv')))
    months = [os.path.basename(f).split('_')[0] for f in memfiles]
    log('카드 대상 월:', months)

    other_cats = sorted([d for d in os.listdir(src_root)
                         if d[:2] in ('02', '03', '04', '05', '06', '07', '08')])
    log('카드 거래 카테고리:', other_cats)

    for month in months:
        t0 = time.time()
        # --- 01 회원정보: set 구축 + 필터 + 금액 스케일 ---
        src = os.path.join(src_root, cat01, f'{month}_회원정보.csv')
        dst = os.path.join(outdir_for(out_root, cat01), f'{month}_회원정보.csv')
        ids = set()
        n_in = n_out = 0
        with open(src, encoding='utf-8-sig', newline='') as fin, \
             open(dst, 'w', encoding='utf-8-sig', newline='') as fout:
            r = csv.reader(fin); w = csv.writer(fout)
            header = next(r); w.writerow(header)
            age_i = header.index('연령')
            mem_i = header.index('발급회원번호')
            midx = money_indices(header)
            for row in r:
                n_in += 1
                if row[age_i] == age_label:
                    ids.add(row[mem_i])
                    for i in midx:
                        row[i] = scale_cell(row[i])
                    w.writerow(row); n_out += 1
        log(f'  {month} 01.회원정보: {n_in:,}->{n_out:,}  {age_label}ID={len(ids):,}  '
            f'금액컬럼={len(midx)}  ({time.time()-t0:.0f}s)')

        # --- 02~08: 발급회원번호 조인 필터 + 금액 스케일 ---
        for cat in other_cats:
            fpat = glob.glob(os.path.join(src_root, cat, f'{month}_*.csv'))
            if not fpat:
                continue
            src2 = fpat[0]
            dst2 = os.path.join(outdir_for(out_root, cat), os.path.basename(src2))
            t1 = time.time(); a = b = 0
            with open(src2, encoding='utf-8-sig', newline='') as fin, \
                 open(dst2, 'w', encoding='utf-8-sig', newline='') as fout:
                r = csv.reader(fin); w = csv.writer(fout)
                header = next(r); w.writerow(header)
                mem_i = header.index('발급회원번호')
                midx = money_indices(header)
                for row in r:
                    a += 1
                    if row[mem_i] in ids:
                        for i in midx:
                            row[i] = scale_cell(row[i])
                        w.writerow(row); b += 1
            log(f'    {month} {cat}: {a:,}->{b:,}  금액컬럼={len(midx)}  ({time.time()-t1:.0f}s)')


# ---- 단순 연령필터 (금액 미변경) ----
def process_simple(src_root: Path, out_root: Path, cat: str, age_col: str, keep_values):
    files = sorted(glob.glob(os.path.join(src_root, cat, '*.csv')))
    od = outdir_for(out_root, cat)
    for src in files:
        dst = os.path.join(od, os.path.basename(src))
        t1 = time.time(); a = b = 0
        with open(src, encoding='utf-8-sig', newline='') as fin, \
             open(dst, 'w', encoding='utf-8-sig', newline='') as fout:
            r = csv.reader(fin); w = csv.writer(fout)
            header = next(r); w.writerow(header)
            ci = header.index(age_col)
            for row in r:
                a += 1
                if row[ci] in keep_values:
                    w.writerow(row); b += 1
        log(f'  {os.path.basename(src)}: {a:,}->{b:,}  ({time.time()-t1:.0f}s)')


# ---- 원본 복사 ----
def copy_cat(src_root: Path, out_root: Path, cat: str):
    files = sorted(glob.glob(os.path.join(src_root, cat, '*.csv')))
    od = outdir_for(out_root, cat)
    for src in files:
        shutil.copy2(src, os.path.join(od, os.path.basename(src)))
        log(f'  copy {os.path.basename(src)}')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cohort", choices=["20s", "30s"], required=True, help="추출할 연령 코호트")
    ap.add_argument("--out-dir", default=None,
                    help="출력 루트 디렉터리(기본: REPO_ROOT/outputs/extracted/<cohort>, "
                         "env EXTRACT_OUT_DIR로도 오버라이드 가능)")
    args = ap.parse_args()

    cfg = COHORT_CONFIG[args.cohort]
    src_root = resolve_raw_dir()
    out_root = Path(args.out_dir) if args.out_dir else Path(
        os.environ.get("EXTRACT_OUT_DIR", REPO_ROOT / "outputs" / "extracted" / args.cohort)
    )
    out_root.mkdir(parents=True, exist_ok=True)

    T = time.time()
    log(f'=== 카드 01~08 ({cfg["age_label"]} 조인 + 금액 x{FACTOR:.4f}) ===')
    process_cards(src_root, out_root, cfg["age_label"])
    log(f'=== 09.개인 CB정보 (AGE_BAND in {sorted(cfg["age_band"])}) ===')
    process_simple(src_root, out_root, '09.개인 CB정보', 'AGE_BAND', cfg["age_band"])
    log(f'=== 11.통신카드CB 결합정보 (AGE in {sorted(cfg["telecom_ages"])}) ===')
    process_simple(src_root, out_root, '11.통신카드CB 결합정보', 'AGE', cfg["telecom_ages"])
    log('=== 12.금융상품정보 (원본 복사) ===')
    copy_cat(src_root, out_root, '12.금융상품정보')
    log('=== 완료 총 %.0f분 ===' % ((time.time() - T) / 60))


if __name__ == '__main__':
    main()

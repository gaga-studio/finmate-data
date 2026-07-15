# -*- coding: utf-8 -*-
"""FinMate3 v3 — L3 유사그룹 세그먼트 v2 (subscription_count 제외 후처리 재군집).

배경 / 왜 이 스크립트가 존재하는가:
  최초 릴리스의 L3 군집(06_derive_l3.py의 compute_cluster, 13피처 z-score k-means)은
  subscription_count({1,2} 이진값)를 그대로 넣는 바람에 z-score 후 값 2가 z≈+1.72로 튀어
  (실제 분포 1495:505) 일부 군집이 이 이진 플래그 하나로 갈라지고, 자동 생성 이름도 "구독
  서비스를 여러 개 쓰는 ..."으로 오염되는 문제가 있었다. subscription_count를 제외한 12피처
  z-score 재군집이 교차 실루엣 최고(0.0896→0.1426), 구독 문구 오염 0건, 군집 크기 균형도
  최선으로 채택됐다. 밀도 기반(UMAP→HDBSCAN) 대안과 프로필 텍스트 임베딩 대안도 시도했으나
  기각됐다 — 전체 근거와 수치는 docs/METHODOLOGY.md의 유사그룹 절을 참조.

왜 06_derive_l3.py를 고치지 않고 별도 후처리로 만드는가(중대 제약):
  06_derive_l3.py의 build_friendships는 compute_cluster가 만든 cluster_id를 그대로 "유유상종"
  확률(같은 군집이면 친구가 될 확률 상향)로 소비해서 friendships/friend_group_stats 같은 하류
  산출물, 그리고 대표 시연 페르소나 P0001의 친구 12명 명단까지 전부 그 결과에 의존한다. 이
  그래프와 하류 산출물은 변경 금지 대상이다. 따라서 06_derive_l3.py의 compute_cluster는 "친구
  형성 시점의 유사도 사전확률(v1)"로 그대로 두고(이 스크립트는 06_derive_l3.py를 한 글자도
  건드리지 않는다), 화면에 노출되는 "군집/세그먼트 설명"만 이 스크립트가 만드는 v2로 별도
  교체한다. 즉 friendships는 v1 군집 기준으로 이미 고정되어 있고(재계산 없음),
  features.parquet/cluster_profiles.parquet의 cluster_id·설명만 v2로 바뀐다.

무엇을 하는가:
  입력: data/l3/features.parquet (persona_id + 13개 피처 컬럼 + 기존 cluster_id)
  로직: subscription_count를 제외한 12피처(age, income_norm, essential_ratio,
    consumption_rate_c, saving_rate_c, invest_rate_c, defense_score, saving_score, invest_score,
    food_leisure_share, transit_share, shopping_beauty_share)를 z-score 정규화 →
    KMeans(n_clusters=12, random_state=20260713, n_init=10) → 최소 크기 병합(06_derive_l3.py
    compute_cluster와 동일 로직: min_size=100, 소형 군집 구성원을 가장 가까운 대형 군집
    센트로이드로 재배정, 빈 군집 id는 결번 처리) → 군집 이름 자동 생성(06_derive_l3.py의
    FEATURE_LABELS_HIGH/LOW 사전을 import로 그대로 재사용 — 사본을 만들지 않아 두 스크립트의
    라벨 사전이 어긋날 여지를 없앤다. centroid |z| 상위 2축, age 제외).
  출력(이 스크립트가 직접 덮어쓰는 파일은 이 2개 + 메타 1개뿐):
    - data/l3/features.parquet (13개 피처 컬럼·행 순서는 그대로, cluster_id만 교체)
    - data/l3/cluster_profiles.parquet (v2 군집으로 재생성, 컬럼 구조는 기존과 동일)
    - data/l3/segment_v2_meta.json (버전/방법/제외 피처/검증 수치 메모)
  그 외 어떤 파일도 쓰지 않는다(bundles/, 다른 L3 테이블, validation/ 등 불변).

결정성:
  SEED=20260713 고정(06_derive_l3.SEED와 동일 상수 재사용). persona_id 기준 sorted()로만
  순회하고 set 순회는 쓰지 않는다(해시 랜덤화에 따른 비결정성 방지). 이 스크립트를 두 번
  연속 실행해도 features.parquet/cluster_profiles.parquet가 바이트 단위로 동일해야 한다.

실행 (파이프라인 05→06→08→07 순서, 08은 06 뒤·07 앞에 실행):
  python3 pipeline/08_segment.py [--l3-dir DIR] [--bundles-dir DIR]
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import adjusted_rand_score, silhouette_score

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))


def _load_sibling_module(module_name: str, filename: str):
    """숫자 프리픽스가 붙은 파이프라인 스크립트(예: 06_derive_l3.py)는 일반 import 문법으로
    불러올 수 없으므로 importlib로 파일 경로 기준 로드한다(07_validate.py와 동일 패턴)."""
    spec = importlib.util.spec_from_file_location(module_name, SCRIPT_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


# 06_derive_l3는 상수/라벨 사전 재사용을 위해서만 로드한다 — 정의부만 참조하고 아무 것도
# 실행 유발하지 않는다(06_derive_l3.py는 `if __name__ == "__main__":` 가드 뒤에서만 main()을
# 돌린다). 이 스크립트는 06_derive_l3.py를 한 글자도 수정하지 않는다.
L3D = _load_sibling_module("l3_derive", "06_derive_l3.py")

REPO_ROOT = SCRIPT_DIR.parent
DEFAULT_L3_DIR = REPO_ROOT / "outputs" / "finmate_v3" / "l3"
DEFAULT_BUNDLES_DIR = REPO_ROOT / "outputs" / "finmate_v3" / "bundles"

SEED = L3D.SEED                                  # 20260713, 06_derive_l3.py와 동일 상수
FULL_SCALE_N = L3D.FULL_SCALE_N                  # 2000
CLUSTER_K_FULL = L3D.CLUSTER_K_FULL              # 12
CLUSTER_MIN_SIZE_FULL = L3D.CLUSTER_MIN_SIZE_FULL  # 100 (2,000명 기준 군집당 최소 인원)

# subscription_count만 제외한 12피처 — 순서는 06_derive_l3.FEATURE_COLS(13피처)에서 그대로
# 뽑아 유지한다(라벨/축 해석이 docs/METHODOLOGY.md의 실험 기록과 일치하도록).
FEATURE_COLS_V2 = [c for c in L3D.FEATURE_COLS if c != "subscription_count"]
EXCLUDED_FEATURE = "subscription_count"
REASON_EXCLUDED = (
    "subscription_count가 {1,2} 이진값인데 z-score 후 값 2가 z≈+1.72로 튀어(분포 1495:505) "
    "나머지 12피처와 스케일이 어긋나고, 이 하나의 이진 플래그만으로 일부 군집이 갈라지며 "
    "자동 생성 군집명도 '구독 서비스를 여러 개 쓰는 ...'으로 오염됨. 제외 시 교차 실루엣이 "
    "0.0896→0.1426으로 개선되고 군집 크기도 가장 균등해 채택 확정(docs/METHODOLOGY.md 참조)."
)


def merge_small_clusters(
    X: np.ndarray, labels: np.ndarray, centers: np.ndarray, k: int, min_size_full: int, n: int,
) -> tuple[np.ndarray, np.ndarray]:
    """06_derive_l3.py compute_cluster의 최소 크기 병합과 동일 로직.

    소형 군집(표본 크기 비례 최소치 미만) 구성원을 가장 가까운 대형 군집 센트로이드로
    결정적으로 재배정한다. 빈 군집이 된 id는 결번으로 남는다(추후 features_df/cluster_profiles
    생성 시 range(k)를 순회하며 size==0인 id를 건너뛰는 방식으로 자연히 처리됨).
    """
    labels = labels.copy()
    centers = centers.copy()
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
    return labels, centers


def make_cluster_name(centroid_z: np.ndarray, feature_cols: list[str]) -> str:
    """06_derive_l3.py compute_cluster의 자동 이름 생성과 동일 규칙.

    centroid의 |z| 상위 2축을 골라 FEATURE_LABELS_HIGH/LOW(06_derive_l3.py 사전을 그대로
    import해 재사용 — 사본 없음)에서 문구를 찾는다. age는 이름에 넣지 않는다.
    """
    order = np.argsort(-np.abs(centroid_z))
    phrases: list[str] = []
    for idx in order[:2]:
        fname = feature_cols[idx]
        if fname == "age":
            continue
        phrases.append(L3D.FEATURE_LABELS_HIGH[fname] if centroid_z[idx] >= 0 else L3D.FEATURE_LABELS_LOW[fname])
        if len(phrases) == 2:
            break
    return (" ".join(phrases) + " 그룹") if phrases else "평균적인 소비·저축 패턴 그룹"


def compute_segment_v2(
    features_df: pd.DataFrame, k_requested: int = CLUSTER_K_FULL,
    min_size_full: int = CLUSTER_MIN_SIZE_FULL, seed: int = SEED,
) -> dict:
    """12피처 z-score → KMeans → 최소크기 병합 → cluster_profiles/이름까지 한 번에 계산.

    features_df는 반드시 persona_id 기준 sorted() 순서로 들어와야 한다(결정성 — set 순회 금지
    원칙과 동일 취지, 호출부에서 보장).
    """
    n = len(features_df)
    k = max(2, min(k_requested, max(2, n // 5)))

    X_raw = features_df[FEATURE_COLS_V2].to_numpy(dtype=float)
    mu = X_raw.mean(axis=0)
    sigma = X_raw.std(axis=0)
    sigma[sigma == 0] = 1.0
    X = (X_raw - mu) / sigma

    model = KMeans(n_clusters=k, random_state=seed, n_init=10)
    labels = model.fit_predict(X)
    centers = model.cluster_centers_

    labels, centers = merge_small_clusters(X, labels, centers, k, min_size_full, n)

    profiles_rows = []
    for c in range(k):
        mask = labels == c
        size = int(mask.sum())
        if size == 0:
            continue
        centroid_z = centers[c]
        name = make_cluster_name(centroid_z, FEATURE_COLS_V2)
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
            "description": name,
        })
    cluster_profiles_df = pd.DataFrame(profiles_rows)

    return {
        "labels": labels,
        "X": X,
        "cluster_profiles_df": cluster_profiles_df,
        "k_eff": k,
    }


def load_archetypes(bundles_dir: Path, pids: list[str]) -> dict[str, str]:
    """ARI(archetype 대비) 계산용 — bundles/P####/profile.json의 archetype 필드만 읽는다."""
    out: dict[str, str] = {}
    for pid in pids:  # pids는 호출부에서 이미 sorted() 처리된 리스트여야 함
        with open(bundles_dir / pid / "profile.json", "r", encoding="utf-8") as f:
            out[pid] = json.load(f)["archetype"]
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="FinMate3 v3 — L3 세그먼트 v2 (subscription_count 제외 재군집)")
    parser.add_argument("--l3-dir", type=Path, default=DEFAULT_L3_DIR)
    parser.add_argument("--bundles-dir", type=Path, default=DEFAULT_BUNDLES_DIR)
    args = parser.parse_args()

    features_path = args.l3_dir / "features.parquet"
    cluster_profiles_path = args.l3_dir / "cluster_profiles.parquet"
    meta_path = args.l3_dir / "segment_v2_meta.json"

    # 원본 행 순서를 그대로 보존한 채 읽는다 — 계산은 persona_id sorted 순서로 하고,
    # 결과는 merge로 원본 행 순서에 다시 붙인다(출력 파일의 행 순서 diff를 만들지 않기 위함).
    original_df = pd.read_parquet(features_path)
    sorted_df = original_df.sort_values("persona_id").reset_index(drop=True)
    pids_sorted = sorted(sorted_df["persona_id"].tolist())
    assert list(sorted_df["persona_id"]) == pids_sorted, "persona_id must be sorted for determinism"

    result = compute_segment_v2(sorted_df)
    labels = result["labels"]
    X = result["X"]
    cluster_profiles_df = result["cluster_profiles_df"]
    n = len(sorted_df)

    # ---- 검증용 수치 계산(segment_v2_meta.json에 기록) ----
    own_space_silhouette = round(float(silhouette_score(X, labels)), 4)

    archetype_of = load_archetypes(args.bundles_dir, pids_sorted)
    archetype_arr = np.array([archetype_of[pid] for pid in sorted_df["persona_id"]])
    ari_vs_archetype = round(float(adjusted_rand_score(archetype_arr, labels)), 4)

    sizes = pd.Series(labels).value_counts()
    n_clusters = int((sizes > 0).sum())
    max_cluster_share = round(float(sizes.max()) / n, 4)

    # ---- features.parquet: cluster_id만 교체, 나머지 13개 피처 컬럼·원본 행 순서는 그대로 ----
    cluster_map = dict(zip(sorted_df["persona_id"], labels))
    updated_df = original_df.copy()
    updated_df["cluster_id"] = updated_df["persona_id"].map(cluster_map).astype(
        original_df["cluster_id"].dtype
    )

    # ---- cluster_profiles.parquet: 기존과 동일한 컬럼 구조로 재생성 ----
    cluster_profiles_df = cluster_profiles_df.astype({
        "cluster_id": "int64", "size": "int64",
        "avg_age": "float64", "avg_defense_score": "float64", "avg_saving_score": "float64",
        "avg_invest_score": "float64", "avg_consumption_rate": "float64", "avg_saving_rate": "float64",
        "description": "str",
    })

    updated_df.to_parquet(features_path, index=False)
    cluster_profiles_df.to_parquet(cluster_profiles_path, index=False)

    meta = {
        "version": "v2",
        "method": "kmeans k=12 min_size=100",
        "features": FEATURE_COLS_V2,
        "excluded": [EXCLUDED_FEATURE],
        "reason_excluded": REASON_EXCLUDED,
        "silhouette": own_space_silhouette,
        "ari_vs_archetype": ari_vs_archetype,
        "max_cluster_share": max_cluster_share,
        "n_clusters": n_clusters,
        "friendship_note": (
            "friendships는 v1 군집(형성 시점 유사도)으로 생성됨 — 세그먼트 재계산과 무관하게 동결"
        ),
    }
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    print(f"[08_segment] n={n} k_eff={result['k_eff']} n_clusters={n_clusters}")
    print(f"[08_segment] silhouette(own,12피처)={own_space_silhouette} ari_vs_archetype={ari_vs_archetype} "
          f"max_cluster_share={max_cluster_share}")
    print(f"[08_segment] wrote {features_path}")
    print(f"[08_segment] wrote {cluster_profiles_path}")
    print(f"[08_segment] wrote {meta_path}")


if __name__ == "__main__":
    main()

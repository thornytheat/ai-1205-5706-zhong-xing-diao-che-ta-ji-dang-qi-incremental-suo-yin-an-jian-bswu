"""Multi-channel scoring, stabilized logsumexp/softmax, RRF+Z-score+IPS fusion, and NDCG/MRR."""

from __future__ import annotations

from collections import Counter
from decimal import Decimal, localcontext
import math
from typing import Iterable, Sequence

from crane_yard_index.tonnage_postings_seg.contracts import PostingEntry, PostingSegment

from .contracts import RetrievalMetrics, RetrieverConfig


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two yard/site coordinates in kilometers."""
    r_earth = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lam = math.radians(lon2 - lon1)
    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * (math.sin(d_lam / 2.0) ** 2)
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return r_earth * c


def compute_bm25_score(
    query_tokens: Sequence[str],
    entry: PostingEntry,
    segment: PostingSegment,
    k1: float = 1.4,
    b: float = 0.75,
) -> float:
    """Compute Okapi BM25 relevance over crane attachment tokens."""
    if not query_tokens or not entry.attachment_tokens:
        return 0.0
    n_docs = max(1, len(segment.entries_by_crane))
    avg_dl = max(1.0, segment.avg_doc_len)
    doc_len = len(entry.attachment_tokens)
    q_counts = Counter(query_tokens)
    score = 0.0
    for term, qf in q_counts.items():
        tf = entry.term_freqs.get(term, 0)
        if tf <= 0:
            continue
        df = segment.doc_freq.get(term, 0)
        idf = math.log(1.0 + (n_docs - df + 0.5) / (df + 0.5))
        denom = tf + k1 * (1.0 - b + b * (doc_len / avg_dl))
        score += qf * idf * ((tf * (k1 + 1.0)) / max(1e-12, denom))
    return score


def zscore_normalize(values: Sequence[float]) -> list[float]:
    """Scale-invariant Z-score normalization using centered two-pass variance."""
    n = len(values)
    if n == 0:
        return []
    mean = math.fsum(values) / n
    centered = [v - mean for v in values]
    var = math.fsum(c * c for c in centered) / n
    if var <= 1e-18:
        return [0.0 for _ in values]
    std = math.sqrt(var)
    return [c / std for c in centered]


def reciprocal_ranks(values: Sequence[float], rrf_k: int = 60) -> list[float]:
    """Compute Reciprocal Rank Fusion contributions 1 / (rrf_k + rank_1based)."""
    n = len(values)
    if n == 0:
        return []
    ordered = sorted(range(n), key=lambda idx: (-values[idx], idx))
    scores = [0.0] * n
    for rank_idx, item_idx in enumerate(ordered, start=1):
        scores[item_idx] = 1.0 / (rrf_k + rank_idx)
    return scores


def compute_ips_weights(exposure_positions: Sequence[int], gamma: float = 0.85) -> list[float]:
    """Compute bounded Inverse Propensity Scoring weights for position debiasing."""
    weights: list[float] = []
    for pos in exposure_positions:
        safe_pos = max(1, int(pos))
        propensity = 1.0 / (safe_pos ** gamma)
        ips = min(4.0, 1.0 / max(1e-6, propensity))
        weights.append(ips)
    return weights


def stabilized_logsumexp(logits: Sequence[float]) -> float:
    """Numerically stabilized logsumexp shifting by max(logits) to prevent overflow."""
    if not logits:
        return float("-inf")
    max_val = max(logits)
    if math.isinf(max_val):
        return max_val
    shifted_sum = math.fsum(math.exp(x - max_val) for x in logits)
    return max_val + math.log(shifted_sum)


def stabilized_softmax(logits: Sequence[float], temperature: float = 1.0) -> list[float]:
    """Stabilized temperature-scaled softmax avoiding exp(+500) overflow and underflow."""
    if not logits:
        return []
    temp = max(1e-6, float(temperature))
    scaled = [x / temp for x in logits]
    lse = stabilized_logsumexp(scaled)
    probs = [math.exp(x - lse) for x in scaled]
    total = math.fsum(probs)
    if total <= 0.0:
        return [1.0 / len(logits)] * len(logits)
    return [p / total for p in probs]


def decimal_softmax_oracle(
    logits: Sequence[float],
    temperature: float = 1.0,
    precision: int = 50,
) -> list[float]:
    """High-precision Decimal reference oracle for verifying stabilized softmax accuracy."""
    if not logits:
        return []
    with localcontext() as ctx:
        ctx.prec = precision
        temp_d = Decimal(str(max(1e-6, float(temperature))))
        scaled = [Decimal(str(x)) / temp_d for x in logits]
        max_d = max(scaled)
        exps = [(x - max_d).exp() for x in scaled]
        total = sum(exps)
        return [float(val / total) for val in exps]


def fuse_heterogeneous_channels(
    capacity_margins: Sequence[float],
    distance_decays: Sequence[float],
    bm25_scores: Sequence[float],
    exposure_positions: Sequence[int],
    config: RetrieverConfig,
) -> tuple[list[float], list[float], list[float], list[float], list[float], list[float]]:
    """Fuse capacity, distance, and BM25 channels using Z-score + RRF + IPS debiasing."""
    z_cap = zscore_normalize(capacity_margins)
    z_dist = zscore_normalize(distance_decays)
    z_bm25 = zscore_normalize(bm25_scores)

    rrf_cap = reciprocal_ranks(capacity_margins, rrf_k=config.rrf_k)
    rrf_dist = reciprocal_ranks(distance_decays, rrf_k=config.rrf_k)
    rrf_bm25 = reciprocal_ranks(bm25_scores, rrf_k=config.rrf_k)
    ips_weights = compute_ips_weights(exposure_positions, gamma=config.ips_gamma)

    w_sum = max(1e-9, config.weight_capacity + config.weight_distance + config.weight_bm25)
    wc = config.weight_capacity / w_sum
    wd = config.weight_distance / w_sum
    wb = config.weight_bm25 / w_sum

    rrf_total: list[float] = []
    fused: list[float] = []
    for i in range(len(capacity_margins)):
        rrf_val = wc * rrf_cap[i] + wd * rrf_dist[i] + wb * rrf_bm25[i]
        z_linear = wc * z_cap[i] + wd * z_dist[i] + wb * z_bm25[i]
        z_squash = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z_linear))))
        ips_boost = 1.0 + 0.15 * math.log1p(max(0.0, ips_weights[i] - 1.0))
        # Scale-invariant combination of RRF + Z-score + IPS exposure debiasing
        combined = (0.55 * (rrf_val * (config.rrf_k + 1)) + 0.45 * z_squash) * ips_boost
        rrf_total.append(rrf_val)
        fused.append(combined)

    return z_cap, z_dist, z_bm25, rrf_total, ips_weights, fused


def evaluate_ranking_metrics(
    query_id: str,
    ranked_crane_ids: Sequence[str],
    relevant_crane_ids: Iterable[str],
    k: int,
) -> RetrievalMetrics:
    """Evaluate NDCG@K, MRR, and Recall@K with safe handling for empty relevant sets."""
    rel_set = {cid for cid in relevant_crane_ids if cid}
    top_k_ids = list(ranked_crane_ids[: max(0, k)])

    if not rel_set:
        # explicit EMPTY_RELEVANT status instead of 0/0 division or fake 1.0
        return RetrievalMetrics(
            query_id=query_id,
            status="EMPTY_RELEVANT",
            ndcg_at_k=0.0,
            mrr=0.0,
            recall_at_k=0.0,
            relevant_count=0,
            returned_count=len(top_k_ids),
        )

    if not top_k_ids:
        return RetrievalMetrics(
            query_id=query_id,
            status="NO_CANDIDATES",
            ndcg_at_k=0.0,
            mrr=0.0,
            recall_at_k=0.0,
            relevant_count=len(rel_set),
            returned_count=0,
        )

    dcg = 0.0
    mrr = 0.0
    hits = 0
    for idx, cid in enumerate(top_k_ids, start=1):
        if cid in rel_set:
            hits += 1
            if mrr == 0.0:
                mrr = 1.0 / idx
            dcg += 1.0 / math.log2(idx + 1.0)

    ideal_hits = min(len(rel_set), len(top_k_ids))
    idcg = math.fsum(1.0 / math.log2(idx + 1.0) for idx in range(1, ideal_hits + 1))
    ndcg = (dcg / idcg) if idcg > 0.0 else 0.0
    recall = hits / len(rel_set)

    return RetrievalMetrics(
        query_id=query_id,
        status="OK",
        ndcg_at_k=ndcg,
        mrr=mrr,
        recall_at_k=recall,
        relevant_count=len(rel_set),
        returned_count=len(top_k_ids),
    )

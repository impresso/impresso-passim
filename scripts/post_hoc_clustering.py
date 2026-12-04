"""Post-hoc clustering algorithms for decomposing monster text-reuse clusters.

Passim clusters texts using transitive connected components, which collapses
centuries of administrative notices, financial tables, and legal announcements
into sprawling monster components (e.g. 42,000+ passages spanning 140+ years).

This module provides two complementary post-hoc clustering strategies:
1. Temporal Episode Bisection: Splits a cluster along natural multi-month publication gaps.
2. Contiguous Token LCS Graph + Louvain Community Detection: Filters out spurious eager
   edges and partitions the remaining weighted graph into dense, coherent sub-clusters.
"""

import datetime
from typing import Dict, List, Optional
import networkx as nx
from networkx.algorithms.community import louvain_communities
from scripts.alignment_refinement import longest_contiguous_matching_span


def split_by_temporal_episodes(
    passages: List[Dict],
    max_gap_days: int = 90,
) -> List[List[Dict]]:
    """Partition a list of passages into temporal episodes based on publication date gaps.

    If the elapsed time between consecutive passages in the chronologically sorted
    series exceeds `max_gap_days`, a new episode sub-cluster is started.

    Args:
        passages: List of passage dicts, each with a 'date' string (YYYY-MM-DD).
        max_gap_days: Maximum allowable gap in days before splitting into a new episode.

    Returns:
        List of passage sub-lists, each representing a coherent temporal episode.
    """
    if not passages:
        return []

    sorted_passages = sorted(
        passages,
        key=lambda p: p.get("date", "1970-01-01"),
    )

    episodes: List[List[Dict]] = []
    current_episode: List[Dict] = [sorted_passages[0]]

    for p in sorted_passages[1:]:
        try:
            d_prev = datetime.datetime.strptime(current_episode[-1]["date"], "%Y-%m-%d")
            d_curr = datetime.datetime.strptime(p["date"], "%Y-%m-%d")
            gap = (d_curr - d_prev).days
        except (ValueError, KeyError):
            gap = 0

        if gap > max_gap_days:
            episodes.append(current_episode)
            current_episode = [p]
        else:
            current_episode.append(p)

    if current_episode:
        episodes.append(current_episode)

    return episodes


def _candidate_pairs_by_kmer(passages: List[Dict], k: int) -> set:
    """Return unique (i, j) index pairs (i < j) sharing at least one word k-gram."""
    import re
    from collections import defaultdict
    index = defaultdict(list)
    for idx, p in enumerate(passages):
        norm = re.sub(r"[-¬]+\s+", "", (p.get("text") or "").lower())
        words = re.findall(r"\w+", norm)
        if len(words) < k:
            continue
        seen_kgrams = set()
        for pos in range(len(words) - k + 1):
            kg = tuple(words[pos:pos + k])
            if kg not in seen_kgrams:
                seen_kgrams.add(kg)
                index[kg].append(idx)

    pairs = set()
    for idxs in index.values():
        if len(idxs) < 2:
            continue
        for a in range(len(idxs)):
            ia = idxs[a]
            for b in range(a + 1, len(idxs)):
                ib = idxs[b]
                pairs.add((ia, ib) if ia < ib else (ib, ia))
    return pairs


def partition_by_lcs_communities(
    passages: List[Dict],
    min_tokens: int = 6,
    resolution: float = 1.0,
    seed: int = 42,
    max_episode_size: int = 500,
) -> List[List[Dict]]:
    """Build a contiguous LCS matching graph and partition into Louvain communities.

    Uses a k-mer (k=min_tokens) inverted index to avoid O(N^2) all-pairs
    comparisons. For episodes larger than `max_episode_size`, clusters a
    deterministic sample first and assigns remaining passages to the best
    matching community medoid.

    Args:
        passages: List of passage dicts with 'id' and 'text'.
        min_tokens: Minimum contiguous tokens required to establish a valid graph edge.
        resolution: Louvain resolution parameter (>1.0 produces smaller, tighter clusters).
        seed: Random seed for deterministic Louvain partitioning.
        max_episode_size: Maximum passages to cluster directly before sampling + medoid assignment.

    Returns:
        List of passage sub-lists, each corresponding to a detected community.
    """
    n = len(passages)
    if n <= 1:
        return [passages] if passages else []

    if n > max_episode_size:
        ordered = sorted(passages, key=lambda p: p.get("id", ""))
        step = n / max_episode_size
        sample_indices = {int(i * step) for i in range(max_episode_size)}
        sample = [ordered[i] for i in sorted(sample_indices)]
        rest = [ordered[i] for i in range(n) if i not in sample_indices]

        communities = partition_by_lcs_communities(
            sample, min_tokens=min_tokens, resolution=resolution, seed=seed, max_episode_size=max_episode_size
        )
        medoids = [max(comm, key=lambda p: len(p.get("text") or "")) for comm in communities]
        unmatched: List[Dict] = []
        for p in rest:
            p_text = p.get("text") or ""
            best_idx, best_cnt = -1, min_tokens - 1
            for c_idx, med in enumerate(medoids):
                cnt = longest_contiguous_matching_span(p_text, med.get("text") or "", min_tokens=min_tokens)["token_count"]
                if cnt > best_cnt:
                    best_cnt = cnt
                    best_idx = c_idx
            if best_idx >= 0:
                communities[best_idx].append(p)
            else:
                unmatched.append(p)
        if unmatched:
            # Recluster unmatched passages on their own evidence so unrelated
            # passages become individual singletons instead of a false community.
            communities.extend(
                partition_by_lcs_communities(
                    unmatched,
                    min_tokens=min_tokens,
                    resolution=resolution,
                    seed=seed,
                    max_episode_size=max_episode_size,
                )
            )
        return [sorted(comm, key=lambda p: p.get("id", "")) for comm in communities]

    G = nx.Graph()
    passage_by_id = {}
    for p in passages:
        pid = p["id"]
        passage_by_id[pid] = p
        G.add_node(pid)

    # Add edges only for candidate pairs sharing at least one min_tokens-gram
    for i, j in sorted(_candidate_pairs_by_kmer(passages, k=min_tokens)):
        p_i, p_j = passages[i], passages[j]
        match = longest_contiguous_matching_span(
            p_i.get("text", ""),
            p_j.get("text", ""),
            min_tokens=min_tokens,
        )
        count = match["token_count"]
        if count >= min_tokens:
            G.add_edge(p_i["id"], p_j["id"], weight=count)

    result_clusters: List[List[Dict]] = []

    # First, handle disconnected components (spurious bridges were removed)
    for comp in sorted(nx.connected_components(G), key=lambda c: min(c)):
        if len(comp) == 1:
            # Singleton (spurious match that shared < min_tokens with everything else)
            result_clusters.append([passage_by_id[pid] for pid in sorted(comp)])
            continue

        sorted_comp = sorted(comp)
        subG = nx.Graph()
        subG.add_nodes_from(sorted_comp)
        for u, v, data in sorted(
            (min(u, v), max(u, v), d) for u, v, d in G.subgraph(sorted_comp).edges(data=True)
        ):
            subG.add_edge(u, v, **data)
        communities = louvain_communities(
            subG,
            weight="weight",
            resolution=resolution,
            seed=seed,
        )
        for comm in sorted(communities, key=lambda c: min(c)):
            sub_passages = [passage_by_id[pid] for pid in sorted(comm)]
            result_clusters.append(sub_passages)

    return result_clusters


def recluster_monster_component(
    passages: List[Dict],
    max_gap_days: int = 90,
    min_tokens: int = 6,
) -> List[List[Dict]]:
    """Two-tier post-hoc clustering: Temporal Bisection followed by Louvain LCS Community Detection.

    1. First bisects sprawling multi-decade clusters along temporal publication gaps (> max_gap_days).
    2. Then partitions each temporal episode into dense communities using the LCS matching graph.

    Args:
        passages: List of passage records belonging to a monster cluster.
        max_gap_days: Maximum gap in days between consecutive articles in an episode.
        min_tokens: Minimum contiguous words for an edge in community detection.

    Returns:
        List of refined sub-clusters (each a list of passage dicts).
    """
    # Tier 1: Split into temporal episodes
    episodes = split_by_temporal_episodes(passages, max_gap_days=max_gap_days)

    final_subclusters: List[List[Dict]] = []
    for ep in episodes:
        if len(ep) <= 2:
            final_subclusters.append(ep)
        else:
            # Tier 2: Community detection within the episode
            communities = partition_by_lcs_communities(ep, min_tokens=min_tokens)
            final_subclusters.extend(communities)

    return final_subclusters

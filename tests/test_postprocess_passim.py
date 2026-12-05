import bz2
import json
import os
import tempfile

from scripts.postprocess_passim import (
    build_doc_cluster_index_records,
    enrich_passage_connected_clusters,
    normalize_passim_record,
    refine_raw_cluster,
)


def _sample_raw_passim_record(cluster=42, ci_id="EXP-1910-05-01-a-i0001", date="1910-05-01", text="hello world", begin=100, end=200):
    return {
        "uid": 12345,
        "cluster": cluster,
        "size": 2,
        "date": date,
        "id": ci_id,
        "series": ci_id.split("-")[0],
        "begin": begin,
        "end": end,
        "text": text,
        "pages": [{"id": f"{ci_id[:14]}-p0001", "seq": 1, "regions": [{"start": begin, "length": end - begin, "coords": {"x": 10, "y": 20, "w": 300, "h": 40}}]}],
    }


def test_normalize_passim_record_preserves_pages_and_buckets():
    raw = _sample_raw_passim_record(cluster=307)
    row = normalize_passim_record(raw, n_buckets=256)
    assert row is not None
    assert row["cluster_id"] == "tr-all-v1-24-c307"
    assert row["short_cluster_id"] == "c307"
    assert row["ci_id"] == "EXP-1910-05-01-a-i0001"
    assert row["newspaper"] == "EXP"
    assert 0 <= row["bucket"] < 256
    assert json.loads(row["pages_json"])[0]["seq"] == 1


def test_refine_raw_cluster_intact_emits_solr_shapes():
    shared = "le conseil federal a decide aujourd hui de convoquer l assemblee generale a berne"
    p1 = normalize_passim_record(_sample_raw_passim_record(42, "EXP-1910-05-01-a-i0001", "1910-05-01", shared), 16)
    p2 = normalize_passim_record(_sample_raw_passim_record(42, "IMP-1910-05-02-a-i0002", "1910-05-02", shared), 16)

    c_docs, p_docs = refine_raw_cluster("tr-all-v1-24-c42", [p1, p2], max_gap_days=45)
    assert len(c_docs) == 1
    assert len(p_docs) == 2

    c = c_docs[0]
    assert c["id"] == "tr-all-v1-24-c42"
    assert c["cluster_size"] == 2
    assert c["time_delta"] == 1
    assert c["newspapers"] == ["EXP", "IMP"]
    assert c["passages"] == ["EXP-1910-05-01-a-i0001@100:200", "IMP-1910-05-02-a-i0002@100:200"]
    assert c["lexical_overlap"] == 100.0

    # Pages / coordinates preserved and both overlap keys present for Solr compatibility
    assert p_docs[0]["pages"][0]["regions"][0]["coords"]["x"] == 10
    assert p_docs[0]["cluster_lexial_overlap"] == 100.0
    assert p_docs[0]["cluster_lexical_overlap"] == 100.0


def test_refine_raw_cluster_splits_45d_links_and_drops_unlinked_singletons():
    shared = "le conseil federal a decide aujourd hui de convoquer l assemblee generale extraordinaire a berne"
    p1 = normalize_passim_record(_sample_raw_passim_record(99, "EXP-1900-01-01-a-i0001", "1900-01-01", shared), 16)
    p2 = normalize_passim_record(_sample_raw_passim_record(99, "IMP-1905-06-01-a-i0002", "1905-06-01", shared), 16)
    p3 = normalize_passim_record(_sample_raw_passim_record(99, "NZZ-1912-09-01-a-i0003", "1912-09-01", "unrelated short noise"), 16)

    c_docs, p_docs = refine_raw_cluster("tr-all-v1-24-c99", [p1, p2, p3], max_gap_days=45)
    # p1 & p2 are kept as linked diachronic singletons; p3 (unlinked singleton) is dropped
    assert len(c_docs) == 2
    assert len(p_docs) == 2
    for c in c_docs:
        assert c["parent_cluster_id"] == "tr-all-v1-24-c99"
        assert c["related_cluster_ids"]

    idx_docs = build_doc_cluster_index_records(p_docs)
    assert len(idx_docs) == 2
    assert idx_docs[0]["docid"] == "EXP-1900-01-01-a-i0001"
    assert idx_docs[0]["title_year"] == "EXP-1900"

    # Enrich passages with connected_clusters & n_connected_clusters
    doc_map = {"EXP-1900-01-01-a-i0001": ["tr-all-v1-24-c99-sub1", "tr-all-v1-24-c500"]}
    enrich_passage_connected_clusters(p_docs, doc_map)
    exp_p = next(p for p in p_docs if p["ci_id"] == "EXP-1900-01-01-a-i0001")
    assert exp_p["connected_clusters"] == ["tr-all-v1-24-c99-sub1", "tr-all-v1-24-c500"]
    assert exp_p["n_connected_clusters"] == 2


def test_large_episode_unmatched_passages_stay_singletons():
    """Above max_episode_size, unrelated unmatched passages must not merge into one community."""
    from scripts.post_hoc_clustering import partition_by_lcs_communities

    # With 502 sorted IDs and max_episode_size=500, int(i * 502 / 500) omits
    # indices 250 and 501, so both unrelated passages land in `unmatched`.
    passages = [
        {"id": f"p{i:04d}", "text": "one two three four five six seven"}
        for i in range(502)
    ]
    passages[250]["text"] = "alpha"
    passages[501]["text"] = "omega"

    communities = partition_by_lcs_communities(passages, min_tokens=6, max_episode_size=500)
    sizes = sorted(len(c) for c in communities)
    assert sizes == [1, 1, 500]


def test_chained_anchors_disjoint_in_both_passages():
    """Anchor chaining must not reuse the same tokens in passage A."""
    from scripts.alignment_refinement import find_chained_contiguous_spans

    chain = find_chained_contiguous_spans(
        "one two three tail",
        "one two three x one two three y",
        min_anchor_tokens=3,
    )
    assert sum(a["length"] for a in chain) == 3
    for prev, curr in zip(chain, chain[1:]):
        assert prev["end_a"] <= curr["start_a"]
        assert prev["end_b"] <= curr["start_b"]


def test_candidate_filter_handles_punctuation():
    """Candidate k-mer filter must tokenize with \\w+ so punctuation does not drop genuine matches."""
    from scripts.post_hoc_clustering import partition_by_lcs_communities

    passages = [
        {"id": "p1", "text": "one two three four five six"},
        {"id": "p2", "text": "one, two three four five six"},
        {"id": "p3", "text": "completely unrelated text here now"},
    ]
    communities = partition_by_lcs_communities(passages, min_tokens=6)
    member_sets = sorted(sorted(p["id"] for p in c) for c in communities)
    assert member_sets == [["p1", "p2"], ["p3"]]


def test_chained_anchors_flushes_end_of_passage_a():
    """Exact runs ending at the last token of passage A must be flushed."""
    from scripts.alignment_refinement import find_chained_contiguous_spans

    fwd = find_chained_contiguous_spans("one two three", "one two three tail", min_anchor_tokens=3)
    rev = find_chained_contiguous_spans("one two three tail", "one two three", min_anchor_tokens=3)
    assert sum(a["length"] for a in fwd) == 3
    assert sum(a["length"] for a in rev) == 3


def test_community_member_order_is_sorted_by_id():
    """Community members must be emitted in deterministic ID order."""
    from scripts.post_hoc_clustering import partition_by_lcs_communities

    passages = [
        {"id": f"p{i}", "text": "alpha beta gamma delta epsilon zeta"}
        for i in [5, 2, 4, 1, 3, 0]
    ]
    communities = partition_by_lcs_communities(passages, min_tokens=6)
    assert len(communities) == 1
    assert [p["id"] for p in communities[0]] == ["p0", "p1", "p2", "p3", "p4", "p5"]


def test_louvain_membership_is_independent_of_python_hash_seed():
    """Louvain communities must be identical across different PYTHONHASHSEED values."""
    import os
    import subprocess
    import sys

    code = (
        "import json; "
        "from scripts.post_hoc_clustering import partition_by_lcs_communities; "
        "edges = [f'e{i}a e{i}b e{i}c e{i}d e{i}e e{i}f' for i in range(8)]; "
        "passages = [{'id': f'c{i}', 'text': f'{edges[i]} {edges[(i + 1) % 8]}'} for i in range(8)]; "
        "passages += [{'id': f'iso{i:02d}', 'text': f'unique{i}'} for i in range(30)]; "
        "comms = partition_by_lcs_communities(passages, min_tokens=6, seed=42); "
        "print(json.dumps([[p['id'] for p in c] for c in comms]))"
    )

    outputs = []
    for hash_seed in ("1", "999"):
        env = os.environ.copy()
        env["PYTHONHASHSEED"] = hash_seed
        env["PYTHONPATH"] = "."
        res = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=True,
            env=env,
        )
        outputs.append(res.stdout.strip())

    assert outputs[0] == outputs[1]


def test_dehyphenation_matches_split_words_with_exact_offsets():
    """Line-break hyphenations ('mil- liards', 're-- vint') must match intact words with original char spans."""
    from scripts.alignment_refinement import find_chained_contiguous_spans, tokenize_with_offsets

    text_a = "Les Américains dépensent 20 mil- liards de francs et re-- vint"
    text_b = "Les Américains dépensent 20 milliards de francs et revint"

    toks_a = tokenize_with_offsets(text_a)
    assert [t[0] for t in toks_a] == ["les", "américains", "dépensent", "20", "milliards", "de", "francs", "et", "revint"]
    # Original character offsets of 'mil- liards' are preserved
    mil_tok = toks_a[4]
    assert text_a[mil_tok[1]:mil_tok[2]] == "mil- liards"

    chain = find_chained_contiguous_spans(text_a, text_b, min_anchor_tokens=3)
    assert sum(a["length"] for a in chain) == 9


def test_cross_episode_link_spans_and_singleton_trimming():
    """Linked episodes record exact shared spans, and 1-passage linked episodes trim against their partner."""
    from scripts.link_cross_episode_clusters import link_cross_episodes

    shared = (
        "LE PRENOM DU JOUR ALBERT D origine germanique il signifie noble et illustre "
        "ce qui en fait un prenom royal ideal"
    )
    subs = [
        {
            "id": "c1-sub1",
            "parent_cluster_id": "c1",
            "passages": [
                {"id": "p1", "begin": 100, "end": 100 + len("Birthdays Sept 5. " + shared), "text": "Birthdays Sept 5. " + shared},
                {"id": "p2", "begin": 200, "end": 200 + len("Birthdays Sept 5. " + shared), "text": "Birthdays Sept 5. " + shared},
            ],
        },
        {
            "id": "c1-sub2",
            "parent_cluster_id": "c1",
            "passages": [
                {"id": "p3", "begin": 500, "end": 500 + len("Unrelated March 27 birthdays. " + shared), "text": "Unrelated March 27 birthdays. " + shared},
            ],
        },
    ]
    linked = link_cross_episodes(subs, min_tokens=12)
    by_id = {s["id"]: s for s in linked}

    # #2: Both episodes record the exact cross-episode shared span
    assert "c1-sub2" in by_id["c1-sub1"]["related_cluster_spans"]
    assert "ALBERT" in by_id["c1-sub1"]["related_cluster_spans"]["c1-sub2"]["text"]
    assert "Unrelated" not in by_id["c1-sub2"]["related_cluster_spans"]["c1-sub1"]["text"]

    # #1: Singleton episode c1-sub2 is trimmed against c1-sub1's medoid (dropping March 27 birthdays)
    p3 = by_id["c1-sub2"]["passages"][0]
    assert "Unrelated" not in p3["lcs_text"]
    assert "ALBERT" in p3["lcs_text"]
    assert p3["lcs_begin"] > 500


def test_expand_boundary_punctuation_keeps_attached_quotes_and_period():
    """Attached leading quotes and trailing periods must not be trimmed off."""
    from scripts.alignment_refinement import expand_boundary_punctuation

    text = "Prefix « Bon chien »."
    s, e = expand_boundary_punctuation(text, 9, 18)  # "Bon chien"
    assert text[s:e] == "Bon chien"
    text2 = "Prefix «Bon chien»."
    s2, e2 = expand_boundary_punctuation(text2, 8, 17)
    assert text2[s2:e2] == "«Bon chien»."

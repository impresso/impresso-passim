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

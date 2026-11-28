import pandas as pd
import pytest
from scripts.dask_orchestration_refinement import (
    process_cluster_record,
    _group_partition_to_clusters,
)


def test_process_small_cluster():
    small_cluster = {
        "id": "tr-test-c1",
        "cluster_size": 3,
        "time_delta": 5,
        "passages": ["doc1@0:10", "doc2@0:10", "doc3@0:10"]
    }
    results = process_cluster_record(small_cluster)
    assert len(results) == 1
    assert results[0]["id"] == "tr-test-c1"
    assert results[0]["is_monster_drift"] is False


def test_process_monster_cluster_decomposition():
    monster_cluster = {
        "id": "tr-monster-c1",
        "cluster_size": 250,
        "time_delta": 4000,
        "passages": [
            # 1870 event
            {"id": "GDL-1870-01-01-a-i0001@0:40", "ci_id": "GDL-1870-01-01-a-i0001", "newspaper": "GDL", "date": "1870-01-01", "text": "discours de monsieur le president a la seance"},
            {"id": "JDG-1870-01-02-a-i0002@0:50", "ci_id": "JDG-1870-01-02-a-i0002", "newspaper": "JDG", "date": "1870-01-02", "text": "discours de monsieur le president a la seance d ouverture"},
            # 1914 event
            {"id": "GDL-1914-08-01-a-i0003@0:40", "ci_id": "GDL-1914-08-01-a-i0003", "newspaper": "GDL", "date": "1914-08-01", "text": "mobilisation generale de l armee suisse"},
            {"id": "NZZ-1914-08-02-a-i0004@0:45", "ci_id": "NZZ-1914-08-02-a-i0004", "newspaper": "NZZ", "date": "1914-08-02", "text": "mobilisation generale de l armee suisse decret"}
        ]
    }
    results = process_cluster_record(monster_cluster, max_gap_days=60)
    assert len(results) >= 2
    for r in results:
        assert r["is_monster_drift"] is True
        assert r["parent_cluster_id"] == "tr-monster-c1"
        assert r["cluster_size"] == len(r["passages"])
        assert r["time_delta"] < 4000
        assert len(r["doc_ids"]) == len(r["passages"])
        assert len(r["newspapers"]) >= 1
        assert len(r["passage_ids"]) == len(r["passages"])


def test_group_partition_to_clusters():
    df = pd.DataFrame([
        {"cluster_id": "c1", "cluster_size": 2, "cluster_time_delta": 1, "id": "p1", "date": "1870-01-01", "text": "foo"},
        {"cluster_id": "c1", "cluster_size": 2, "cluster_time_delta": 1, "id": "p2", "date": "1870-01-02", "text": "bar"},
        {"cluster_id": "c2", "cluster_size": 1, "cluster_time_delta": 0, "id": "p3", "date": "1880-05-01", "text": "baz"},
    ])
    clusters = _group_partition_to_clusters(df)
    assert len(clusters) == 2
    assert clusters[0]["id"] == "c1"
    assert len(clusters[0]["passages"]) == 2
    assert clusters[1]["id"] == "c2"
    assert len(clusters[1]["passages"]) == 1


def test_option_b_45d_drops_unlinked_keeps_linked_singletons():
    shared = "le conseil federal a decide aujourd hui de convoquer l assemblee generale extraordinaire a berne"
    cluster = {
        "id": "tr-long-c2",
        "cluster_size": 3,
        "time_delta": 200,
        "passages": [
            {"id": "GDL-1900-01-01-a-i0001@0:90", "ci_id": "GDL-1900-01-01-a-i0001", "newspaper": "GDL", "date": "1900-01-01", "text": shared},
            {"id": "JDG-1900-04-01-a-i0002@0:90", "ci_id": "JDG-1900-04-01-a-i0002", "newspaper": "JDG", "date": "1900-04-01", "text": shared},
            {"id": "NZZ-1900-07-20-a-i0003@0:40", "ci_id": "NZZ-1900-07-20-a-i0003", "newspaper": "NZZ", "date": "1900-07-20", "text": "completely unrelated short boilerplate noise"},
        ],
    }
    results = process_cluster_record(cluster, max_gap_days=45)
    # The two linked singletons (>=12 shared tokens) are kept; the unlinked singleton is dropped
    assert len(results) == 2
    for r in results:
        assert r["cluster_size"] == 1
        assert r.get("related_cluster_ids")

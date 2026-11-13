import math
import zlib

from scripts.compile_cluster_passages import (
    cluster_bucket,
    is_selected,
    newspaper_from_ci_id,
    to_passage_row,
)

# Shape of a tr_passages record as written by postprocess_textreuse_passages.py
RECORD = {
    "id": "c120259196311-actionfem-1927-11-15-a-i0002@2636:3068",
    "begin": 2636,
    "ci_id": "actionfem-1927-11-15-a-i0002",
    "cluster_id": "tr-all-v1-24-c120259196311",
    "date": "1927-11-15",
    "end": 3068,
    "pages": [{"id": "actionfem-1927-11-15-a-p0008", "seq": 8, "regions": []}],
    "cluster_size": 2,
    "text": "Française qui\népouse un étranger reste Française",
    "title": "La nouvelle loi de la nationalité française.",
    "cluster_time_delta": 97,
    "cluster_lexial_overlap": 51.92307692307692,
    "connected_clusters": ["tr-all-v1-24-c120259196311"],
    "n_connected_clusters": 1,
}


def test_cluster_bucket_is_stable_and_in_range():
    b = cluster_bucket("tr-all-v1-24-c307", 256)
    assert b == cluster_bucket("tr-all-v1-24-c307", 256)
    assert 0 <= b < 256
    # crc32 is fixed, so the value must not depend on PYTHONHASHSEED
    assert b == zlib.crc32(b"tr-all-v1-24-c307") % 256


def test_newspaper_from_ci_id():
    assert newspaper_from_ci_id("actionfem-1927-11-15-a-i0002") == "actionfem"


def test_to_passage_row_projects_fields():
    row = to_passage_row(RECORD, n_buckets=16)
    assert row["cluster_id"] == RECORD["cluster_id"]
    assert row["newspaper"] == "actionfem"
    assert row["date"] == "1927-11-15"
    assert (row["begin"], row["end"]) == (2636, 3068)
    assert math.isclose(row["cluster_lexical_overlap"], 51.92307692307692)
    assert row["bucket"] == cluster_bucket(RECORD["cluster_id"], 16)
    assert "pages" not in row


def test_to_passage_row_rejects_incomplete_records():
    assert to_passage_row({**RECORD, "cluster_id": None}, 16) is None
    assert to_passage_row({**RECORD, "date": ""}, 16) is None


def test_is_selected_or_combination():
    small_short = {"cluster_size": 2, "cluster_time_delta": 10}
    big = {"cluster_size": 500, "cluster_time_delta": 10}
    long = {"cluster_size": 2, "cluster_time_delta": 4000}
    assert is_selected(small_short)  # no thresholds -> keep all
    assert not is_selected(small_short, min_cluster_size=101, min_time_delta=366)
    assert is_selected(big, min_cluster_size=101, min_time_delta=366)
    assert is_selected(long, min_cluster_size=101, min_time_delta=366)
    assert not is_selected(long, min_cluster_size=101)

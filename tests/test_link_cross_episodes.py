from scripts.link_cross_episode_clusters import link_cross_episodes


def test_link_cross_episodes_connects_matching_medoids():
    shared_text = "le conseil federal a decide aujourd hui de publier le decret officiel sur la presse"
    records = [
        {
            "id": "c1-sub1",
            "parent_cluster_id": "c1",
            "passages": [{"id": "p1", "text": shared_text}],
        },
        {
            "id": "c1-sub2",
            "parent_cluster_id": "c1",
            "passages": [{"id": "p2", "text": shared_text + " en suisse"}],
        },
        {
            "id": "c1-sub3",
            "parent_cluster_id": "c1",
            "passages": [{"id": "p3", "text": "completement different texte sans aucun rapport avec cela"}],
        },
    ]
    out = link_cross_episodes(records, min_tokens=10)
    assert out[0]["related_cluster_ids"] == ["c1-sub2"]
    assert out[1]["related_cluster_ids"] == ["c1-sub1"]
    assert "related_cluster_ids" not in out[2]

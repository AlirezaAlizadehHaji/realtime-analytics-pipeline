"""
k-means passenger clustering over Elasticsearch aggregations.

Clusters passengers by travel behaviour (recency, frequency, spend, distance)
to power business intelligence dashboards for airline, rail, and bus operators.
"""

from __future__ import annotations

import numpy as np
from dataclasses import dataclass
from elasticsearch import Elasticsearch
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler


@dataclass
class ClusterResult:
    passenger_id: str
    cluster_id: int
    features: dict[str, float]


class PassengerClusterer:
    def __init__(
        self,
        es_url: str = "http://localhost:9200",
        index: str = "passenger-events",
        n_clusters: int = 5,
    ):
        self.es = Elasticsearch(es_url)
        self.index = index
        self.n_clusters = n_clusters
        self._scaler = StandardScaler()

    def fit_predict(self, top_n: int = 50_000) -> list[ClusterResult]:
        passengers, matrix = self._build_feature_matrix(top_n)
        X = self._scaler.fit_transform(matrix)

        kmeans = KMeans(n_clusters=self.n_clusters, random_state=42, n_init="auto")
        labels = kmeans.fit_predict(X)

        feature_names = ["trip_count", "total_spend", "avg_fare", "transport_mode_diversity"]
        return [
            ClusterResult(
                passenger_id=passengers[i],
                cluster_id=int(labels[i]),
                features=dict(zip(feature_names, matrix[i].tolist())),
            )
            for i in range(len(passengers))
        ]

    def _build_feature_matrix(self, size: int) -> tuple[list[str], np.ndarray]:
        query = {
            "size": 0,
            "aggs": {
                "passengers": {
                    "terms": {"field": "passenger_id", "size": size},
                    "aggs": {
                        "trip_count":   {"value_count": {"field": "event_id"}},
                        "total_spend":  {"sum": {"field": "fare"}},
                        "avg_fare":     {"avg": {"field": "fare"}},
                        "modes":        {"cardinality": {"field": "transport_mode"}},
                    },
                }
            },
        }
        resp = self.es.search(index=self.index, body=query)
        buckets = resp["aggregations"]["passengers"]["buckets"]

        passenger_ids = []
        rows = []
        for b in buckets:
            passenger_ids.append(b["key"])
            rows.append([
                b["trip_count"]["value"],
                b["total_spend"]["value"],
                b["avg_fare"]["value"] or 0,
                b["modes"]["value"],
            ])

        return passenger_ids, np.array(rows, dtype=float)

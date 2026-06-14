"""
RFM (Recency-Frequency-Monetary) segmentation over Elasticsearch.

Segments passengers into tiers based on:
  R - days since last trip
  F - total number of trips
  M - total spend

Maps to the analytics pattern used in the Jarfpouyan passenger platform.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

import numpy as np
from elasticsearch import Elasticsearch


@dataclass
class RFMScore:
    passenger_id: str
    recency_days: float
    frequency: int
    monetary: float
    r_score: int  # 1–5
    f_score: int
    m_score: int

    @property
    def rfm_score(self) -> int:
        return self.r_score * 100 + self.f_score * 10 + self.m_score

    @property
    def segment(self) -> str:
        total = self.r_score + self.f_score + self.m_score
        if total >= 13:
            return "Champions"
        if total >= 10:
            return "Loyal"
        if self.r_score >= 4:
            return "Recent"
        if self.f_score >= 4:
            return "Frequent"
        if total <= 5:
            return "At Risk"
        return "Potential"


class RFMAnalyzer:
    def __init__(self, es_url: str = "http://localhost:9200", index: str = "passenger-events"):
        self.es = Elasticsearch(es_url)
        self.index = index

    def compute(self, top_n: int = 10_000) -> list[RFMScore]:
        raw = self._aggregate_from_es(top_n)
        return self._score(raw)

    def _aggregate_from_es(self, size: int) -> list[dict]:
        now = datetime.now(timezone.utc).isoformat()
        query = {
            "size": 0,
            "aggs": {
                "passengers": {
                    "terms": {"field": "passenger_id", "size": size},
                    "aggs": {
                        "last_trip": {"max": {"field": "timestamp"}},
                        "trip_count": {"value_count": {"field": "event_id"}},
                        "total_spend": {"sum": {"field": "fare"}},
                    },
                }
            },
        }

        resp = self.es.search(index=self.index, body=query)
        buckets = resp["aggregations"]["passengers"]["buckets"]

        results = []
        for b in buckets:
            last = datetime.fromisoformat(b["last_trip"]["value_as_string"].replace("Z", "+00:00"))
            recency_days = (datetime.now(timezone.utc) - last).days
            results.append(
                {
                    "passenger_id": b["key"],
                    "recency_days": recency_days,
                    "frequency": b["trip_count"]["value"],
                    "monetary": b["total_spend"]["value"],
                }
            )
        return results

    def _score(self, records: list[dict]) -> list[RFMScore]:
        if not records:
            return []

        recencies = np.array([r["recency_days"] for r in records])
        frequencies = np.array([r["frequency"] for r in records])
        monetaries = np.array([r["monetary"] for r in records])

        r_scores = self._quintile_score(recencies, reverse=True)
        f_scores = self._quintile_score(frequencies)
        m_scores = self._quintile_score(monetaries)

        return [
            RFMScore(
                passenger_id=r["passenger_id"],
                recency_days=r["recency_days"],
                frequency=r["frequency"],
                monetary=r["monetary"],
                r_score=int(r_scores[i]),
                f_score=int(f_scores[i]),
                m_score=int(m_scores[i]),
            )
            for i, r in enumerate(records)
        ]

    @staticmethod
    def _quintile_score(values: np.ndarray, reverse: bool = False) -> np.ndarray:
        percentiles = np.percentile(values, [20, 40, 60, 80])
        scores = np.digitize(values, percentiles) + 1
        if reverse:
            scores = 6 - scores
        return np.clip(scores, 1, 5)

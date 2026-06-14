# realtime-analytics-pipeline

A real-time passenger analytics pipeline handling **30,000 records/second** via Apache Kafka, with an Elasticsearch OLAP tier supporting k-means clustering, RFM segmentation, and anomaly detection.

This is a reference implementation of the architecture I built at Jarfpouyan Hooshmand for multi-modal transportation operators (airline, rail, intercity bus).

## Architecture

```
[Passenger Events]
       │
       ▼
[Kafka Topic: passenger-events]   ← Producer (30k rec/s peak)
       │
       ▼
[Consumer Workers]  (Celery + Django)
       │
   ┌───┴────────────────┐
   ▼                    ▼
[Elasticsearch]      [PostgreSQL]
 OLAP tier           Operational
 ─────────           ─────────────
 k-means             Transaction log
 RFM scoring         Carrier metadata
 Anomaly detection   Compliance records
 Sub-second queries
       │
       ▼
[REST API]  (Django + DRF)
       │
       ▼
[BI Dashboard / Reports]
```

## Key Components

| Module | Description |
|--------|-------------|
| `producer/producer.py` | Simulates 30k events/sec across airline, rail, bus |
| `pipeline/consumer.py` | Kafka → Elasticsearch bulk indexer (batched, offset-committed) |
| `analytics/rfm.py` | RFM segmentation via ES aggregations + quintile scoring |
| `analytics/clustering.py` | k-means clustering on travel behaviour features |

## Elasticsearch OLAP

All analytics queries hit Elasticsearch directly with zero pre-aggregation:

```python
# RFM segmentation across 1M+ records — sub-second
analyzer = RFMAnalyzer()
scores = analyzer.compute(top_n=100_000)

champions = [s for s in scores if s.segment == "Champions"]
at_risk    = [s for s in scores if s.segment == "At Risk"]
```

```python
# Behavioural clustering
clusterer = PassengerClusterer(n_clusters=5)
clusters = clusterer.fit_predict(top_n=50_000)
```

## Running locally

```bash
# Start all services (Kafka, Elasticsearch, Kibana, Redis, Postgres)
docker compose up -d

# Install dependencies
pip install -r requirements.txt

# Start the ingestion consumer
python -m pipeline.consumer

# Run the producer (in a separate terminal)
python producer/producer.py

# Explore data in Kibana: http://localhost:5601
```

## Tech Stack

- **Messaging**: Apache Kafka (Confluent) + confluent-kafka-python
- **Storage**: Elasticsearch 8 + PostgreSQL 16
- **Backend**: Django + Celery + Django REST Framework
- **Analytics**: scikit-learn (k-means), NumPy
- **Infrastructure**: Docker Compose, Redis (Celery broker)

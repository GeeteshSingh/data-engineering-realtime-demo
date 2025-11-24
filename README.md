# Realtime Kafka → Parquet → Streamlit Demo

Architecture:
![Architecture](working_architecture.png)

## Run locally
1. Start Kafka: `docker compose up -d`
2. Start Python consumer: `python kafka_to_parquet.py`
3. Start producer: `python producer/producer.py`
4. Run dashboard: `streamlit run analytics/streamlit_app.py`

Output directory: `./output` (parquet files)
┌───────────────┐       ┌─────────────┐       ┌────────────┐       ┌───────────────────┐
│ Event Producer│  ─→   │ Kafka Topic │  ─→   │Py Consumer │  ─→   │  Parquet Storage  │
└───────────────┘       └─────────────┘       └────────────┘       └──────────┬────────┘
                                                                              │
                                                                              ▼
                                                                  ┌─────────────────────┐
                                                                  │ Streamlit Dashboard │
                                                                  └─────────────────────┘


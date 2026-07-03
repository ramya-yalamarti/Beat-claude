# Architecture — Real-Time Analytics Pipeline (engineer-004)

## Data flow (SDK → dashboard)

```mermaid
flowchart LR
  SDK["JS SDK (unchanged)\n~50M events/day"] -->|HTTPS POST\nsame endpoint| ALB[ALB]
  ALB --> COL["Collector\n(ECS Fargate)\nvalidate envelope,\nreturn 200 fast"]
  COL -->|put_record| KDS[("Kinesis Data Streams\npartition = tenant#user\n24h+ retention")]
  COL -.->|Kinesis throttled?\nspill, never drop| SQS[["SQS fallback / WAL"]]
  SQS -.->|drain when clear| KDS

  KDS --> RT["Real-time consumer\nLambda / Managed Flink\nbatch=25, idempotent\n(dedupe on event_id)"]
  KDS --> FH["Firehose"]

  RT --> DDB[("DynamoDB\nhot aggregates,\nidentity map,\nsegment counters")]
  RT --> REDIS[("ElastiCache Redis\nsession state,\ndashboard cache")]
  RT --> EB["EventBridge/SNS\npersonalization triggers"]
  EB -->|webhook| CUST["Customer endpoint"]

  FH --> S3[("S3 raw + Parquet\ncrypto-shredded PII,\naudit/replay source")]
  S3 --> WH["Snowflake / BigQuery\n(customer exports)"]

  DDB --> DASH["Real-time dashboard\n< 5s"]
  REDIS --> DASH
```

## Why two consumer paths

| Path | Latency SLO | Store | Serves |
|------|-------------|-------|--------|
| **Hot** (Kinesis→Lambda→DynamoDB/Redis) | **< 5 s** | DynamoDB + Redis | live dashboards, personalization triggers, "viewed pricing 3×" segments |
| **Warm** (Kinesis→Firehose→S3→warehouse) | minutes (backfillable) | S3 + Snowflake/BigQuery | exports, ad-hoc analytics, reprocessing |

The **hot path** holds the SLO. The **warm path** is the durable system of record and the replay source; it is allowed to lag during spikes and backfill afterward. This split is the core cost/latency lever (see `cost_model.py`).

## The zero-loss mechanism (what the benchmark measures)

The SDK cannot change and must always get a fast `200`. So the collector **accepts first, buffers second, never blocks the caller**. When the primary stream is at capacity (a spike), overflow spills to a durable fallback (SQS/WAL) and drains back when capacity frees — it is never dropped on the floor. `pipeline.py` implements exactly this and toggles it on/off to produce the before/after in `results/benchmark.txt`.

## Migration (strangler-fig, dual-write)

```mermaid
flowchart TD
  P1["Phase 1: shadow\nnew collector runs in parallel,\ndual-write old + new,\nreconcile event counts"] --> P2
  P2["Phase 2: canary\ncut opt-in tenants' dashboards\nto new store, compare"] --> P3
  P3["Phase 3: cutover\nall tenants,\nkeep old warm 2 weeks"] --> P4["Phase 4: decommission old"]
  P2 -.rollback: feature-flag/DNS.-> P1
  P3 -.rollback.-> P2
```

Rollback at any phase is a feature-flag / DNS flip back to the old pipeline, which stays warm until decommission.

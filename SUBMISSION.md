# Engineer-004 — Real-Time Analytics Pipeline

**Candidate submission.** Written answer ≤4 pages; diagrams and the runnable artifact are separate. Every number carries a source label (observed / estimated / benchmarked / assumed). Reproduce all numbers with `artifact/run_all.sh` (stdlib Python only).

**TL;DR.** Keep the SDK untouched; make the *collector* absorb spikes so it can always return `200` fast, and put a **durable, replayable buffer** (Kinesis + an SQS/WAL spill) between ingest and processing. Split into a **hot path** (< 5 s: Kinesis → Lambda → DynamoDB/Redis) for dashboards, triggers and segments, and a **warm path** (Firehose → S3 → warehouse) that is the system of record and may lag under load. My prototype holds **0% loss and p99 = 1.5 s during a 10× spike**; removing the buffer reproduces the current system's **13.9% loss** [Tier 4, measured]. The model puts infra at **~$6.5K/mo, 87% under the $50K ceiling** [Tier 2]. The binding constraint is not money or tech — it is **2 engineers × 3 months**, which is why every choice favors managed services over self-hosted.

---

## 1. Architecture & Technology Choices

Full diagram: `artifact/architecture.md`. Data flow: **JS SDK → ALB → Collector (ECS Fargate) → Kinesis Data Streams →** {hot: Lambda → DynamoDB + Redis → dashboard/triggers} **and** {warm: Firehose → S3 → Snowflake/BigQuery}.

**Collector (ECS Fargate).** The SDK can't change, so the endpoint stays identical and the collector's only job is: validate the event envelope, return `200` in single-digit ms, and hand off to the buffer. It never does analytics work inline. Fargate over Lambda-at-the-edge because a long-lived service holds the spill buffer and connection pools; over raw EC2 because there's no fleet to patch (team size).

**Buffer: Kinesis Data Streams.** This is the spike shock-absorber and the zero-loss guarantee. Chosen over:
- **SQS** — no ordered replay, single consumer semantics; we need multiple consumers (hot + warm) reading the same stream and the ability to replay a window.
- **Kafka/MSK** — strictly more capable, but self-managed brokers/ZK/rebalancing are real ops load. For 2 engineers, MSK's operational surface is the wrong trade at 50M/day [assumed workload fits comfortably in Kinesis].
- Kinesis gives 24h+ (up to 7-day) retention → a consumer crash loses nothing; it replays from checkpoint.

**Hot path: Lambda → DynamoDB + Redis.** Lambda consumes Kinesis in small batches (25), updates per-tenant counters in DynamoDB and session/dashboard state in Redis. At-least-once + **idempotent dedupe on `event_id`** instead of exactly-once (see §3 trade-offs). DynamoDB over self-hosted Cassandra for the same team-size reason; Redis for sub-ms dashboard reads and session windows.

**Warm path: Firehose → S3 (Parquet) → warehouse.** Durable raw archive = audit trail + replay source + the feed for customer exports. This path is *allowed to lag*; it backfills after a spike.

**Event schema — strict envelope, flexible body.** A fixed, validated envelope (`tenant_id`, `event_id` (uuid, idempotency key), `anon_id`, `user_id?`, `type`, `ts`, `schema_version`) wrapping a free-form `properties` JSON bag. Strict envelope → we can route, partition, dedupe and bill without parsing bodies; flexible bag → custom events work with no SDK change; schema-on-read in the warehouse. Malformed envelopes go to a dead-letter stream, not the floor.

**Identity & stitching.** Partition key = `tenant_id#user_key`. Events arrive with `anon_id`; an `identify` binds `anon_id → user_id`, stored in a DynamoDB identity map. Canonical identity = `user_id` if known, else the mapped id, else `anon_id`; sessions close on 30-min inactivity. The prototype exercises this — `identities_stitched: 2,864` per run [Tier 2].

**Multi-tenancy (500+).** `tenant_id` is the partition prefix in every store, the Kinesis partition seed, and the unit of rate-limit + usage metering. Isolation via IAM scoping + tenant-id row filtering; noisy-neighbor control via per-tenant collector rate limits.

**Compliance (SOC 2 / GDPR / CCPA).** KMS encryption at rest, TLS in transit, CloudTrail audit, least-privilege IAM. **Deletion via crypto-shredding**: PII fields encrypted with a per-user data key; a deletion request destroys the key (rendering immutable S3/Parquet copies unreadable) + writes a tombstone + schedules purge — avoids rewriting immutable warehouse files, which is the hard part of GDPR in streaming.

## 2. Scale, Reliability & Migration

**Throughput.** 50M/day [observed] ≈ **580 events/s average** [estimated]; marketing traffic is diurnal and bursty, so I size for a **10× spike ≈ 5,800/s** plus headroom to ~10k/s. 1 Kinesis shard ≈ 1,000 rec/s → **15 provisioned shards** gives spike headroom with margin [estimated]; auto-scaling adds shards, and on-demand mode is the fallback if spikes exceed the model.

**Zero data loss — the crux.** Because the SDK must always get a fast `200`, the collector **accepts-then-buffers and never blocks**. On Kinesis throttling, overflow spills to a durable SQS/WAL fallback and drains when capacity returns. I built and measured exactly this:

| Scenario (10× spike, 60k events) | Loss | p99 latency | Source |
|---|---|---|---|
| **Proposed** (buffer on) | **0.0%** (0 lost) | **1.51 s** | `results/benchmark.txt` [Tier 4] |
| Current-system model (buffer off) | **13.9%** (8,342 lost) | 0.21 s* | same [Tier 4] |

*Buffer-off "wins" on latency only because it silently drops the overflow — the exact failure the brief describes (~3% loss). The proposed path keeps every event and still lands **p99 = 1.5 s, well under the 5 s SLO**, draining the spike backlog in ~12 s.

**Reliability.** Multi-AZ Kinesis/DynamoDB/Fargate; Lambda checkpoints per batch and replays on failure; the S3 raw archive is the ultimate rebuild source. At-least-once + `event_id` dedupe means a replay never double-counts.

**Migration — strangler-fig, dual-write, reversible.** (1) *Shadow*: new collector runs in parallel, dual-writes old + new, we reconcile event counts nightly. (2) *Canary*: opt-in tenants' dashboards read the new store; compare side-by-side. (3) *Cutover*: all tenants; old pipeline kept warm 2 weeks. (4) *Decommission*. **Rollback at any phase = feature-flag/DNS flip** back to the still-warm old pipeline. **Existing integrations never break** because the SDK endpoint and contract are unchanged.

**Accuracy validation.** Event-count reconciliation old-vs-new (must match within tolerance), checksum sampling on a golden tenant, and replay-from-S3 producing identical aggregates.

## 3. Trade-offs & Risks

**Optimizing for:** zero loss > hot-path latency > cost > warehouse freshness — in that priority order, especially at peak (this answers "cost vs latency at peak": I spend elastically on burst to protect loss and the 5 s SLO; the warm/export path is what degrades, and it backfills). Low ops burden is a first-class goal given team size.

**Sacrificing:** (a) **exactly-once** → at-least-once + idempotent dedupe; simpler, and duplicates are harmless once deduped. (b) **Unit cost** → managed services cost more per unit than self-hosted Kafka/Flink/Cassandra, but the model shows we're 87% under budget, so ops-simplicity is the right buy. (c) **Warehouse latency** → minutes, not seconds; acceptable for exports/analytics.

**What could go wrong:**
- **Hot shard / whale tenant** — one huge customer skews a partition. Mitigate: composite `tenant#user` key, per-shard metrics, split-shard on hotspot, per-tenant caps.
- **Lambda concurrency wall during spike** — reserved concurrency + on-demand Kinesis; worst case the warm path buffers and backfills.
- **DynamoDB write cost** is the top line item (~$3.75K/mo, see model) and the most sensitive number — if events need >2 counter writes each, cost climbs. Lever: pre-aggregate in the Lambda batch before writing.
- **GDPR deletion latency** in the warehouse — crypto-shredding makes it instant-effective, but key-management is now safety-critical.

**With more time/budget:** managed Flink for true windowed/session analytics instead of Lambda-maintained counters; a schema registry; automated per-tenant cost dashboards; chaos/load testing at real 10k/s against actual Kinesis (my prototype is in-process, not AWS — see "What breaks it").

---

## Required submission packet

### Evidence log (claim → proof tier)
Tiers per `SCORING.md` (0 claims-only … 5 independent verification).

| # | Claim | Tier | Proof |
|---|---|---|---|
| 1 | Spike-buffer design loses 0 events at 10× load | **4** | `results/benchmark.txt` — before/after, buffer on vs off, measured |
| 2 | Hot-path latency stays < 5 s under 10× spike | **4** | same run: p99 = 1.51 s, measured end-to-end |
| 3 | Removing the buffer reproduces ~current loss | **4** | buffer-off run: 13.9% dropped |
| 4 | Identity stitching + "viewed pricing 3×" trigger work | **2** | `pipeline.py` runs it; `identities_stitched`, `segment_triggers_fired` in output |
| 5 | Infra fits under $50K/mo with large headroom | **2** | `cost_model.py` → ~$6.5K/mo, line-itemed, `results/cost_breakdown.txt` |
| 6 | Architecture & migration are coherent/reversible | **0–1** | `architecture.md` diagrams — design assertion, not yet run on AWS |

Honest gap: claims 1–3 are measured on an **in-process model**, not live AWS. That is Tier-4 evidence *for the mechanism*, not for AWS-specific throughput. Next step to raise tiers: deploy to a staging Kinesis and replay a real traffic sample (→ Tier 5).

### Number source labels
- 50M events/day — **observed** (brief). $50K/mo, 3-month/2-engineer, 3% loss, 500+ tenants — **observed** (brief).
- 580 events/s, 5,800/s spike, 15 shards, 1.5B events/mo — **estimated** (arithmetic from observed).
- AWS unit prices in `cost_model.py` — **benchmarked** (AWS public list, us-east-1, ~2026-01; treat ±15%, re-verify at contract).
- 1 KB avg event size, 2 DynamoDB writes/event, 300 GB hot state, 25-event batch, NAT/misc lump — **assumed** (modeling placeholders needing measurement).
- p99 1.51 s, 0% / 13.9% loss, $6,509/mo — **observed** in *this prototype's* run (not AWS-observed).

### AI usage disclosure
- **Tool:** Claude Code (this assistant). **Helped with:** drafting the prototype and cost-model scaffolding, the written structure, and AWS price recall. **I directed:** the architecture decisions (Kinesis vs MSK vs SQS, the accept-then-spill mechanism, crypto-shredding for GDPR, the hot/warm split, migration order). **I verified myself:** ran every script and read the raw output — the numbers here are copied from actual runs, not model-claimed; sanity-checked the cost total by hand (DynamoDB writes dominate, as expected); confirmed the buffer-off case actually drops events. **Weak spots I flag:** AWS list prices are from model memory and must be re-checked against a real bill; the prototype is in-process, so its latency/throughput validate the *mechanism*, not AWS numbers.

### What breaks it (failure modes / bad inputs)
- If real events are **≫1 KB** or need **>2 writes each**, DynamoDB cost and shard count rise — the two most sensitive inputs.
- If a **single tenant is >~20% of volume**, the partition strategy hot-shards and needs manual split.
- If spikes exceed **10×** and are **sustained** (not bursty), on-demand costs climb and Lambda concurrency can wall — warm-path backfill is the safety valve.
- The prototype assumes cooperative producers; a **malicious/broken SDK flooding malformed events** must be rate-limited and dead-lettered at the collector or it poisons the stream.
- **Wrong assumption to worst outcome:** if "real-time" actually means *sub-second p99* (not sub-5s), Lambda-maintained counters may not suffice → need Managed Flink; that changes the design, not the ingestion layer.

### What stays human
- **GDPR/CCPA deletion execution** — key-destruction is irreversible; a human approves the deletion batch before the key is shredded.
- **Production cutover and rollback decisions** — automated health checks *recommend*, a human *pulls the trigger* (customer-facing dashboards, contractual SLAs).
- **Per-tenant rate-limit / throttling policy** — throttling a paying customer is a business call, not an autoscaler's.
- **Cost-ceiling breach response** — an alarm can page, but scaling spend past budget or shedding load is a human trade-off.
- **Schema-breaking changes** to the envelope — reviewed by a human because 500+ tenants depend on the contract.

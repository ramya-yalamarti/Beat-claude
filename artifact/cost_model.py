#!/usr/bin/env python3
"""
cost_model.py — Line-item monthly infra cost model for the pipeline.

Every rate is a named parameter with a source label so a reviewer can swap in
contract pricing. The goal is not a precise bill; it is to show the design fits
inside the $50K/month ceiling with large headroom, and to expose WHICH lever
(not the total) actually matters.

Source labels:
  [benchmarked] = AWS public list price, us-east-1, on-demand, retrieved 2026-01.
                  Prices drift; treat as +/- 15% and re-verify at contract.
  [assumed]     = a modeling placeholder; the real value needs measurement.
  [estimated]   = derived by arithmetic from the two above.

Run: python3 cost_model.py
"""

HOURS_PER_MONTH = 730

# --- workload (see SUBMISSION.md "Number source labels") ---
EVENTS_PER_DAY = 50_000_000          # [observed] from brief
EVENTS_PER_MONTH = EVENTS_PER_DAY * 30  # [estimated] = 1.5B
AVG_EVENT_KB = 1.0                   # [assumed] typical JSON event ~1KB
EVENTS_PER_MONTH_B = EVENTS_PER_MONTH / 1e9

# --- rates ---
RATES = {
    # Kinesis Data Streams, provisioned
    "kinesis_shard_hour":      (0.015,  "benchmarked", "$/shard-hour"),
    "kinesis_put_units_per_M": (0.014,  "benchmarked", "$/1M PUT payload units (25KB)"),
    # Lambda (real-time consumer, batched)
    "lambda_per_M_req":        (0.20,   "benchmarked", "$/1M requests"),
    "lambda_gb_second":        (0.0000166667, "benchmarked", "$/GB-second"),
    # DynamoDB on-demand (hot aggregate + identity store)
    "ddb_wru_per_M":           (1.25,   "benchmarked", "$/1M write request units"),
    "ddb_rru_per_M":           (0.25,   "benchmarked", "$/1M read request units"),
    "ddb_storage_gb":          (0.25,   "benchmarked", "$/GB-month"),
    # Firehose -> S3 (warehouse path)
    "firehose_per_gb":         (0.029,  "benchmarked", "$/GB ingested"),
    # S3
    "s3_storage_gb":           (0.023,  "benchmarked", "$/GB-month"),
    # ElastiCache Redis (session/state + dashboard cache)
    "redis_node_hour":         (0.226,  "benchmarked", "cache.r6g.large $/hour"),
    # ECS Fargate collector fleet
    "fargate_vcpu_hour":       (0.04048, "benchmarked", "$/vCPU-hour"),
    "fargate_gb_hour":         (0.004445, "benchmarked", "$/GB-hour"),
    # NAT + data transfer + observability, lumped
    "misc_monthly":            (1500.0, "assumed", "NAT/egress/CloudWatch/misc lump"),
}


def r(key):  # rate value
    return RATES[key][0]


def line_items():
    items = []

    # --- Kinesis: shards sized for 10x spike headroom ---
    # 1 shard ~= 1000 rec/s. Baseline ~580/s; provision for spike + safety.
    shards = 15  # [estimated] 10x-spike headroom on a ~580/s baseline
    kinesis_shard = shards * r("kinesis_shard_hour") * HOURS_PER_MONTH
    put_units = EVENTS_PER_MONTH / 1e6  # 1 unit/event at <=25KB
    kinesis_put = put_units * r("kinesis_put_units_per_M")
    items.append(("Kinesis Data Streams (shards)", kinesis_shard,
                  f"{shards} shards x {HOURS_PER_MONTH}h"))
    items.append(("Kinesis Data Streams (PUT units)", kinesis_put,
                  f"{EVENTS_PER_MONTH/1e9:.2f}B events"))

    # --- Lambda: batch 25 events/invoke, 150ms @ 512MB ---
    batch = 25
    invokes_M = (EVENTS_PER_MONTH / batch) / 1e6
    lambda_req = invokes_M * r("lambda_per_M_req")
    gb_s = (EVENTS_PER_MONTH / batch) * 0.150 * 0.5  # 150ms, 0.5GB
    lambda_compute = gb_s * r("lambda_gb_second")
    items.append(("Lambda (requests)", lambda_req, f"{invokes_M:.1f}M invokes @ batch {batch}"))
    items.append(("Lambda (compute)", lambda_compute, f"{gb_s/1e6:.1f}M GB-s"))

    # --- DynamoDB: ~2 counter writes/event (batched), light dashboard reads ---
    wru_M = (EVENTS_PER_MONTH * 2) / 1e6
    ddb_write = wru_M * r("ddb_wru_per_M")
    rru_M = 200  # [assumed] dashboard/query reads per month
    ddb_read = rru_M * r("ddb_rru_per_M")
    ddb_store = 300 * r("ddb_storage_gb")  # [assumed] 300GB hot state
    items.append(("DynamoDB (writes)", ddb_write, f"{wru_M:.0f}M WRU (2/event)"))
    items.append(("DynamoDB (reads+storage)", ddb_read + ddb_store, "dashboard reads + 300GB"))

    # --- Firehose -> S3 raw/parquet ---
    gb_month = EVENTS_PER_MONTH * AVG_EVENT_KB / 1e6  # KB->GB
    firehose = gb_month * r("firehose_per_gb")
    items.append(("Kinesis Firehose", firehose, f"{gb_month:,.0f} GB/mo"))

    # --- S3: 90-day retention of compressed parquet (~3:1) ---
    s3_gb = gb_month * 3 / 3.0  # 3 months retained, 3:1 compression -> ~= 1 month raw
    s3 = s3_gb * r("s3_storage_gb")
    items.append(("S3 storage", s3, f"~{s3_gb:,.0f} GB (90d, compressed)"))

    # --- ElastiCache Redis: 3-node cluster ---
    redis = 3 * r("redis_node_hour") * HOURS_PER_MONTH
    items.append(("ElastiCache Redis", redis, "3x cache.r6g.large"))

    # --- Fargate collector: avg 8 vCPU + 16GB across fleet, 2x for spikes ---
    fargate = (8 * r("fargate_vcpu_hour") + 16 * r("fargate_gb_hour")) * HOURS_PER_MONTH
    items.append(("Fargate collector fleet", fargate, "~8 vCPU / 16 GB avg"))

    # --- misc lump ---
    items.append(("NAT / egress / observability", r("misc_monthly"), "[assumed] lump"))

    return items


def main():
    items = line_items()
    total = sum(v for _, v, _ in items)
    ceiling = 50_000

    print("=" * 74)
    print(f"  MONTHLY INFRA COST MODEL   (workload: {EVENTS_PER_MONTH/1e9:.2f}B events/mo)")
    print("=" * 74)
    print(f"  {'component':<34}{'$/month':>12}   note")
    print("  " + "-" * 70)
    for name, val, note in sorted(items, key=lambda x: -x[1]):
        print(f"  {name:<34}{val:>12,.0f}   {note}")
    print("  " + "-" * 70)
    print(f"  {'TOTAL':<34}{total:>12,.0f}")
    print(f"  {'BUDGET CEILING':<34}{ceiling:>12,.0f}")
    print(f"  {'HEADROOM':<34}{ceiling-total:>12,.0f}   "
          f"({100*(ceiling-total)/ceiling:.0f}% under)")
    print("=" * 74)
    print("  Takeaway: infra is NOT the binding constraint at 50M/day; the")
    print("  design lands well under budget. The real ceiling is the 2-engineer,")
    print("  3-month team capacity -> favor managed services over self-hosted.")
    print("  Numbers move most on: DynamoDB write pattern and Kinesis shard count.")
    print("=" * 74)


if __name__ == "__main__":
    main()

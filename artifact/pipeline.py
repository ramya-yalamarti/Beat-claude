#!/usr/bin/env python3
"""
pipeline.py — Runnable prototype + benchmark for the real-time analytics pipeline.

This is a scaled-down, in-process model of the ingestion path described in
SUBMISSION.md. It is NOT the production system; it exists to *measure the one
mechanism the whole design hinges on*: can a bounded, spike-absorbing buffer
hold end-to-end latency under 5s AND lose zero events during a 10x traffic
spike — and what happens if you remove that buffer (the current system's bug).

Models:
  Producer(s)  -> Collector -> primary queue (models a Kinesis shard's capacity)
                                    |  (on overflow)
                                    v
                              spill buffer (models an SQS/WAL fallback)
                                    |
  Consumer(s)  <---- drainer keeps primary fed from spill

Two knobs make it a real before/after experiment:
  --spill / --no-spill   : enable/disable the zero-loss overflow buffer
  --spike-mult N         : multiply arrival rate by N during the spike window

Everything is stdlib. Run:  python3 pipeline.py --help
"""

import argparse
import json
import queue
import random
import statistics
import sys
import threading
import time
from dataclasses import dataclass, field


# --------------------------------------------------------------------------
# Event + aggregate model
# --------------------------------------------------------------------------
@dataclass
class Event:
    tenant_id: str
    anon_id: str
    user_id: str | None
    etype: str            # page_view | click | form_submit | custom
    ts_enqueued: float    # wall-clock when accepted by collector
    props: dict = field(default_factory=dict)


class AggregateStore:
    """Models the hot serving store (DynamoDB/Redis counters).

    Keeps per-tenant rolling counters and an identity map so we can also
    demonstrate identity stitching and the 'viewed pricing 3x' segment trigger.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.counts: dict[tuple[str, str], int] = {}          # (tenant, etype) -> n
        self.identity: dict[str, str] = {}                    # anon_id -> user_id
        self.pricing_views: dict[tuple[str, str], int] = {}   # (tenant, ident) -> n
        self.triggers_fired = 0

    def apply(self, e: Event):
        with self._lock:
            self.counts[(e.tenant_id, e.etype)] = self.counts.get((e.tenant_id, e.etype), 0) + 1

            # Identity stitching: an 'identify' prop binds anon_id -> user_id.
            ident = e.user_id or self.identity.get(e.anon_id) or e.anon_id
            if e.user_id:
                self.identity[e.anon_id] = e.user_id

            # Behavioral segment: "viewed pricing 3x" -> personalization trigger.
            if e.etype == "page_view" and e.props.get("path") == "/pricing":
                k = (e.tenant_id, ident)
                self.pricing_views[k] = self.pricing_views.get(k, 0) + 1
                if self.pricing_views[k] == 3:
                    self.triggers_fired += 1


# --------------------------------------------------------------------------
# The pipeline
# --------------------------------------------------------------------------
class Pipeline:
    def __init__(self, shard_capacity: int, n_consumers: int, per_event_ms: float,
                 use_spill: bool):
        # primary queue models finite shard/consumer capacity (bounded on purpose)
        self.primary: queue.Queue = queue.Queue(maxsize=shard_capacity)
        self.spill: queue.Queue = queue.Queue()   # unbounded fallback (durable buffer)
        self.use_spill = use_spill
        self.per_event_s = per_event_ms / 1000.0
        self.n_consumers = n_consumers
        self.store = AggregateStore()

        self.accepted = 0
        self.dropped = 0
        self.processed = 0
        self.latencies: list[float] = []
        self._stat_lock = threading.Lock()
        self._stop = threading.Event()

    # --- collector: the SDK-facing accept path (must never block the caller) ---
    def collect(self, e: Event):
        try:
            self.primary.put_nowait(e)
            with self._stat_lock:
                self.accepted += 1
            return
        except queue.Full:
            if self.use_spill:
                # Overflow goes to the durable fallback instead of the floor.
                self.spill.put(e)
                with self._stat_lock:
                    self.accepted += 1
            else:
                # Current-system behavior: shard throttles -> event is LOST.
                with self._stat_lock:
                    self.dropped += 1

    # --- drainer: refill primary from spill as capacity frees up ---
    def _drainer(self):
        while not self._stop.is_set() or not self.spill.empty():
            try:
                e = self.spill.get(timeout=0.05)
            except queue.Empty:
                continue
            # block until there is room; this is the backpressure that bounds latency
            self.primary.put(e)

    # --- consumer: process events, record end-to-end latency ---
    def _consumer(self):
        while True:
            try:
                e = self.primary.get(timeout=0.1)
            except queue.Empty:
                if self._stop.is_set() and self.primary.empty() and self.spill.empty():
                    return
                continue
            if self.per_event_s:
                time.sleep(self.per_event_s)   # models processing work
            self.store.apply(e)
            lat = time.time() - e.ts_enqueued
            with self._stat_lock:
                self.processed += 1
                self.latencies.append(lat)

    def start(self):
        self._threads = []
        if self.use_spill:
            t = threading.Thread(target=self._drainer, daemon=True)
            t.start()
            self._threads.append(t)
        for _ in range(self.n_consumers):
            t = threading.Thread(target=self._consumer, daemon=True)
            t.start()
            self._threads.append(t)

    def stop_and_join(self):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=30)


# --------------------------------------------------------------------------
# Load generator
# --------------------------------------------------------------------------
TENANTS = [f"t{i:03d}" for i in range(50)]     # subset of the 500+ tenant fleet
ETYPES = ["page_view", "click", "form_submit", "custom"]


def make_event(rng: random.Random) -> Event:
    tenant = rng.choice(TENANTS)
    # Bounded visitor population per run so repeat-visit segments actually fire
    # (real fleets have far more visitors; this keeps the demo observable).
    anon = f"a{rng.randint(0, 3000)}"
    # 15% of events carry an identify (user_id) -> exercises identity stitching
    user = f"u{rng.randint(0, 1500)}" if rng.random() < 0.15 else None
    etype = rng.choices(ETYPES, weights=[70, 20, 5, 5])[0]
    props = {}
    if etype == "page_view":
        # 12% of page views hit /pricing -> exercises the 3x segment trigger
        props["path"] = "/pricing" if rng.random() < 0.12 else "/home"
    return Event(tenant, anon, user, etype, time.time(), props)


def run(args) -> dict:
    rng = random.Random(42)  # deterministic
    pipe = Pipeline(
        shard_capacity=args.shard_capacity,
        n_consumers=args.consumers,
        per_event_ms=args.per_event_ms,
        use_spill=args.spill,
    )
    pipe.start()

    total = args.events
    base_rate = args.rate                       # events/sec baseline
    spike_start = int(total * 0.4)
    spike_end = int(total * 0.6)

    t0 = time.time()
    sent = 0
    next_emit = time.time()
    while sent < total:
        in_spike = spike_start <= sent < spike_end
        rate = base_rate * (args.spike_mult if in_spike else 1)
        interval = 1.0 / rate
        e = make_event(rng)
        pipe.collect(e)
        sent += 1
        next_emit += interval
        sleep = next_emit - time.time()
        if sleep > 0:
            time.sleep(sleep)
    produce_s = time.time() - t0

    pipe.stop_and_join()
    drain_s = time.time() - t0

    lat = sorted(pipe.latencies)
    def pct(p):
        if not lat:
            return 0.0
        i = min(len(lat) - 1, int(p / 100 * len(lat)))
        return lat[i]

    result = {
        "config": {
            "events": total, "base_rate_eps": base_rate, "spike_mult": args.spike_mult,
            "shard_capacity": args.shard_capacity, "consumers": args.consumers,
            "per_event_ms": args.per_event_ms, "spill_enabled": args.spill,
        },
        "produced": sent,
        "accepted": pipe.accepted,
        "dropped": pipe.dropped,
        "processed": pipe.processed,
        "loss_pct": round(100 * pipe.dropped / sent, 3) if sent else 0,
        "latency_s": {
            "p50": round(pct(50), 3), "p95": round(pct(95), 3),
            "p99": round(pct(99), 3), "max": round(max(lat), 3) if lat else 0,
        },
        "throughput_eps_effective": round(pipe.processed / drain_s, 1) if drain_s else 0,
        "produce_seconds": round(produce_s, 2),
        "drain_seconds": round(drain_s, 2),
        "segment_triggers_fired": pipe.store.triggers_fired,
        "identities_stitched": len(pipe.store.identity),
    }
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--events", type=int, default=60000)
    ap.add_argument("--rate", type=float, default=4000, help="baseline events/sec")
    ap.add_argument("--spike-mult", type=float, default=10.0)
    ap.add_argument("--shard-capacity", type=int, default=1500,
                    help="primary queue depth; models finite shard/consumer capacity")
    ap.add_argument("--consumers", type=int, default=8)
    ap.add_argument("--per-event-ms", type=float, default=1.0)
    spill = ap.add_mutually_exclusive_group()
    spill.add_argument("--spill", dest="spill", action="store_true", default=True,
                       help="enable zero-loss overflow buffer (default)")
    spill.add_argument("--no-spill", dest="spill", action="store_false",
                       help="disable overflow buffer (models current broken system)")
    ap.add_argument("--json", action="store_true", help="emit JSON only")
    args = ap.parse_args()

    result = run(args)
    if args.json:
        print(json.dumps(result))
        return

    c = result["config"]
    print("=" * 68)
    print(f"  spill_enabled={c['spill_enabled']}  spike_mult={c['spike_mult']}x  "
          f"base_rate={c['base_rate_eps']}/s")
    print("=" * 68)
    print(f"  produced          : {result['produced']:,}")
    print(f"  processed         : {result['processed']:,}")
    print(f"  dropped (LOST)    : {result['dropped']:,}   ({result['loss_pct']}%)")
    print(f"  latency p50/p95/p99/max (s): "
          f"{result['latency_s']['p50']}/{result['latency_s']['p95']}/"
          f"{result['latency_s']['p99']}/{result['latency_s']['max']}")
    print(f"  effective throughput: {result['throughput_eps_effective']:,}/s")
    print(f"  drain time        : {result['drain_seconds']}s")
    print(f"  segment triggers  : {result['segment_triggers_fired']} "
          f"(viewed /pricing 3x)")
    print(f"  identities stitched: {result['identities_stitched']:,}")
    print("=" * 68)


if __name__ == "__main__":
    main()

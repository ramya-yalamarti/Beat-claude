# Engineer-004 — Real-Time Analytics Pipeline (submission)

Challenge: [ericosiu/beat-claude · challenges/engineer-004](https://github.com/ericosiu/beat-claude/tree/main/challenges/engineer-004)

## What's here
| File | What it is |
|---|---|
| **[SUBMISSION.md](SUBMISSION.md)** | The written answer (≤4 pages) + required packet (evidence log, number labels, AI disclosure, failure modes, human boundaries) |
| **[artifact/architecture.md](artifact/architecture.md)** | System, hot/warm split, and migration diagrams (Mermaid) |
| **[artifact/pipeline.py](artifact/pipeline.py)** | Runnable prototype + benchmark of the zero-loss spike buffer, identity stitching, and the "viewed pricing 3×" trigger |
| **[artifact/cost_model.py](artifact/cost_model.py)** | Line-item monthly infra cost model with source-labeled rates |
| **[artifact/run_all.sh](artifact/run_all.sh)** | Reproduces every number in the submission |
| **[artifact/results/](artifact/results/)** | Captured output = the evidence (benchmark.txt, cost_breakdown.txt, JSON) |

## Reproduce the numbers (stdlib Python only, no installs)
```bash
cd artifact && ./run_all.sh
```

## Headline result
Under a 10× traffic spike, the proposed buffer holds **0% event loss at p99 = 1.5 s**; disabling the buffer (modeling the current system) reproduces **13.9% loss**. Modeled infra ≈ **$6.5K/mo, 87% under the $50K ceiling**. See `SUBMISSION.md` for full context, source labels, and honest evidence-tier gaps.

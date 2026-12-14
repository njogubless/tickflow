# tickflow

**Streaming market-data analytics in Go, with per-instrument state resident on the GPU.**
tickflow takes a feed of trades for thousands of instruments and, for every trade, produces:
a z-scored return and **price-anomaly flag** (bad prints, flash moves), a z-scored size and
**volume-anomaly flag** (block trades, bursts), running **VWAP**, and **OHLCV bars**.

Ticks flow through goroutine stages connected by bounded channels. The engine keeps every
instrument's statistics between batches (on the GPU, or across all CPU cores), so results
are **identical however the stream is cut into batches**. A test enforces this.

```
tickflow gen   -n 2000000 -syms 2000 -o ticks.bin        # synthetic feed with labelled anomalies
tickflow run   -in ticks.bin -syms 2000 -engine gpu -alerts alerts.jsonl -bars -metrics :9100
tickflow run   -live -syms 5000 -rate 500000 -duration 30s
tickflow bench -engine cpu1,cpu,gpu -syms 64,1024,16384 -batch 1024,16384,131072
tickflow eval                                            # detection quality + ablations
```

```json
{"type":"price_alert","sym":499,"ts_ns":4818380,"price":29.7056,"z":90.68,"vwap":28.5657}
{"type":"price_alert","sym":499,"ts_ns":4837755,"price":28.5334,"z":-77.91,"vwap":28.5656}
{"type":"bar","sym":364,"ts_ns":100001039,"ohlcv":[16.1372,16.1929,16.035,16.0592,11330]}
```
(The first two lines are a bad print and its revert, both caught. See [lesson 3](docs/lessons/03-masking.md) for why the second one is hard.)

## Why
Exchanges, brokers and market-surveillance teams all run this shape of system: a feed
handler, per-instrument rolling state, and alerts that must arrive within milliseconds.
- **Surveillance and risk:** bad prints and outsized trades need to be flagged before they
  reach a pricing model, a VWAP benchmark or a client report.
- **Scale is in the number of instruments:** US equities have ~10k symbols and options feeds
  have over a million contracts. That is exactly the axis a GPU parallelises over.

## Architecture

```mermaid
flowchart LR
    S[source<br/>file replay or live feed] -->|tick, bounded| B[batcher<br/>size or time flush<br/>quarantine bad ticks]
    B -->|"[]Tick, bounded"| E["engine goroutine<br/>runtime.LockOSThread<br/>(CUDA context lives here)"]
    E -->|group by instrument| K["kernel: 1 thread / instrument<br/>state in registers, written back once<br/>state stays on device between batches"]
    K --> E
    E -->|results, bounded| W[sink<br/>JSONL alerts + bars]
    E -.-> M[/metrics<br/>throughput, latency histograms,<br/>queue depth, blocked time, rejects/]
```

Per trade, per instrument (the same code in Go `step()` and the CUDA kernel):
1. `r = log(p / p_prev)`, z-scored against an EWMA mean and variance of past returns.
2. `log1p(size)`, z-scored the same way.
3. Flag if `|z| > 6` (price) or `z_vol > 4` (volume), after a 50-trade warm-up.
4. Update the EWMAs, **winsorizing** the update at 3 sd so one outlier cannot mask the next.
5. Update VWAP, and the current bar (or close it and emit OHLCV when the interval rolls over).

## Results

### Detection quality (`tickflow eval`, 1M ticks, 500 instruments, injected anomalies)
| config | spike recall | burst recall | precision | false alerts / M ticks |
|---|---:|---:|---:|---:|
| **configured** (winsorize 3 sd, volz 4) | **0.972** | **0.791** | **0.966** | 198 |
| no winsorizing | 0.461 | 0.774 | 0.950 | 180 |
| volz = z = 6 | 0.972 | 0.212 | 1.000 | 0 |
| naive (both) | 0.461 | 0.200 | 1.000 | 0 |

Winsorizing doubles spike recall: without it, the bad print inflates the variance so much
that its own revert looks normal ([lesson 3](docs/lessons/03-masking.md)).

### Throughput (CPU, this machine: 2 cores; GPU columns come from the Colab notebook)
| | ticks/s |
|---|---:|
| decode JSONL | 0.99 M |
| decode binary (29-byte records) | 84.6 M |
| engine, 1 core, 1024 instruments, 16k batches | 11.3 M |
| engine, 2 cores, same | 13.2 M |
| end to end, replay from JSONL | 0.70 M |
| end to end, replay from binary | 5.2 M |

**The engine isn't the bottleneck; text parsing is** (an 85× gap). Then the per-tick channel
send, then memory: at 16k instruments the per-symbol state stops fitting in cache.
[Lesson 4](docs/lessons/04-where-the-time-goes.md) walks through each one.

**GPU: not yet measured.** Run `notebooks/colab_tickflow.ipynb` on a T4 and fill in the
table. Expectation, stated up front: GPU parallelism equals *active instruments per batch*.
At 64 instruments only 64 threads run, so the CPU should win; the GPU should only pull ahead
with thousands of instruments and large batches. The bench sweeps both axes to show where the
crossover is.

## What's tested (`go test -race ./...`)
- CPU engine matches an **independent naive reference** to 1e-9 on 60k ticks.
- **Batching invariance:** batch sizes 1, 7, 1000 and 20000 give identical outputs.
- Detection recall and precision ≥ 0.8 on labelled anomalies.
- Bars are consistent (low ≤ open/close ≤ high) and conserve volume.
- Counting-sort and comparison-sort grouping agree.
- Pipeline output equals the direct engine output, in order; time flush works at low rates;
  a slow sink **blocks the source** (back-pressure) without losing ticks; cancellation
  **drains** (in == out); bad ticks are quarantined one by one, not per batch; engine errors
  and init failures surface.
- JSONL sink events match metrics; Prometheus output is well formed.
- The CUDA kernel compiles under real NVRTC (in CI, no GPU needed): 76 registers, no spills on sm_75.
- On a GPU: GPU output matches CPU (`--fmad=false`, same operation order).

## Run it
```bash
make build test                          # Go 1.22+, cgo; no CUDA toolkit needed to build
pip install nvidia-cuda-nvrtc-cu12       # optional: enables the kernel compile test
./bin/tickflow gen -o ticks.bin && ./bin/tickflow run -in ticks.bin -syms 1000 -alerts alerts.jsonl
```
The GPU path loads `libcuda` and NVRTC at runtime (dlopen), so the same binary runs on machines
with or without a GPU. Environment overrides: `TICKFLOW_LIBCUDA`, `TICKFLOW_NVRTC`.

## Lessons
1. [A recurrence, not a reduction: why one thread per instrument, and state that never leaves the GPU](docs/lessons/01-recurrences-and-resident-state.md)
2. [Batching invariance: the one test a streaming engine must have](docs/lessons/02-batching-invariance.md)
3. [Masking: how one bad print hides the next](docs/lessons/03-masking.md)
4. [Where the time actually goes: parsing, channels, empty buckets and cache misses](docs/lessons/04-where-the-time-goes.md)
5. [Back-pressure, drain and quarantine: operating a Go pipeline](docs/lessons/05-pipeline-operations.md)

More: [`docs/RESOURCES.md`](docs/RESOURCES.md) · [`ARTICLES.md`](ARTICLES.md)

## Talking about this project in an interview
- **Domain:** VWAP, OHLCV bars, EWMA volatility, bad-print detection, robust statistics.
- **Go:** bounded channels and back-pressure, drain-on-shutdown, a thread-locked engine
  goroutine for a CUDA context, lock-free metrics, `-race` clean.
- **GPU:** one thread per independent recurrence, state loaded into registers once per batch,
  state resident on the device so only new ticks cross PCIe, `--fmad=false` for parity.
- **Measured, not assumed:** the 85× decode gap, the masking ablation, the O(instruments)
  grouping cost, and two design bugs found by running it (batch-killing bad ticks, empty buckets).
- **Limits:** synthetic feed; trades only (no order book or quotes); one GPU; anomalies are
  statistical (no cross-instrument or venue logic); the GPU speed-up is unmeasured here.

## License
MIT

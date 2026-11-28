# Run 20261124T110619Z-seed42

The recorded stall run on the finished build. Summary and context:
[verification.md](../../verification.md#6-the-recorded-run).

| setting | value |
|---|---|
| scenario | `stall`, 20 minutes, on background traffic |
| seed, rate | 42, 6 orders a minute |
| profile | `local[*]`, new checkpoint, empty serving tables |
| A, I, P | 10 s, 3 s, 5 s |
| started | 2026-11-24 11:06:19.643 UTC |

## Files

| file | what it is |
|---|---|
| `manifest.jsonl` | the simulator's ground truth for this run |
| `manifest-check.txt` | `ManifestCheckDemo` output: the topic against the manifest |
| `reconcile.txt` | `OpsReconcileDemo` output: alerts, final stages and timings against the manifest |
| `console-served.log` | the console's first-served line for each alert |
| `serving.txt` | `docs/serving-queries.sql` run against Postgres after the run |

## The five alerts

Times in UTC. "Row" is when the alert row was committed to Postgres;
"served" is the first console snapshot that included it.

| order | alert | deadline | row | served | resolved by |
|---|---|---|---|---|---|
| RDB4XZ | not started | 11:08:49.643 | +17.2 s | +21.7 s | picking started, 11:10:49.643 |
| PDNA5V | not started | 11:10:49.643 | +14.1 s | +17.5 s | never: still open at the end |
| 7BVCRK | slow picking | 11:13:24.773 | +18.0 s | +18.3 s | last line picked, 11:15:24.773 |
| SKJ8V8 | waiting for rider | 11:13:27.563 | +18.2 s | +20.5 s | rider assigned, 11:15:27.563 |
| 5KXV3X | rider not collected | 11:15:45.661 | +15.1 s | +18.2 s | handover, 11:17:45.661 |

Every deadline and resolve time equals the one the manifest planned.

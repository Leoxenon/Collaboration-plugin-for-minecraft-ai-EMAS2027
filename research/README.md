# Study data and analysis

[Project](../README.md) · [Episode summaries](episodes.json) · [Counting rules](analysis.js)

These files accompany *Who Plans Next? Phase-Scoped Leadership for Embodied LLM Teams* by Xinyu Chen, Judy Li and Li Ning, prepared for EMAS 2027.

From the repository root, use Node.js 22 to recompute the per-task results, call totals and leadership counts.

```sh
node research/report.js
```

## Two evaluations

| Study | Episodes | Design |
| --- | ---: | --- |
| `task_suite` | 330 | 11 tasks × 3 modes × 10 runs |
| `leadership` | 40 | Place Torch and Iron Chestplate × 2 structured modes × 10 runs |

The June–July 2026 suite and September 2026 leadership study are reported separately. The later model backend could not be verified. Each episode used three agents and a 600-second soft deadline.

## Data dictionary

[episodes.json](episodes.json) contains a reduced export of the manuscript's per-run results and leadership sequences. Each object represents one team episode. The export omits original timestamps, run identifiers and raw chat.

| Field | Meaning |
| --- | --- |
| `study`, `task`, `mode` | Evaluation, recorded task name and coordination mode |
| `group` | A single resource, B paired resources, C dependencies, D split procedural memories |
| `success` | Logged task completion indicator, 0 or 1 |
| `calls` | Logged chat and code model invocations across agents, including failed episodes |
| `label`, `terms` | Figure 4 label and ordered election records, available only for Dynamic in the leadership study |

Calls measure invocation counts. Token usage, price and function-level call totals are unavailable. The suite includes two structured episodes with fewer than ten logged calls. Skipped prompts and missing log entries cannot be distinguished.

## Reading a trace

Place Torch run **T01** reached its goal. The recorded sequence was:

| Term | Trigger | Winner | New winner? |
| ---: | --- | --- | --- |
| 1 | Initial | Max | — |
| 2 | Phase boundary | Max | No |
| 3 | Heartbeat timeout | Max | No |
| 4 | Heartbeat timeout | Max | No |
| 5 | Phase boundary | Emily | Yes |
| 6 | Phase boundary | Emily | No |

Five re-elections produced one change. The analysis compares adjacent term numbers within each episode. Across all 20 Dynamic traces, 9 of 19 phase-boundary elections changed the winner. All 5 timeout elections returned the incumbent. A winner record alone cannot establish which graph was issued or restored.

## Interpretation and limits

- On groups A–C combined, Dynamic recorded seven fewer successes than Static. On group D it recorded eight more at an additional 2,035 calls. Task difficulty and supplied memories vary together.
- Runs were manually reset. In the main Place Torch comparison the two structured modes ran on different dates. All four Dynamic successes fell on July 24. The records cannot rule out batch effects.
- The controller's completion flag was checked in the client by an observer who knew the mode. No terminal world snapshots were retained.
- These summaries support recomputing descriptive results. They cannot reconstruct the original worlds, prompts, individual requests or the exact software revision of each historical run.

For new experiments, keep the two studies separate from any new data and record a commit hash, model version and independent terminal-state check for every run.

# Runtime reference

[Quick start](getting-started.md) | [Study results](../research/README.md)

## Execution model

- `BaseAgent` does **not** implement its own full planner.
- A subtask is executed by calling `agent.handleMessage(...)`, then waiting for the agent to settle, then running an LLM completion check.
- In practice, Collaboration currently clamps each assigned subtask to **one `handleMessage` iteration**, so subtasks should be decomposed as **single-command, directly executable steps**.
- `StateManager` is **local-first**. Remote agent state is only as good as what was observed or merged from messages.
- `BASELINE` does not use subtask decomposition. Each agent receives the full task through `agent.handleMessage(...)`; completion is judged with an LLM over task-time history and inventory changes.
- Baseline completion checks are idle-triggered and debounced, with a low-frequency fallback interval.

## Commands

- `!collaborationTask(task_name, requirement)`
- `!collaborationStatus()`
- `!collaborationCancel(task_id)`

`requirement` may include advancement hints:

```text
Build iron tools [adv:story/mine_stone,story/upgrade_tools]
```

## Coordination flow

1. A user creates a global task with `!collaborationTask(...)`.
2. In `STATIC`, the plugin elects or uses one leader for the whole task; each phase election refreshes all agents' candidacy/shared information and selects the next phase with that leader locked.
3. In `DYNAMIC`, each phase election selects both the leader and the next useful phase, so authority may change.
4. In both structured modes, the current leader decomposes only the selected phase into executable subtasks with `TaskDecomposer`.
5. `AgentCoordinator` assigns executable subtasks to available agents.
6. Agents report completion or failure through the task protocol.
7. The leader retries, rewrites, replans, or marks failure as needed.
8. In both structured modes, a completed phase is checked against the global task. If incomplete, phase progress is broadcast and a new election selects the next phase; `STATIC` forces the previous leader to win, while `DYNAMIC` leaves the winner unconstrained.
9. When the global task finishes, the leader broadcasts `td` and exports logs/metrics.

In `BASELINE`, the plugin skips election, decomposition, assignment, heartbeat, handoff, and retry/replan. It broadcasts `[BaselineTask] bs`, each agent runs the full global task prompt, and the first agent with LLM-verified completion broadcasts `[BaselineTask] bc`.

## Failure recovery

- Dynamic mode uses heartbeat-based leader monitoring.
- A leader can step down and trigger re-election.
- Dynamic mode also uses normal phase-transition elections: after a successful phase, the global completion checker either finishes the task or starts the next phase election.
- When `experiment_settings.enable_recovery_stall_reelection` is `true`, a dynamic leader also steps down after `leader_failure_threshold` consecutive recoveries without subtask completion. Set it to `false` to keep the same leader and allow unlimited recovery attempts inside the current phase.
- The recovery-stall switch does not disable phase-transition elections or heartbeat timeout failover. It only disables the mid-phase voluntary step-down caused by repeated failed recovery attempts.
- Recovery-stall re-election reopens voting; it does not force a different winner.
- Before re-election/takeover, the leader can broadcast task state handoff (`tsh`).
- Failed subtasks can be:
  - retried on the same agent
  - retried on another agent
  - rewritten into an easier single-command description
  - replaced by a finer-grained replan
  - included in a limited full-task rolling replan

## Message protocol

Runtime communication uses structured JSON chat messages with category prefixes:

- Election: `[ElectionBroadcast]`
- Task: `[TaskAssignment]`
- Baseline harness: `[BaselineTask]`

Important runtime message types include:

- Election: `es`, `c`, `vote_cast`, `er`, `lh`, `state_request`, `state_response`, `leader_step_down`
- Task: `ta`, `tc`, `tf`, `tp`, `pp`, `tsh`, `td`
- Baseline: `bs`, `bc`, `bf`, `bp`

Large messages are fragmented automatically. Runtime protocol settings are loaded from `protocol_config.json`, with code defaults only used as a fallback if the file cannot be read or is missing fields.

## Logging

Each task creates a task-specific log directory under `src/plugins/Collaboration/logs/<experimentId>/`.

- `raw/<experimentId>_agent_<id>_events.json|csv`: per-agent raw events
- `raw/<experimentId>_agent_<id>_tasks.csv`
- `raw/<experimentId>_agent_<id>_performance.csv`
- `<experimentId>_metrics.csv`: aggregated task metrics

Current exported aggregate metrics include:

- `tcr`
- `ttc_seconds`
- `cer`
- `coi`
- `llm_call_count`
- `action_count`
- `unique_action_count`
- `duplicated_action_count`

In `BASELINE`, `coi` is computed from ordinary non-protocol `bot.chat` traffic (`baseline_free_chat`). `[BaselineTask]` messages are treated as experiment harness traffic and excluded from COI.

## Configuration

`config.json` currently controls:

- `experiment_mode`
- `experiment_settings.max_concurrent_tasks`
- `experiment_settings.experiment_timeout_ms`
- `experiment_settings.base_agent_max_responses`
- `experiment_settings.max_task_retries`
- `experiment_settings.max_task_description_rewrites`
- `experiment_settings.max_full_task_replans`
- `experiment_settings.max_task_replans`
- `experiment_settings.election_timeout`
- `experiment_settings.heartbeat_interval`
- `experiment_settings.active_task_timeout_ms`
- `experiment_settings.leader_failure_threshold`
- `experiment_settings.enable_recovery_stall_reelection`
- `experiment_settings.baseline_max_responses`
- `experiment_settings.baseline_poll_interval_ms`
- `experiment_settings.baseline_completion_check_min_interval_ms`
- `static_coordinator.fixed_leader_id`
- `advancement_decomposition.enabled`

## Source map

- `main.js`: plugin lifecycle, commands, task timeout, experiment logging
- `modules/coordination/agent_coordinator.js`: task lifecycle, assignment, retry/replan, handoff
- `modules/dynamic_coordinator.js`: dynamic leader behavior
- `modules/static_coordinator.js`: static baseline behavior
- `modules/baseline_coordinator.js`: no-leader natural-language baseline behavior
- `modules/election/election_manager.js`: election, voting, heartbeat, re-election
- `modules/base_agent.js`: subtask execution wrapper around `agent.handleMessage(...)`
- `modules/task_decomposer.js`: LLM task decomposition and DAG building
- `modules/state_manager.js`: local state, filtered environment, task results, action history
- `modules/message_protocol.js`: JSON chat protocol, fragmentation, routing
- `data_logger.js`: per-agent raw logs and aggregated metrics

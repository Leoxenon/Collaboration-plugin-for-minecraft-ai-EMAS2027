# Collaboration Plugin for Minecraft AI

**Who plans the next phase when any teammate can do the work?**

This plugin lets a team of Minecraft agents vote on a planner and a goal for the next phase. The elected agent builds a dependency graph, assigns ready tasks and can execute them too. The [minecraft-ai framework](https://github.com/aeromechanic000/minecraft-ai) provides the bots, models and actions.

[Run the plugin](docs/getting-started.md) · [Explore the results](research/README.md) · [Runtime reference](docs/runtime.md) · [Contribute](CONTRIBUTING.md)

## Three ways to coordinate

| Mode | Who plans? | What happens after a phase? |
| --- | --- | --- |
| `BASELINE` | Each agent receives the full goal and can chat freely. | Agents work without a shared phase graph. |
| `STATIC` | The initial leader writes every graph. | The team votes on the next objective with the same planner. |
| `DYNAMIC` | The team elects a planner for each phase. | The incumbent can win again. A heartbeat timeout can also trigger an election during execution. |

### Example · Craft an iron chestplate

The agent who knows how much ore to collect can set the mining target while a teammate uses the pickaxe. A new planner can take over once the team is ready to smelt.

```mermaid
flowchart LR
    tools["Prepare tools<br/>Lucy plans"] -->|Vote| ore["Collect 8 raw iron<br/>Max plans"]
    ore -->|Vote| craft["Smelt and craft<br/>Emily plans"]
    craft --> goal["Check team<br/>inventory"]
    classDef phase fill:#e2f3ee,stroke:#28765f,color:#123d32
    class tools,ore,craft phase
```

This sequence illustrates the protocol. For an observed election sequence, see [Place Torch, run T01](research/README.md#reading-a-trace).

## Check the study results

With Node.js 22, run this command from the plugin directory. It reads 370 local episode summaries and needs no Minecraft server, model credentials or package installation.

```sh
node research/report.js
```

Across 11 tasks, each mode ran ten times per task. Failed episodes count toward the call totals.

| Mode | Goals reached | Logged model calls | Calls per episode |
| --- | ---: | ---: | ---: |
| Baseline | 39 / 110 | 2,675 | 24.3 |
| Static | 72 / 110 | 6,619 | 60.2 |
| Dynamic | 73 / 110 | 14,811 | 134.6 |

Dynamic finished one more episode overall than Static and used **2.24×** as many logged calls. On three tasks with split procedural memories, Dynamic finished **9/30** and Static **1/30**. The modes also differ in monitoring and recovery, so the comparison cannot isolate the effect of changing planners.

A separate 40-episode study recorded winners in the 20 Dynamic runs. Only **9 of 24** re-elections changed the winner. [Inspect the data and limitations](research/README.md).

## Run a task in Minecraft

Install the plugin as `src/plugins/Collaboration` in a compatible host, enable it for all three agents and start the host from its root. Follow the [setup guide](docs/getting-started.md) for dependencies and configuration. Then address one connected agent in chat.

```text
@Lucy !collaborationTask("collect_dirt", "Collect 10 dirt blocks")
@Lucy !collaborationStatus()
```

The default mode is `DYNAMIC`. Change `experiment_mode` in [config.json](config.json) and restart the team to compare modes.

## Research and citation

**Who Plans Next? Phase-Scoped Leadership for Embodied LLM Teams**

Xinyu Chen, Judy Li and Li Ning · Manuscript prepared for EMAS 2027

The [research directory](research/) contains the study summaries and analysis code. Use [CITATION.cff](CITATION.cff) to cite the software and record the commit used in your experiment.

## License and credits

The plugin is distributed under the [MIT License](LICENSE). Leoxenon and Judy2129 contributed to the implementation. The host framework is maintained separately and has its own license.

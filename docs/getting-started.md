# Run your first team task

[Overview](../README.md) · [Runtime reference](runtime.md) · [Study results](../research/README.md)

## Before you start

Use a private test world with trusted participants. The host may allow agents to generate and execute code. Isolate the game environment from personal files, keep provider keys out of this repository and review the host's execution settings. Model calls can incur charges.

The study used three bots in Minecraft Java 1.21.1. Use Node.js 22 and a compatible [minecraft-ai](https://github.com/aeromechanic000/minecraft-ai) installation with working model profiles. The plugin expects the host's `PluginInstance` loader, `agent.handleMessage` and `splitContentAndJSON` from `src/utils/generation.js`.

For an offline check, run `node research/report.js` from a standalone plugin checkout. The rest of this guide is for live tasks.

## 1. Install the plugin

From the root of a configured host installation, run the following only if `src/plugins/Collaboration` does not already exist. Keep the exact directory name and capitalization.

```sh
git clone https://github.com/Leoxenon/Collaboration-plugin-for-minecraft-ai-EMAS2027.git src/plugins/Collaboration
cd src/plugins/Collaboration
npm ci --ignore-scripts
npm test
```

If the plugin is already installed, skip the clone and run the other commands. The plugin uses `uuid` for ballot identifiers. The host manages its own dependencies separately.

## 2. Configure the team

1. Include `"Collaboration"` in the host's `settings.js` plugins array. Retain any other plugins you need.
2. Configure the host's game connection, model credentials and three distinct agent profiles. The examples use Lucy, Max and Emily.
3. Set `experiment_mode` in [config.json](../config.json) to `BASELINE`, `STATIC` or `DYNAMIC`. Use the same settings for all agents. Leave `static_coordinator.fixed_leader_id` at `null` to elect the first Static planner.
4. Prepare the world and inventories in Minecraft. Configuration fields such as `world_seed` and `initial_inventory` do not reset the world for you.

Start the Minecraft world. Open a terminal at the **host root** and run `node main.js`. Look for `Collaboration Plugin fully initialized` for each agent. The host loads the plugin entry point and supplies the agent instance.

## 3. Send one task

Use the name of a connected bot. Send the task once to one agent. It will notify the team.

```text
@Lucy !collaborationTask("collect_dirt", "Collect 10 dirt blocks")
@Lucy !collaborationStatus()
```

To stop the task, replace the example ID with the active task ID.

```text
@Lucy !collaborationCancel("task_1234567890")
```

Check the team inventory at the end. The logger reports what the controller judged complete. For a new experiment, also save an independent inventory or block-state record.

## 4. Inspect the output

Look in `src/plugins/Collaboration/logs/<experimentId>/` under the host. The metrics CSV contains one metric/value pair per row. Per-agent event logs live under `raw/`. Keep raw logs private since they may contain chat and environment details.

| Symptom | First check |
| --- | --- |
| Unknown command | Confirm the plugin name, the bot addressed and all three initialization messages. |
| Cannot import a module | Install plugin dependencies in this directory and check the host API requirements above. |
| Configuration falls back to defaults | Launch from the host root and verify the folder name and JSON syntax. |
| No election appears | Check the mode. Baseline uses free chat. In structured modes, check that bots receive each other's chat. |

The default task limit is 600 seconds. For comparisons, reset agents and world resources between runs and record the model backend, settings and commit.

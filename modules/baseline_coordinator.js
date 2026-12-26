/**
 * Baseline Coordinator for Collaboration Plugin
 *
 * Runs a global task without the Collaboration leadership mechanism. Every
 * agent receives the same task and may coordinate only through normal in-game
 * chat.
 */

import { AgentCoordinator } from './coordination/agent_coordinator.js';

export class BaselineCoordinator extends AgentCoordinator {
    constructor(stateManager, agentId, prompter, agent, config = {}) {
        super(stateManager, agentId, prompter, agent, config, { logPrefix: 'BaselineCoordinator' });

        this.activeBaselineTasks = new Map();
        this.baselineTimeoutMs = Number.isFinite(config.experiment_timeout_ms)
            ? config.experiment_timeout_ms
            : 300000;
        this.baselineMaxResponses = Number.isFinite(config.baseline_max_responses)
            ? config.baseline_max_responses
            : 5;
        this.baselinePollIntervalMs = Number.isFinite(config.baseline_poll_interval_ms)
            ? config.baseline_poll_interval_ms
            : 60000;
        this.completionCheckMinIntervalMs = Number.isFinite(config.baseline_completion_check_min_interval_ms)
            ? config.baseline_completion_check_min_interval_ms
            : 10000;
        this.protocolPrefixes = ['[BaselineTask]', '[TaskAssignment]', '[ElectionBroadcast]'];

        this._setupFreeChatLogging();
        this._setupIdleCompletionChecks();
    }

    async startElection(globalTask) {
        await this.startBaselineTask(globalTask, { broadcast: true });
    }

    async startBaselineTask(globalTask, options = {}) {
        if (!globalTask?.id) {
            throw new Error('Cannot start baseline task without a global task id');
        }

        const task = {
            ...globalTask,
            status: 'in_progress',
            baseline: true
        };
        this._setCurrentGlobalTask(task);
        this.currentTaskResolved = false;
        this.electionState = 'baseline';
        this.currentLeaderId = null;
        this.currentLeaderName = null;
        this.isLeader = false;

        if (options.broadcast) {
            await this.messageProtocol.sendMessage('bs', 'baseline', {
                task,
                experiment: task.logging || null,
                from: this.agentId,
                timestamp: Date.now()
            });
        }

        await this._startLocalBaselineExecution(task);
    }

    async _handleElectionMessage() {}

    _setupMessageListener() {
        const bot = this.stateManager.bot;
        if (!bot) {
            this._log('No bot available for baseline message handling', 'ERROR');
            return;
        }

        bot.on('chat', async (username, message) => {
            try {
                if (username === bot.username) return;

                this._log(`Processing baseline message from ${username}: ${String(message).substring(0, 100)}`, 'DEBUG');
                const messageId = `${username}_${message}`;
                if (this.processedMessageIds.has(messageId)) {
                    return;
                }
                this.processedMessageIds.add(messageId);
                if (this.processedMessageIds.size > 200) {
                    const firstId = this.processedMessageIds.values().next().value;
                    this.processedMessageIds.delete(firstId);
                }

                const processed = await this.messageProtocol.receiveMessage(message, username);
                if (!processed) return;

                if (processed.category === 'baseline') {
                    await this._handleBaselineMessage(processed.type, processed.data, processed.from || username);
                }
            } catch (error) {
                this._log(`Error processing baseline chat from ${username}: ${error.message}`, 'ERROR');
            }
        });

        this._log('Baseline message listener setup complete', 'INFO');
    }

    async _handleBaselineMessage(type, data, from) {
        switch (type) {
            case 'bs':
                await this._handleBaselineStart(data, from);
                break;
            case 'bc':
                await this._handleBaselineComplete(data, from);
                break;
            case 'bf':
                await this._handleBaselineFail(data, from);
                break;
        }
    }

    async _handleBaselineStart(data, from) {
        const task = data?.task;
        if (!task?.id) {
            this._log(`Ignoring invalid baseline start from ${from}`, 'WARN');
            return;
        }

        if (!this.dataLogger?.isActive && data?.experiment?.experimentId) {
            this.dataLogger.startExperiment(data.experiment);
        }

        this._log(`Received baseline task ${task.id} from ${from}`, 'INFO');
        await this.startBaselineTask(task, { broadcast: false });
    }

    async _handleBaselineComplete(data, from) {
        const taskId = data?.taskId || data?.globalTaskId;
        if (!taskId || !this.activeBaselineTasks.has(taskId)) {
            return;
        }

        this._log(`Baseline task ${taskId} completed by ${data?.agentId || from}`, 'INFO');
        await this._finalizeBaselineTask(taskId, {
            success: true,
            completedBy: String(data?.agentId ?? from ?? ''),
            method: data?.method || 'remote',
            reason: data?.reason || ''
        }, { broadcast: false });
    }

    async _handleBaselineFail(data, from) {
        const taskId = data?.taskId || data?.globalTaskId;
        if (!taskId || !this.activeBaselineTasks.has(taskId)) {
            return;
        }
        this._log(`Baseline failure notice for ${taskId} from ${from}: ${data?.reason || 'failed'}`, 'WARN');
    }

    async _startLocalBaselineExecution(task) {
        if (this.activeBaselineTasks.has(task.id)) {
            return;
        }

        const taskState = {
            task,
            startTime: Date.now(),
            historyStartIndex: this._getHistoryLength(),
            startInventory: this._getNormalizedInventory(),
            done: false,
            timeoutId: null,
            pollId: null,
            checkTimer: null,
            checkInFlight: false,
            lastCheckAt: 0,
            lastCheckSignature: null
        };
        this.activeBaselineTasks.set(task.id, taskState);

        if (this.dataLogger?.isActive) {
            this.dataLogger.logEvent(this.dataLogger.eventTypes.TASK_START, {
                taskId: task.id,
                agentId: this.agentId,
                mode: 'BASELINE'
            });
        }

        taskState.timeoutId = setTimeout(() => {
            this._finalizeBaselineTask(task.id, {
                success: false,
                reason: 'timeout'
            }, { broadcast: true }).catch(error => {
                this._log(`Failed to finalize timed out baseline task ${task.id}: ${error.message}`, 'ERROR');
            });
        }, this.baselineTimeoutMs);

        taskState.pollId = setInterval(async () => {
            if (taskState.done) return;
            this._scheduleCompletionCheck(task.id, 'fallback_poll');
        }, this.baselinePollIntervalMs);

        this._executeLocalBaselineTask(task).catch(async error => {
            this._log(`Baseline local execution error for ${task.id}: ${error.message}`, 'ERROR');
            await this.messageProtocol.sendMessage('bf', 'baseline', {
                taskId: task.id,
                agentId: this.agentId,
                reason: error.message,
                timestamp: Date.now()
            });
        });
    }

    async _executeLocalBaselineTask(task) {
        const prompt = this._buildBaselinePrompt(task);
        const source = this.agent?.name || `agent_${this.agentId}`;

        this._log(`Executing baseline global task ${task.id} locally`, 'INFO');
        await this.agent.handleMessage(source, prompt, this.baselineMaxResponses);
        await this._waitForAgentIdle();

        const taskState = this.activeBaselineTasks.get(task.id);
        this._logBaselineActions(task.id, taskState);
        this._scheduleCompletionCheck(task.id, 'handle_message_complete', { immediate: true });
    }

    _buildBaselinePrompt(task) {
        return `Task: ${task.name || task.id}
Requirement: ${task.requirement || task.description || ''}

You are one of multiple Minecraft agents in the same world.
Work with other in-game agents if helpful. You may communicate with them using normal Minecraft chat and minecraft-ai commands.
Collaborate organically with the other agents to complete the global task.`;
    }

    async _finalizeBaselineTask(taskId, result, options = {}) {
        const taskState = this.activeBaselineTasks.get(taskId);
        if (!taskState || taskState.done) {
            return;
        }

        taskState.done = true;
        if (taskState.timeoutId) clearTimeout(taskState.timeoutId);
        if (taskState.pollId) clearInterval(taskState.pollId);
        if (taskState.checkTimer) clearTimeout(taskState.checkTimer);
        this.activeBaselineTasks.delete(taskId);

        if (result.success && options.broadcast) {
            await this.messageProtocol.sendMessage('bc', 'baseline', {
                taskId,
                agentId: this.agentId,
                method: result.method || 'local',
                reason: result.reason || '',
                timestamp: Date.now()
            });
        }

        if (this.taskCompletionCallback) {
            await this.taskCompletionCallback(taskId, {
                success: !!result.success,
                taskId,
                taskName: taskState.task.name,
                completedBy: result.completedBy || null,
                completionMethod: result.method || (result.success ? 'baseline' : 'timeout'),
                reason: result.reason || ''
            });
        } else if (this.dataLogger?.isActive) {
            await this.dataLogger.stopExperiment({
                taskId,
                success: !!result.success,
                reason: result.reason || ''
            });
        }

        this._setCurrentGlobalTask(null);
        this.currentTaskResolved = true;

        // Enter idle state to wait for next task
        this._enterIdleState();
    }

    /**
     * Enter idle state to wait for next task after completion/failure
     */
    _enterIdleState() {
        this.waitingForNextTask = true;
        this._log(`Agent ${this.agentId} entering idle state, waiting for next task`, 'INFO');

        // Set up handler for next task
        if (this.stateManager?.bot) {
            this.stateManager.bot.once('chat', (username, message) => {
                if (this.waitingForNextTask && message.toString().includes('[BaselineTask]')) {
                    this.waitingForNextTask = false;
                    this._log(`Agent ${this.agentId} received next task signal, exiting idle`, 'INFO');
                }
            });
        }
    }

    async markTaskCompleted(taskId, result = 'cancelled') {
        await this._finalizeBaselineTask(taskId, {
            success: false,
            reason: String(result || 'cancelled')
        }, { broadcast: false });
    }

    _setupFreeChatLogging() {
        const bot = this.stateManager.bot;
        if (!bot || bot.__collaborationBaselineChatHooked) {
            return;
        }

        const originalChat = bot.chat.bind(bot);
        bot.chat = (message, ...args) => {
            const messageText = typeof message === 'string' ? message : String(message);
            if (this._shouldLogFreeChat(messageText)) {
                this.dataLogger?.logMessageSend({
                    category: 'baseline_free_chat',
                    type: 'chat',
                    from: this.agentId,
                    to: null,
                    size: messageText.length,
                    fragmented: false
                });
            }
            return originalChat(message, ...args);
        };

        bot.on('chat', (username, message) => {
            if (username === bot.username) return;
            const messageText = typeof message === 'string' ? message : String(message);
            if (this._shouldLogFreeChat(messageText)) {
                this.dataLogger?.logMessageReceive({
                    category: 'baseline_free_chat',
                    type: 'chat',
                    from: username,
                    to: this.agentId,
                    size: messageText.length,
                    parseSuccess: true,
                    isNoise: false
                });
            }
        });

        bot.__collaborationBaselineChatHooked = true;
    }

    _setupIdleCompletionChecks() {
        const bot = this.stateManager.bot;
        if (!bot || bot.__collaborationBaselineIdleHooked) {
            return;
        }

        bot.on('idle', () => {
            for (const taskId of this.activeBaselineTasks.keys()) {
                this._scheduleCompletionCheck(taskId, 'bot_idle');
            }
        });

        bot.__collaborationBaselineIdleHooked = true;
    }

    _shouldLogFreeChat(message) {
        return this.dataLogger?.isActive
            && this.currentGlobalTask?.baseline
            && typeof message === 'string'
            && !this.protocolPrefixes.some(prefix => message.startsWith(prefix));
    }

    _normalizeItem(name) {
        const aliases = {
            oak_log: 'wood',
            birch_log: 'wood',
            spruce_log: 'wood',
            jungle_log: 'wood',
            acacia_log: 'wood',
            dark_oak_log: 'wood',
            log: 'wood',
            logs: 'wood',
            oak_leaves: 'leaves',
            cobblestone: 'stone',
            stone: 'stone',
            planks: 'planks',
            plank: 'planks',
            sticks: 'stick'
        };
        const lower = String(name || '').toLowerCase();
        return aliases[lower] || lower;
    }

    _getNormalizedInventory() {
        const inventory = new Map();
        const items = this.stateManager?.bot?.inventory?.items?.() || [];
        for (const item of items) {
            const name = this._normalizeItem(item?.name);
            if (name) {
                inventory.set(name, (inventory.get(name) || 0) + Number(item?.count || 1));
            }
        }
        return inventory;
    }

    async _checkCompletionWithLlm(task, taskState = null) {
        if (!this.prompter?.chat_model?.sendRequest) {
            return { completed: false, method: 'llm_unavailable', reason: 'No LLM completion checker available' };
        }

        const historyText = this._getTaskHistoryText(taskState);
        const inventoryText = this._getInventoryDeltaText(taskState);
        const prompt = `You are judging whether a Minecraft multi-agent baseline task is complete.

Be strict. Judge based on EVIDENCE of task completion, not just inventory changes.

Global task:
${JSON.stringify({
    id: task.id,
    name: task.name,
    requirement: task.requirement || task.description || ''
})}

Evidence to analyze:

1. Command execution results in history (scan for these success patterns):
   - "Collected X [item]" or "Collected Xx [item]" - item collection succeeded
   - "Crafted X [item]" - crafting succeeded
   - "Smelted X [item]" - smelting succeeded
   - "Action output: Collected X [item]" - command was executed
   - "Built X" or "Placed X at" - build succeeded

2. Current inventory changes:
${inventoryText}

3. Relevant history:
${historyText}

Rules:
- Look for actual command execution SUCCESS messages in history, not just inventory
- "Collected 6 oak_log" in history = task completed for that target
- Command output "Action output: ..." means the command executed
- If history shows successful command execution, task is complete
- For "collect" tasks: look for "Collected X [item]" pattern in history

Return ONLY JSON:
{"completed":false,"reason":"short reason","method":"llm"}`;

        try {
            const response = await this.prompter.chat_model.sendRequest([], prompt);
            const match = String(response || '').match(/\{[\s\S]*\}/);
            if (!match) {
                return { completed: false, method: 'llm_parse_error', reason: 'Completion checker returned no JSON' };
            }

            const parsedResponse = JSON.parse(match[0]);
            return {
                completed: !!parsedResponse.completed,
                method: 'llm',
                reason: typeof parsedResponse.reason === 'string' ? parsedResponse.reason.slice(0, 120) : ''
            };
        } catch (error) {
            this._log(`Baseline LLM completion check failed: ${error.message}`, 'WARN');
            return { completed: false, method: 'llm_error', reason: error.message };
        }
    }

    _scheduleCompletionCheck(taskId, trigger = 'unknown', options = {}) {
        const taskState = this.activeBaselineTasks.get(taskId);
        if (!taskState || taskState.done || taskState.checkInFlight) {
            return;
        }

        const signature = this._getCompletionEvidenceSignature(taskState);
        if (!options.immediate && signature === taskState.lastCheckSignature) {
            return;
        }

        const elapsed = Date.now() - (taskState.lastCheckAt || 0);
        const delay = options.immediate
            ? 0
            : Math.max(0, this.completionCheckMinIntervalMs - elapsed);

        if (taskState.checkTimer) {
            clearTimeout(taskState.checkTimer);
        }

        taskState.checkTimer = setTimeout(() => {
            taskState.checkTimer = null;
            this._runCompletionCheck(taskId, trigger).catch(error => {
                this._log(`Baseline completion check failed for ${taskId}: ${error.message}`, 'WARN');
            });
        }, delay);
    }

    async _runCompletionCheck(taskId, trigger = 'unknown') {
        const taskState = this.activeBaselineTasks.get(taskId);
        if (!taskState || taskState.done || taskState.checkInFlight) {
            return;
        }

        const signature = this._getCompletionEvidenceSignature(taskState);
        if (signature === taskState.lastCheckSignature) {
            return;
        }

        taskState.checkInFlight = true;
        taskState.lastCheckAt = Date.now();
        taskState.lastCheckSignature = signature;

        try {
            this._log(`Running baseline completion check for ${taskId} (${trigger})`, 'DEBUG');

            // First try synchronous action-based check (fast, no LLM needed)
            const actionResult = this._checkActionBasedCompletion(taskState);
            if (actionResult?.completed) {
                this._log(`Action-based completion detected: ${actionResult.reason}`, 'INFO');
                await this._finalizeBaselineTask(taskId, {
                    success: true,
                    completedBy: this.agentId,
                    method: actionResult.method,
                    reason: actionResult.reason || ''
                }, { broadcast: true });
                return;
            }

            // Second: inventory-based check (also synchronous)
            const inventoryResult = this._checkInventoryBasedCompletion(taskState);
            if (inventoryResult?.completed) {
                this._log(`Inventory-based completion detected: ${inventoryResult.reason}`, 'INFO');
                await this._finalizeBaselineTask(taskId, {
                    success: true,
                    completedBy: this.agentId,
                    method: inventoryResult.method,
                    reason: inventoryResult.reason || ''
                }, { broadcast: true });
                return;
            }

            // LLM check is diagnostic only - log result but do NOT finalize task
            const completion = await this._checkCompletionWithLlm(taskState.task, taskState);
            this._log(`[LLM Diagnostic] completed=${completion.completed}, reason=${completion.reason || 'none'}`, 'DEBUG');
        } finally {
            taskState.checkInFlight = false;
        }
    }

    _getCompletionEvidenceSignature(taskState = null) {
        const history = this.agent?.history?.getHistory?.() || [];
        const inventory = this._getNormalizedInventory();
        const inventorySignature = Array.from(inventory.entries())
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([name, count]) => `${name}:${count}`)
            .join('|');
        const lastHistory = history.slice(-3).map(turn => `${turn.role}:${turn.content}`).join('|');
        return [
            history.length,
            inventorySignature,
            lastHistory,
            taskState?.done ? 'done' : 'active'
        ].join('::');
    }

    _getTaskHistoryText(taskState = null) {
        const history = this.agent?.history?.getHistory?.() || [];
        const startIndex = Number.isFinite(taskState?.historyStartIndex)
            ? taskState.historyStartIndex
            : Math.max(0, history.length - 40);
        const relevant = history.slice(startIndex).slice(-40);
        if (relevant.length === 0) {
            return 'No task-time history recorded.';
        }
        return relevant.map(turn => `${turn.role}: ${String(turn.content || '').slice(0, 500)}`).join('\n');
    }

    _getInventoryDeltaText(taskState = null) {
        const current = this._getNormalizedInventory();
        const start = taskState?.startInventory || new Map();
        const names = new Set([...current.keys(), ...start.keys()]);
        const changes = [];
        for (const name of names) {
            const delta = (current.get(name) || 0) - (start.get(name) || 0);
            if (delta !== 0) {
                changes.push(`${name}: ${delta > 0 ? '+' : ''}${delta}`);
            }
        }
        return changes.length > 0 ? changes.join(', ') : 'No inventory changes.';
    }

    _checkInventoryBasedCompletion(taskState = null) {
        const task = taskState?.task;
        if (!task) return null;

        const requirement = task.requirement || task.description || '';
        if (!requirement) return null;

        const targets = this._parseTargets(requirement);
        if (targets.length === 0) return null;

        const current = this._getNormalizedInventory();
        const start = taskState?.startInventory || new Map();

        const results = [];
        for (const target of targets) {
            const delta = (current.get(target.name) || 0) - (start.get(target.name) || 0);
            const met = delta >= target.quantity;
            results.push({ target, delta, met });
            this._log(`[InventoryCheck] ${target.name}: delta=${delta}, required=${target.quantity}, met=${met}`, 'INFO');
        }

        const allMet = results.every(r => r.met);
        if (allMet) {
            return {
                completed: true,
                method: 'inventory',
                reason: `Inventory-based: All ${targets.length} targets met`
            };
        }

        return null;
    }

    /**
     * Layer 1: Action-based synchronous completion check
     * Scans agent history for evidence of completed actions without LLM
     * Returns completion info if task is done, null otherwise
     */
    _checkActionBasedCompletion(taskState = null) {
        const task = taskState?.task;
        if (!task) return null;

        const history = this.agent?.history?.getHistory?.() || [];
        if (history.length === 0) return null;

        const historyText = history.map(h => h.content || '').join('\n');
        const requirement = task.requirement || task.description || '';

        // Parse targets from requirement
        const targets = this._parseTargets(requirement);
        if (targets.length === 0) return null;

        // Determine action type from requirement
        const action = this._detectActionType(requirement);

        this._log(`[ActionCheck] Scanning for action=${action}, targets=${JSON.stringify(targets)}`, 'DEBUG');

        const results = [];
        for (const target of targets) {
            const targetName = target.originalName || target.name;
            const requiredQty = target.quantity;

            const pattern = this._buildActionPattern(action, targetName);
            if (!pattern) {
                results.push({ target, met: false, reason: 'no pattern' });
                continue;
            }

            const match = historyText.match(pattern);
            if (match) {
                const collectedQty = match[1] ? parseInt(match[1]) : requiredQty;
                const met = collectedQty >= requiredQty;
                results.push({ target, met, reason: `Found: "${match[0]}" (qty ${collectedQty} >= ${requiredQty})` });
                this._log(`[ActionCheck] ${targetName}: ${met ? 'MET' : 'NOT MET'} (${collectedQty} >= ${requiredQty})`, 'INFO');
            } else {
                results.push({ target, met: false, reason: 'not found in history' });
            }
        }

        const allMet = results.every(r => r.met);
        if (allMet) {
            return {
                completed: true,
                method: 'action',
                reason: `Action-based: All ${targets.length} targets met`
            };
        }

        return null;
    }

    _parseTargets(requirement) {
        const lower = requirement.toLowerCase();
        const targets = [];

        // Patterns to extract quantity and item name
        const patterns = [
            /(\d+)\s*x?\s*([a-z_]+)/gi,
            /([a-z_]+)\s*x\s*(\d+)/gi
        ];

        const foundItems = new Set();
        const itemAliases = {
            'oak_log': 'wood', 'birch_log': 'wood', 'spruce_log': 'wood',
            'jungle_log': 'wood', 'acacia_log': 'wood', 'dark_oak_log': 'wood',
            'log': 'wood', 'logs': 'wood',
            'oak_leaves': 'leaves',
            'cobblestone': 'stone', 'stone': 'stone',
            'plank': 'planks', 'planks': 'planks',
            'sticks': 'stick', 'stick': 'stick',
            'coal': 'coal', 'iron_ore': 'iron', 'iron_ingot': 'iron',
            'diamond': 'diamond', 'raw_diamond': 'diamond'
        };

        for (const pattern of patterns) {
            let match;
            while ((match = pattern.exec(lower)) !== null) {
                let qty, item;
                if (/\d+/.test(match[1])) {
                    qty = parseInt(match[1]);
                    item = match[2];
                } else {
                    item = match[1];
                    qty = parseInt(match[2]);
                }

                const normalized = itemAliases[item] || item;
                if (normalized && !foundItems.has(normalized)) {
                    targets.push({ name: normalized, quantity: qty || 1, originalName: item });
                    foundItems.add(normalized);
                }
            }
        }

        return targets;
    }

    _detectActionType(requirement) {
        const lower = requirement.toLowerCase();
        if (lower.includes('craft')) return 'craft';
        if (lower.includes('smelt')) return 'smelt';
        if (lower.includes('build')) return 'build';
        return 'collect';
    }

    _buildActionPattern(action, targetName) {
        // Escape special regex characters in targetName
        const escapedTarget = targetName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

        switch (action) {
            case 'collect':
                // Match: "Collected 10 oak_log", "Collected 10x oak_log", "Action output: Collected 10 oak_log"
                return new RegExp(`(?:Action\\s*output:\\s*)?Collected\\s+(\\d+)\\s*(?:x\\s*)?${escapedTarget}`, 'i');
            case 'craft':
                // Match: "Crafted 1 stone_pickaxe"
                return new RegExp(`(?:Action\\s*output:\\s*)?Crafted\\s+(\\d+)\\s*(?:x\\s*)?${escapedTarget}`, 'i');
            case 'smelt':
                // Match: "Smelted 5 iron_ore"
                return new RegExp(`(?:Action\\s*output:\\s*)?Smelted\\s+(\\d+)\\s*(?:x\\s*)?${escapedTarget}`, 'i');
            case 'build':
                // Match: "Built X" or "Placed X at"
                return new RegExp(`(?:Action\\s*output:\\s*)?(?:Built|Placed)\\s+`, 'i');
            default:
                return null;
        }
    }

    _logBaselineActions(taskId, taskState = null) {
        if (!this.dataLogger?.isActive) {
            return;
        }

        const history = this.agent?.history?.getHistory?.() || [];
        const startIndex = Number.isFinite(taskState?.historyStartIndex)
            ? taskState.historyStartIndex
            : Math.max(0, history.length - 20);
        const commandEvents = [];

        for (const turn of history.slice(startIndex)) {
            if (turn.role !== 'assistant' || !turn.content) {
                continue;
            }

            const matches = [...turn.content.matchAll(/!(\w+)(\([^)]*\))?/g)];
            for (const match of matches) {
                commandEvents.push({
                    action: match[0],
                    commandExecuted: match[1] || null
                });
            }
        }

        if (commandEvents.length === 0) {
            this.dataLogger.logAgentAction({
                taskId,
                subtaskId: null,
                agentId: this.agentId,
                action: 'No command recorded',
                commandExecuted: null,
                trigger: 'baseline_global_task'
            });
            return;
        }

        for (const event of commandEvents) {
            this.dataLogger.logAgentAction({
                taskId,
                subtaskId: null,
                agentId: this.agentId,
                action: event.action,
                commandExecuted: event.commandExecuted,
                trigger: 'baseline_global_task'
            });
        }
    }

    _getHistoryLength() {
        return this.agent?.history?.getHistory?.()?.length || 0;
    }

    async _waitForAgentIdle(timeoutMs = 30000) {
        const startedAt = Date.now();
        while (Date.now() - startedAt < timeoutMs) {
            if (this.agent?.isIdle && this.agent.isIdle()) {
                return;
            }
            await new Promise(resolve => setTimeout(resolve, 500));
        }
    }

    cleanup() {
        for (const taskState of this.activeBaselineTasks.values()) {
            if (taskState.timeoutId) clearTimeout(taskState.timeoutId);
            if (taskState.pollId) clearInterval(taskState.pollId);
            if (taskState.checkTimer) clearTimeout(taskState.checkTimer);
        }
        this.activeBaselineTasks.clear();
        super.cleanup();
    }
}

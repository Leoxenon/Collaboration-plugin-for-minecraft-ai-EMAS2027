import { log } from '../utils.js';
import { MessageProtocol } from '../message_protocol.js';
import { TaskDecomposer } from '../task_decomposer.js';

export class AgentCoordinator {
    constructor(stateManager, agentId, prompter, agent, config = {}, options = {}) {
        this.logPrefix = options.logPrefix || 'AgentCoordinator';
        this.taskCompletionCallback = null;
        this.stateManager = stateManager;
        this.prompter = prompter;

        this._log(`Initializing agentId - agent object exists: ${agent !== undefined}, agentId=${agentId}, agent.agentId=${agent?.agentId}, agent.id=${agent?.id}, agent.uuid=${agent?.uuid}, agent.agent_id=${agent?.agent_id}, agent.identifier=${agent?.identifier}, agent.agentID=${agent?.agentID}, agent.instanceId=${agent?.instanceId}`, 'DEBUG');
        this.agentId = agentId ?? agent?.agentId ?? agent?.id ?? agent?.uuid ?? agent?.agent_id ?? null;
        if (this.agentId === null) {
            this._log('Critical error: agentId could not be determined from parameters or agent object', 'ERROR');
            throw new Error('agentId initialization failed - no valid ID found');
        }

        this.agent = agent;
        this.agentId = String(this.agentId);
        this._log(`Coordinator initialized with agentId: ${this.agentId} (type: ${typeof this.agentId})`, 'INFO');

        this.baseAgents = new Map();
        this.processedMessageIds = new Set();
        this.taskAssignments = new Map();
        this.activeTaskMetadata = new Map();
        this.completedTasks = new Set();
        this.uncompletedTasks = new Set();
        this.activeTaskIds = new Set();
        this.receivedTasks = new Map();
        this.taskResults = new Map();
        this.taskIdMap = new Map();

        this.taskDecomposer = null;
        this.electionManager = null;
        this.isLeader = false;
        this.electionState = 'idle';
        this.currentLeaderId = null;
        this.currentLeaderName = null;
        this.currentGlobalTask = null;
        this.currentElectionTaskId = null;
        this.currentSubtasks = [];
        this.currentTaskResolved = false;
        this.lastElectionResultKey = null;
        this.taskAssignmentCycleId = null;
        this.isAssigningTasks = false;
        this.pendingHandoffState = null;
        this.taskStartTime = null;
        this.dagVersion = 0;
        this.dataLogger = null;
        this.consecutiveRecoveriesWithoutProgress = 0;
        this.lastMeaningfulProgressAt = Date.now();

        this.config = {
            taskAssignmentStrategy: 'probabilistic',
            maxConcurrentAssignments: 3,
            maxTaskRetries: 1000,
            maxFullTaskReplans: 1000,
            maxTaskReplans: 1000,
            maxTaskDescriptionRewrites: 1000,
            useLLMRecoveryPolicy: true,
            enableAdvancementDecomposition: false,
            ...config
        };
        this.config.maxConcurrentAssignments = Number.isFinite(this.config.maxConcurrentAssignments)
            ? this.config.maxConcurrentAssignments
            : (Number.isFinite(config.max_concurrent_tasks) ? config.max_concurrent_tasks : 3);
        this.config.baseAgentMaxResponses = Number.isFinite(this.config.baseAgentMaxResponses)
            ? this.config.baseAgentMaxResponses
            : (Number.isFinite(config.base_agent_max_responses) ? config.base_agent_max_responses : 6);
        this.config.maxTaskRetries = Number.isFinite(this.config.maxTaskRetries)
            ? this.config.maxTaskRetries
            : (Number.isFinite(config.max_task_retries) ? config.max_task_retries : 2);
        this.config.maxFullTaskReplans = Number.isFinite(this.config.maxFullTaskReplans)
            ? this.config.maxFullTaskReplans
            : (Number.isFinite(config.max_full_task_replans) ? config.max_full_task_replans : 1);
        this.config.maxTaskReplans = Number.isFinite(this.config.maxTaskReplans)
            ? this.config.maxTaskReplans
            : (Number.isFinite(config.max_task_replans) ? config.max_task_replans : 1);
        this.config.maxTaskDescriptionRewrites = Number.isFinite(this.config.maxTaskDescriptionRewrites)
            ? this.config.maxTaskDescriptionRewrites
            : (Number.isFinite(config.max_task_description_rewrites) ? config.max_task_description_rewrites : 1);
        this.config.activeTaskTimeoutMs = Number.isFinite(this.config.activeTaskTimeoutMs)
            ? this.config.activeTaskTimeoutMs
            : (Number.isFinite(config.active_task_timeout_ms) ? config.active_task_timeout_ms : 180000);

        if (config && typeof config === 'object') {
            const advEnabled = config?.advancement_decomposition?.enabled;
            if (typeof advEnabled === 'boolean') {
                this.config.enableAdvancementDecomposition = advEnabled;
            }
        }

        this.messageProtocol = new MessageProtocol(this.stateManager);
        this.messageProtocol.setAgentInfo(this.agentId, this.stateManager.agent.name);

        this._setupMessageListener();
    }

    _log(message, level = 'INFO') {
        log(message, this.logPrefix, level);
    }

    _setCurrentGlobalTask(task) {
        this.currentGlobalTask = task || null;
        this.currentElectionTaskId = task?.id || null;
    }

    _setupMessageListener() {
        const bot = this.stateManager.bot;
        if (!bot) {
            this._log('No bot available for message handling', 'ERROR');
            return;
        }

        bot.on('chat', async (username, message) => {
            try {
                if (username === this.stateManager.bot.username) return;

                this._log(`Processing message from ${username}: ${message.substring(0, 100)}`, 'DEBUG');

                const messageId = `${username}_${message}`;
                if (this.processedMessageIds.has(messageId)) {
                    this._log(`Duplicate message detected, skipping: ${messageId.substring(0, 80)}`, 'DEBUG');
                    return;
                }
                this.processedMessageIds.add(messageId);

                if (this.processedMessageIds.size > 200) {
                    const firstId = this.processedMessageIds.values().next().value;
                    this.processedMessageIds.delete(firstId);
                }

                const processed = await this.messageProtocol.receiveMessage(message, username);
                if (!processed) return;

                const { category, type, data, from } = processed;
                this._log(`Processed message - category: ${category}, type: ${type}, from: ${from}, data: ${JSON.stringify(data)}`, 'DEBUG');

                if (category === 'election') {
                    await this._handleElectionMessage(type, data, from);
                } else if (category === 'task') {
                    await this._handleTaskMessage(type, data, from);
                }
            } catch (error) {
                this._log(`Error processing message from ${username}: ${error.message}`, 'ERROR');
            }
        });

        this._log('Message listener setup complete', 'INFO');
    }

    async _handleElectionMessage() {}

    async _handleTaskMessage(type, data, from) {
        switch (type) {
            case 'ta':
            case 'task':
                this._handleTaskAssignment(data, from);
                break;
            case 'tc':
                this._handleTaskCompleted(data, from);
                break;
            case 'tf':
                await this._handleTaskFailed(data, from);
                break;
            case 'tp':
                this._handleTaskProgress(data, from);
                break;
            case 'tsh':
                this._handleTaskStateHandoff(data, from);
                break;
            case 'td':
                await this._handleTaskDone(data, from);
                break;
            case 'pp':
                this._handlePhaseProgress(data, from);
                break;
        }
    }

    _handlePhaseProgress() {}

    _syncElectionState() {}

    getElectionState() {
        return this.electionManager ? this.electionManager.getState() : {
            electionState: this.electionState || 'idle',
            currentLeaderId: this.currentLeaderId,
            currentLeaderName: this.currentLeaderName,
            currentTask: this.currentGlobalTask,
            candidates: []
        };
    }

    _canRunLeaderLoop() {
        return this.isLeader;
    }

    _getTaskDoneBroadcastTerm() {
        return this.electionManager?.electionTerm ?? 0;
    }

    _afterTaskFinalize() {}

    _resetLeadershipState() {
        this.isLeader = false;
        this.electionState = 'idle';
        this.currentLeaderId = null;
        this.currentLeaderName = null;
    }

    _startTaskAssignmentCycle() {
        if (this.taskAssignmentCycleId) {
            clearInterval(this.taskAssignmentCycleId);
        }

        this.taskAssignmentCycleId = setInterval(async () => {
            if (!this._canRunLeaderLoop()) {
                return;
            }
            try {
                await this._handleTaskAssignmentCycle();
            } catch (error) {
                this._log(`Error in task assignment cycle: ${error.message}`, 'ERROR');
            }
        }, 1000);

        this._log('Task assignment cycle started', 'INFO');
    }

    _stopTaskAssignmentCycle() {
        if (this.taskAssignmentCycleId) {
            clearInterval(this.taskAssignmentCycleId);
            this.taskAssignmentCycleId = null;
            this._log('Task assignment cycle stopped', 'INFO');
        }
    }

    async _prepareTaskExecution(task, options = {}) {
        if (!task?.id) {
            return;
        }

        if (this.currentSubtasks.length > 0 && this.currentSubtasks.some(subtask => subtask.parentId === task.id)) {
            return;
        }

        const environmentState = await this._getTaskEnvironmentState(task);
        const agentStates = await this._getAgentStatesSnapshot(task);
        const phaseContext = options.phaseContext || task.currentPhaseContext || task.phaseContext || null;
        const phaseProgress = options.phaseProgress || task.phaseProgress || null;
        const decompositionOptions = {
            ...options,
            phaseContext,
            phaseProgress
        };

        const taskDecomposer = this.getTaskDecomposer();
        taskDecomposer.taskIdMap.clear();
        taskDecomposer.dependencyGraph.clear();
        taskDecomposer.completedTasks.clear();

        let tasks;
        if (this.config.enableAdvancementDecomposition) {
            const advancements = await taskDecomposer.getAdvancementCandidatesForTask(task);
            if (advancements.length > 0) {
                this._log(`Using advancement-guided decomposition for task ${task.id} with ${advancements.length} advancement candidates`, 'INFO');
                tasks = await taskDecomposer.decomposeTaskWithAdvancements(task, environmentState, agentStates, advancements, decompositionOptions);
            } else {
                tasks = await taskDecomposer.decomposeTask(task, environmentState, agentStates, decompositionOptions);
            }
        } else {
            this._log(`Advancement-guided decomposition disabled by config; using normal decomposition for task ${task.id}`, 'INFO');
            tasks = await taskDecomposer.decomposeTask(task, environmentState, agentStates, decompositionOptions);
        }

        if (phaseContext) {
            tasks = tasks.map(subtask => ({
                ...subtask,
                phaseId: phaseContext.phaseId || subtask.phaseId || null,
                phaseName: phaseContext.name || subtask.phaseName || null,
                phaseIndex: phaseContext.phaseIndex ?? subtask.phaseIndex ?? null
            }));
        }

        this.currentSubtasks = tasks;
        this.currentTaskResolved = false;
        this.completedTasks.clear();
        this.uncompletedTasks = new Set(tasks.map(subtask => subtask.id));
        this.activeTaskIds.clear();
        this.taskAssignments.clear();
        this.activeTaskMetadata.clear();
        this.receivedTasks.clear();
        this.taskResults.clear();

        tasks.forEach(subtask => {
            this.taskIdMap.set(subtask.id, subtask);
            this.receivedTasks.set(subtask.id, subtask);
            taskDecomposer.taskIdMap.set(subtask.id, subtask);
        });
        await taskDecomposer.buildDAG(tasks);

        this._recordMeaningfulProgress();
        this._log(`Prepared ${tasks.length} subtasks for global task ${task.id}`, 'INFO');
        tasks.forEach((subtask, index) => {
            this._log(
                `[SUBTASK ${index + 1}/${tasks.length}] ${JSON.stringify({
                    id: subtask.id,
                    parentId: subtask.parentId || null,
                    name: subtask.name,
                    description: subtask.description,
                    dependencies: subtask.dependencies || [],
                    status: subtask.status || null,
                    priority: subtask.priority ?? null,
                    estimatedDuration: subtask.estimatedDuration ?? null,
                    preferredAgentId: subtask.preferredAgentId || null,
                    assignmentHint: subtask.assignmentHint || '',
                    retryCount: subtask.retryCount ?? 0,
                    rewriteCount: subtask.rewriteCount ?? 0,
                    replanCount: subtask.replanCount ?? 0,
                    failedAgents: subtask.failedAgents || [],
                    advancement: subtask.advancement || null,
                    difficultyLevel: subtask.difficultyLevel || null,
                    created: subtask.created ?? null
                })}`,
                'INFO'
            );
        });
    }

    async _handleTaskAssignmentCycle() {
        if (!this._canRunLeaderLoop() || this.isAssigningTasks || !this.currentGlobalTask?.id) {
            return;
        }

        const unassignedCount = this.uncompletedTasks.size;
        const activeCount = this.activeTaskIds.size;

        if (unassignedCount > 0 && activeCount < this.config.maxConcurrentAssignments) {
            await this._assignAvailableTasks();
        }

        await this._checkStuckTasks();
        this._finalizeTaskIfDone();
    }

    registerAgent(agentId, baseAgent) {
        this.baseAgents.set(String(agentId), baseAgent);
        this._log(`Registered agent: ${agentId}`, 'INFO');
    }

    setTaskCompletionCallback(callback) {
        this.taskCompletionCallback = callback;
    }

    getTaskDecomposer() {
        if (!this.taskDecomposer) {
            this.taskDecomposer = new TaskDecomposer(this.prompter);
        }
        return this.taskDecomposer;
    }

    getTaskAssignments() {
        return Array.from(this.taskAssignments.entries());
    }

    _createTaskAttemptId(taskId) {
        return `${taskId}_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    }

    _updateTrackedTask(taskId, updatedTask) {
        this.receivedTasks.set(taskId, updatedTask);
        this.taskIdMap.set(taskId, updatedTask);
        this.currentSubtasks = this.currentSubtasks.map(existingTask =>
            existingTask.id === taskId ? updatedTask : existingTask
        );
        this.getTaskDecomposer().taskIdMap.set(taskId, updatedTask);
    }

    _recordMeaningfulProgress() {
        this.consecutiveRecoveriesWithoutProgress = 0;
        this.lastMeaningfulProgressAt = Date.now();
    }

    _recordRecoveredFailure() {
        this.consecutiveRecoveriesWithoutProgress += 1;
    }

    _trackActiveTask(taskId, agentId = null, attemptId = null) {
        if (!taskId) {
            return;
        }

        const now = Date.now();
        const existing = this.activeTaskMetadata.get(taskId) || {};
        this.activeTaskMetadata.set(taskId, {
            agentId: agentId != null ? String(agentId) : existing.agentId || null,
            attemptId: attemptId != null ? String(attemptId) : existing.attemptId || null,
            assignedAt: existing.assignedAt || now,
            lastProgressAt: now
        });
    }

    _touchActiveTask(taskId, agentId = null) {
        if (!taskId || !this.activeTaskIds.has(taskId)) {
            return;
        }

        const task = this._getTrackedTask(taskId);
        const assignedAgentId = agentId ?? this.taskAssignments.get(taskId) ?? task?.lastAssignedAgent ?? null;
        this._trackActiveTask(taskId, assignedAgentId, task?.attemptId ?? null);
    }

    _clearActiveTask(taskId) {
        this.activeTaskIds.delete(taskId);
        this.taskAssignments.delete(taskId);
        this.activeTaskMetadata.delete(taskId);
    }

    async _recoverTimedOutActiveTasks() {
        const timeoutMs = Number(this.config.activeTaskTimeoutMs || 0);
        if (!Number.isFinite(timeoutMs) || timeoutMs <= 0 || this.activeTaskIds.size === 0) {
            return false;
        }

        const now = Date.now();
        let recoveredAny = false;
        for (const taskId of Array.from(this.activeTaskIds)) {
            const task = this._getTrackedTask(taskId);
            let metadata = this.activeTaskMetadata.get(taskId);
            if (!metadata) {
                this._trackActiveTask(taskId, this.taskAssignments.get(taskId) ?? task?.lastAssignedAgent ?? null, task?.attemptId ?? null);
                metadata = this.activeTaskMetadata.get(taskId);
            }

            const lastActivityAt = Number(metadata?.lastProgressAt || metadata?.assignedAt || now);
            const idleMs = now - lastActivityAt;
            if (idleMs < timeoutMs) {
                continue;
            }

            const agentId = String(metadata?.agentId ?? this.taskAssignments.get(taskId) ?? task?.lastAssignedAgent ?? 'unknown');
            const failure = {
                completed: false,
                status: 'timeout',
                message: `No completion or failure received for ${Math.round(idleMs / 1000)}s`,
                blocker: 'active_task_timeout',
                suggestedFix: 'Reassign or retry the timed-out subtask.',
                timestamp: now
            };

            this._log(`Active task ${taskId} assigned to ${agentId} timed out after ${idleMs}ms; recovering`, 'WARN');
            this._clearActiveTask(taskId);
            this.taskResults.set(taskId, failure);

            const recovered = await this._recoverFailedTask(taskId, task, agentId, failure);
            if (recovered) {
                this._recordRecoveredFailure();
                await this._afterTaskRecovered(taskId, this._getTrackedTask(taskId) || task, agentId, failure);
            } else {
                this._markTaskFailed(taskId, agentId, failure);
            }
            recoveredAny = true;
        }

        return recoveredAny;
    }

    async _afterTaskRecovered() {}

    async markTaskCompleted(taskId, result = 'success') {
        this.completedTasks.add(taskId);
        this._clearActiveTask(taskId);
        this.uncompletedTasks.delete(taskId);
        this.taskResults.set(taskId, result);

        const decomposer = this.getTaskDecomposer();
        decomposer.markTaskCompleted(taskId);
        await this._finalizeTaskIfDone();
    }

    async _assignAvailableTasks() {
        this.isAssigningTasks = true;
        try {
            const decomposer = this.getTaskDecomposer();
            const executableTasks = decomposer.getExecutableTasks(this.currentSubtasks)
                .filter(task => !this.activeTaskIds.has(task.id) && !this.completedTasks.has(task.id));

            if (executableTasks.length === 0) {
                return;
            }

            const availableAgents = this._getKnownAgentIds();
            if (availableAgents.length === 0) {
                this._log('No available agents for task assignment', 'WARN');
                return;
            }

            const remainingCapacity = Math.max(0, this.config.maxConcurrentAssignments - this.activeTaskIds.size);
            for (const task of executableTasks.slice(0, remainingCapacity)) {
                const agentId = await this._selectAgentForTask(task, availableAgents);
                await this._assignTaskToAgent(task, agentId);
            }
        } finally {
            this.isAssigningTasks = false;
        }
    }

    async _assignTaskToAgent(task, agentId) {
        const normalizedAgentId = String(agentId);
        const attemptId = this._createTaskAttemptId(task.id);
        const assignedTask = {
            ...task,
            status: 'in_progress',
            attemptId,
            preferredAgentId: task?.preferredAgentId != null ? String(task.preferredAgentId) : null,
            lastAssignedAgent: normalizedAgentId
        };
        this._log(`Assigning task ${task.id} to agent ${normalizedAgentId}`, 'INFO');

        this.taskAssignments.set(task.id, normalizedAgentId);
        this.activeTaskIds.add(task.id);
        this._trackActiveTask(task.id, normalizedAgentId, attemptId);
        this._updateTrackedTask(task.id, assignedTask);
        this.getTaskDecomposer().updateTaskStatus(task.id, 'in_progress');
        if (this.dataLogger?.isActive) {
            this.dataLogger.logTaskAssignment(
                this.currentGlobalTask?.id || assignedTask.parentId || assignedTask.id,
                assignedTask.id,
                normalizedAgentId,
                assignedTask,
                {
                    dagVersion: this.dagVersion,
                    agentInventory: await this._getAgentInventorySnapshot(normalizedAgentId)
                }
            );
            this.dataLogger.logSubtaskStart(
                this.currentGlobalTask?.id || assignedTask.parentId || assignedTask.id,
                assignedTask.id,
                normalizedAgentId,
                {
                    dagVersion: this.dagVersion,
                    estimatedDuration: assignedTask.estimatedDuration ?? null
                }
            );
        }

        if (normalizedAgentId === this.agentId) {
            const localAgent = this.baseAgents.get(this.agentId);
            if (!localAgent) {
                throw new Error(`Local base agent ${this.agentId} is not registered`);
            }
            localAgent.executeAssignedTask(assignedTask.id, assignedTask, this).catch(error => {
                this._log(`Local task execution failed for ${assignedTask.id}: ${error.message}`, 'ERROR');
                this._handleTaskFailed({
                    taskId: assignedTask.id,
                    attemptId,
                    agentId: this.agentId,
                    status: 'error',
                    message: error.message,
                    timestamp: Date.now()
                }, this.agentId);
            });
            return;
        }

        await this.messageProtocol.sendMessage('ta', 'task', {
            taskId: assignedTask.id,
            attemptId,
            task: assignedTask,
            to: normalizedAgentId,
            from: this.agentId,
            leaderName: this.stateManager.agent.name,
            experiment: this.currentGlobalTask?.logging || null,
            timestamp: Date.now()
        });
    }

    async _checkStuckTasks() {
        if (!this.currentSubtasks.length) {
            return;
        }

        const recoveredTimedOutActiveTask = await this._recoverTimedOutActiveTasks();
        if (recoveredTimedOutActiveTask || this.activeTaskIds.size > 0) {
            return;
        }

        const decomposer = this.getTaskDecomposer();
        const currentTasks = this.currentSubtasks
            .map(task => decomposer.taskIdMap.get(task.id) || task);
        const executableTasks = decomposer.getExecutableTasks(currentTasks)
            .filter(task => !this.completedTasks.has(task.id));

        if (executableTasks.length === 0 && this.uncompletedTasks.size > 0) {
            const blockedTasks = currentTasks.filter(task => {
                if (!task || this.completedTasks.has(task.id) || task.status === 'failed') {
                    return false;
                }

                return (task.dependencies || []).some(depId => {
                    const dependency = decomposer.taskIdMap.get(depId) || this._getTrackedTask(depId);
                    return dependency?.status === 'failed';
                });
            });

            if (blockedTasks.length > 0) {
                await this._failBlockedTasks(blockedTasks);
                return;
            }

            this._log(`No executable subtasks remain for global task ${this.currentGlobalTask?.id || 'unknown'}`, 'WARN');
            this._finalizeTaskIfDone();
        }
    }

    async _failBlockedTasks(blockedTasks) {
        if (!Array.isArray(blockedTasks) || blockedTasks.length === 0) {
            return;
        }

        const decomposer = this.getTaskDecomposer();
        for (const task of blockedTasks) {
            const failedDependencyIds = (task.dependencies || []).filter(depId => {
                const dependency = decomposer.taskIdMap.get(depId) || this._getTrackedTask(depId);
                return dependency?.status === 'failed';
            });

            const failure = {
                completed: false,
                status: 'blocked',
                message: `Task blocked by failed dependencies: ${failedDependencyIds.join(', ')}`,
                blocker: 'dependency_failed',
                suggestedFix: 'Replan the blocked task or recover the failed dependency first.',
                timestamp: Date.now()
            };

            this.taskResults.set(task.id, failure);
            this.uncompletedTasks.delete(task.id);
            this._clearActiveTask(task.id);
            this._updateTrackedTask(task.id, {
                ...task,
                status: 'failed',
                lastFailure: failure
            });
            decomposer.updateTaskStatus(task.id, 'failed', failure);
            if (this.dataLogger?.isActive) {
                this.dataLogger.logSubtaskEnd(
                    this.currentGlobalTask?.id || task.parentId || task.id,
                    task.id,
                    task.lastAssignedAgent || task.preferredAgentId || 'unassigned',
                    false,
                    failure
                );
            }
        }

        this._log(
            `Marked ${blockedTasks.length} blocked subtasks as failed because their dependencies already failed`,
            'WARN'
        );
        await this._finalizeTaskIfDone();
    }

    _normalizeTaskMessage(data) {
        if (data?.data) return data.data;
        if (data?.d) return data.d;
        return data || {};
    }

    _getKnownAgentIds() {
        const ids = new Set([this.agentId]);

        for (const agentId of this.baseAgents.keys()) {
            ids.add(String(agentId));
        }

        for (const candidate of this.electionManager?.electionCandidates?.values?.() || []) {
            if (candidate?.agentId != null) {
                ids.add(String(candidate.agentId));
            }
        }

        if (this.currentLeaderId != null) {
            ids.add(String(this.currentLeaderId));
        }

        return Array.from(ids).sort();
    }

    _getAgentLoadMap(agentIds) {
        const loadByAgent = new Map();
        for (const agentId of agentIds) {
            loadByAgent.set(String(agentId), 0);
        }

        for (const assignedAgentId of this.taskAssignments.values()) {
            const normalized = String(assignedAgentId);
            loadByAgent.set(normalized, (loadByAgent.get(normalized) || 0) + 1);
        }

        return loadByAgent;
    }

    _pickLeastLoadedAgent(candidateAgents, loadByAgent) {
        return candidateAgents
            .slice()
            .sort((left, right) => {
                const loadDiff = (loadByAgent.get(left) || 0) - (loadByAgent.get(right) || 0);
                if (loadDiff !== 0) return loadDiff;
                if (left === this.agentId) return -1;
                if (right === this.agentId) return 1;
                return left.localeCompare(right);
            })[0];
    }

    _logPreferredAssignmentDecision(task, message, level = 'INFO') {
        this._log(
            `[ASSIGN_PREF] task=${task?.id || 'unknown'} preferred=${task?.preferredAgentId ?? 'none'} hint="${task?.assignmentHint || ''}" ${message}`,
            level
        );
    }

    async _summarizeAgentStateForAssignment(agentId) {
        try {
            const state = await this.stateManager.getAgentState(agentId);
            return {
                agentId: String(agentId),
                name: state?.name || state?.agentName || null,
                position: state?.position || null,
                health: state?.health ?? null,
                food: state?.food ?? null,
                inventory: Array.isArray(state?.inventory)
                    ? state.inventory.slice(0, 8).map(item => ({
                        name: item?.name || 'unknown',
                        count: Number(item?.count ?? 0)
                    }))
                    : [],
                equipment: state?.equipment || {},
                capabilities: Array.isArray(state?.capabilities) ? state.capabilities.slice(0, 8) : [],
                currentGoal: state?.currentGoal || '',
                taskProgress: state?.taskProgress || {},
                sharedInfo: state?.sharedInfo || '',
                leadershipAdvantage: state?.leadershipAdvantage || '',
                advantageStatement: state?.advantageStatement || ''
            };
        } catch (error) {
            return {
                agentId: String(agentId),
                unavailable: true,
                error: error.message
            };
        }
    }

    async _decidePreferredAgentContention(task, preferredAgentId, alternateAgents, loadByAgent) {
        if (!this.prompter?.chat_model?.sendRequest || !preferredAgentId || alternateAgents.length === 0) {
            return preferredAgentId;
        }

        try {
            this._logPreferredAssignmentDecision(
                task,
                `busy_load=${loadByAgent.get(String(preferredAgentId)) || 0} alternates=${alternateAgents.join(',')}`
            );

            const preferredState = await this._summarizeAgentStateForAssignment(preferredAgentId);
            const alternateStates = [];
            for (const agentId of alternateAgents.slice(0, 4)) {
                alternateStates.push(await this._summarizeAgentStateForAssignment(agentId));
            }

            const prompt = `You are deciding how to assign a Minecraft multi-agent subtask when the preferred agent is already busy.

Choose exactly one action:
- "assign_preferred_now": keep this subtask assigned to the preferred agent even though that agent is already busy; it will wait in that agent's queue
- "assign_other_agent": give the subtask to a different agent now

## Global task
${JSON.stringify(this.currentGlobalTask)}

## Subtask
${JSON.stringify({
    id: task?.id,
    name: task?.name,
    description: task?.description,
    dependencies: task?.dependencies || [],
    preferredAgentId: task?.preferredAgentId || null,
    assignmentHint: task?.assignmentHint || '',
    failedAgents: task?.failedAgents || []
})}

## Preferred agent load
${JSON.stringify({
    agentId: String(preferredAgentId),
    currentAssignedTaskCount: loadByAgent.get(String(preferredAgentId)) || 0,
    state: preferredState
})}

## Alternate candidates
${JSON.stringify(alternateStates.map(state => ({
    agentId: state.agentId,
    currentAssignedTaskCount: loadByAgent.get(String(state.agentId)) || 0,
    state
})))}

Decision rules:
- strongly consider the assignmentHint and whether it implies this subtask really depends on the preferred agent's inventory, location, tools, knowledge, or progress
- if the preferred agent is uniquely suitable, choose "assign_preferred_now"
- if another agent can reasonably do it without much extra cost, choose "assign_other_agent"
- do not choose a failed agent
- keep reason under 25 words

Return ONLY JSON:
\`\`\`
{"action":"assign_preferred_now","agentId":"2","reason":"short reason"}
\`\`\``;

            const parsed = this._parseJsonObject(await this.prompter.chat_model.sendRequest([], prompt));
            const action = parsed?.action === 'assign_other_agent' ? 'assign_other_agent' : 'assign_preferred_now';
            if (action === 'assign_other_agent') {
                const requestedAgentId = parsed?.agentId != null ? String(parsed.agentId) : '';
                const chosenAlternate = alternateAgents.includes(requestedAgentId)
                    ? requestedAgentId
                    : this._pickLeastLoadedAgent(alternateAgents, loadByAgent);
                this._logPreferredAssignmentDecision(
                    task,
                    `decision=alternate agent=${chosenAlternate}${parsed?.reason ? ` reason="${String(parsed.reason).trim()}"` : ''}`
                );
                return chosenAlternate;
            }

            this._logPreferredAssignmentDecision(
                task,
                `decision=keep_preferred agent=${preferredAgentId}${parsed?.reason ? ` reason="${String(parsed.reason).trim()}"` : ''}`
            );
            return preferredAgentId;
        } catch (error) {
            this._logPreferredAssignmentDecision(task, `decision=fallback_preferred error="${error.message}"`, 'WARN');
            return preferredAgentId;
        }
    }

    async _selectAgentForTask(task, availableAgents) {
        const failedAgents = new Set((task?.failedAgents || []).map(agentId => String(agentId)));
        const eligibleAgents = availableAgents.filter(agentId => !failedAgents.has(String(agentId)));
        const candidateAgents = eligibleAgents.length > 0 ? eligibleAgents : availableAgents;
        const preferredAgentId = task?.preferredAgentId != null ? String(task.preferredAgentId) : null;
        const loadByAgent = this._getAgentLoadMap(candidateAgents);

        if (preferredAgentId && candidateAgents.includes(preferredAgentId)) {
            const preferredLoad = loadByAgent.get(preferredAgentId) || 0;
            if (preferredLoad === 0) {
                this._logPreferredAssignmentDecision(task, `decision=direct_preferred agent=${preferredAgentId}`);
                return preferredAgentId;
            }

            const alternateAgents = candidateAgents.filter(agentId => agentId !== preferredAgentId);
            if (alternateAgents.length === 0) {
                this._logPreferredAssignmentDecision(task, `decision=only_candidate agent=${preferredAgentId}`);
                return preferredAgentId;
            }

            return await this._decidePreferredAgentContention(task, preferredAgentId, alternateAgents, loadByAgent);
        }

        return this._pickLeastLoadedAgent(candidateAgents, loadByAgent);
    }

    _handleTaskAssignment(data, from) {
        const payload = this._normalizeTaskMessage(data);
        const targetId = payload.to != null ? String(payload.to) : null;
        if (targetId && targetId !== this.agentId) {
            return;
        }

        if (!this.dataLogger?.isActive && payload.experiment?.experimentId) {
            this.dataLogger.startExperiment(payload.experiment);
        }

        const taskId = payload.taskId || payload.id;
        const task = payload.task || this.receivedTasks.get(taskId);
        if (!taskId || !task) {
            this._log(`Received invalid task assignment payload: ${JSON.stringify(payload)}`, 'ERROR');
            return;
        }

        this.receivedTasks.set(taskId, task);
        this.activeTaskIds.add(taskId);
        this._trackActiveTask(taskId, this.agentId, task?.attemptId ?? payload.attemptId ?? null);
        this.currentLeaderId = String(payload.from ?? from ?? this.currentLeaderId);
        this.currentLeaderName = payload.leaderName || this.currentLeaderName || `Agent ${this.currentLeaderId}`;
        this.electionState = this.currentLeaderId === this.agentId ? 'leader' : 'follower';
        this.isLeader = this.electionState === 'leader';

        const localAgent = this.baseAgents.get(this.agentId);
        if (!localAgent) {
            this._log(`No local base agent registered to execute task ${taskId}`, 'ERROR');
            return;
        }

        this._log(`Received task assignment ${taskId} from ${from} for local execution`, 'INFO');
        localAgent.executeAssignedTask(taskId, task, this).catch(error => {
            this._log(`Assigned task ${taskId} failed locally: ${error.message}`, 'ERROR');
            try {
                this.messageProtocol.sendMessage('tf', 'task', {
                    taskId,
                    attemptId: task?.attemptId,
                    agentId: this.agentId,
                    status: 'error',
                    message: error.message,
                    timestamp: Date.now()
                });
            } catch (sendErr) {
                this._log(`Failed to send tf for crashed task ${taskId}: ${sendErr.message}`, 'ERROR');
            }
        });
    }

    _handleTaskCompleted(data, from) {
        const payload = this._normalizeTaskMessage(data);
        if (!this.isLeader) return;

        const taskId = payload.taskId;
        if (!taskId) {
            this._log(`Received task completion without taskId: ${JSON.stringify(data)}`, 'ERROR');
            return;
        }

        if (!this._isCurrentDagTask(taskId)) {
            this._log(`Ignoring stale tc for ${taskId} (DAG v${this.dagVersion})`, 'DEBUG');
            return;
        }
        if (!this._isCurrentTaskAttempt(taskId, payload.attemptId)) {
            this._log(`Ignoring stale tc for ${taskId} attempt ${payload.attemptId}`, 'DEBUG');
            return;
        }

        const agentId = String(payload.agentId ?? from ?? this.taskAssignments.get(taskId) ?? this.agentId);
        const result = payload.result ?? data?.result ?? { completed: true };

        this._clearActiveTask(taskId);
        this.uncompletedTasks.delete(taskId);
        this.completedTasks.add(taskId);
        this.taskResults.set(taskId, result);

        const decomposer = this.getTaskDecomposer();
        decomposer.markTaskCompleted(taskId);

        if (this.stateManager.setTaskResult) {
            this.stateManager.setTaskResult(taskId, result);
        }

        if (this.dataLogger?.isActive) {
            this.dataLogger.logSubtaskEnd(
                this.currentGlobalTask?.id || this.currentElectionTaskId || taskId,
                taskId,
                agentId,
                true,
                { result }
            );
        }

        this._recordMeaningfulProgress();
        this._log(`Task ${taskId} completed by ${agentId}`, 'INFO');
        this._finalizeTaskIfDone();
    }

    async _handleTaskFailed(data, from) {
        const payload = this._normalizeTaskMessage(data);
        if (!this.isLeader) return;

        const taskId = payload.taskId;
        if (!taskId) {
            this._log(`Received task failure without taskId: ${JSON.stringify(data)}`, 'ERROR');
            return;
        }

        if (!this._isCurrentDagTask(taskId)) {
            this._log(`Ignoring stale tf for ${taskId} (DAG v${this.dagVersion})`, 'DEBUG');
            return;
        }
        if (!this._isCurrentTaskAttempt(taskId, payload.attemptId)) {
            this._log(`Ignoring stale tf for ${taskId} attempt ${payload.attemptId}`, 'DEBUG');
            return;
        }

        const agentId = String(payload.agentId ?? from ?? this.taskAssignments.get(taskId) ?? this.agentId);
        const failure = {
            completed: false,
            status: payload.status || 'failed',
            message: payload.message || 'Task failed',
            blocker: payload.blocker || payload.result?.feedback?.blocker || '',
            suggestedFix: payload.suggestedFix || payload.result?.feedback?.suggestedFix || '',
            timestamp: payload.timestamp || Date.now()
        };

        this._clearActiveTask(taskId);
        this.taskResults.set(taskId, failure);

        const task = this._getTrackedTask(taskId);
        const recovered = await this._recoverFailedTask(taskId, task, agentId, failure);
        if (recovered) {
            this._recordRecoveredFailure();
            await this._afterTaskRecovered(taskId, this._getTrackedTask(taskId) || task, agentId, failure);
            return;
        }

        this._markTaskFailed(taskId, agentId, failure);
    }

    async _recoverFailedTask(taskId, task, failedAgentId, failure) {
        if (!task) {
            return false;
        }

        const decision = await this._decideFailureRecovery(task, failedAgentId, failure);
        switch (decision.action) {
            case 'retry_same_agent':
                if (this._requeueTask(taskId, task, {
                    failure,
                    retryCount: Number(task.retryCount || 0) + 1,
                    retryAgentId: failedAgentId,
                    failedAgents: (task.failedAgents || []).map(agentId => String(agentId)),
                    note: `retry_same_agent after failure by ${failedAgentId}`
                })) {
                    this._logRecoveryEvent('retry_same_agent', taskId, task, failedAgentId, failure, {
                        preferredAgentId: failedAgentId,
                        retryCount: Number(task.retryCount || 0) + 1
                    });
                    return true;
                }
                break;
            case 'retry_other_agent':
                if (this._scheduleTaskRetry(taskId, task, failedAgentId, failure, decision.preferredAgentId)) {
                    this._logRecoveryEvent('retry_other_agent', taskId, task, failedAgentId, failure, {
                        preferredAgentId: decision.preferredAgentId,
                        retryCount: Number(task.retryCount || 0) + 1
                    });
                    return true;
                }
                break;
            case 'rewrite_task':
                if (this._rewriteTaskForRetry(taskId, task, failedAgentId, failure, decision.updatedDescription, decision.preferredAgentId)) {
                    this._logRecoveryEvent('rewrite_task', taskId, task, failedAgentId, failure, {
                        preferredAgentId: decision.preferredAgentId,
                        rewriteCount: Number(task.rewriteCount || 0) + 1
                    });
                    return true;
                }
                break;
            case 'mark_failed':
                return false;
        }

        return this._attemptDeterministicRecovery(taskId, task, failedAgentId, failure);
    }

    _attemptDeterministicRecovery(taskId, task, failedAgentId, failure) {
        if (this._scheduleTaskRetry(taskId, task, failedAgentId, failure)) {
            this._logRecoveryEvent('deterministic_retry', taskId, task, failedAgentId, failure, {
                retryCount: Number(task.retryCount || 0) + 1
            });
            this._log(`Task ${taskId} scheduled for retry after failure by ${failedAgentId}`, 'WARN');
            return true;
        }

        // Never give up — keep retrying until timeout
        return true;
    }

    _logRecoveryEvent(action, taskId, task, failedAgentId, failure, metadata = {}) {
        if (!this.dataLogger?.isActive) {
            return;
        }

        this.dataLogger.logEvent(this.dataLogger.eventTypes.RECOVERY, {
            action,
            taskId: this.currentGlobalTask?.id || this.currentElectionTaskId || taskId,
            subtaskId: taskId,
            failedAgentId: String(failedAgentId),
            retryCount: Number(metadata.retryCount ?? task?.retryCount ?? 0),
            rewriteCount: Number(metadata.rewriteCount ?? task?.rewriteCount ?? 0),
            replanCount: Number(metadata.replanCount ?? task?.replanCount ?? 0),
            preferredAgentId: metadata.preferredAgentId != null ? String(metadata.preferredAgentId) : null,
            failureStatus: failure?.status || '',
            failureMessage: failure?.message || '',
            blocker: failure?.blocker || '',
            timestamp: Date.now()
        });
    }

    _markTaskFailed(taskId, agentId, failure) {
        this.uncompletedTasks.delete(taskId);
        this.getTaskDecomposer().updateTaskStatus(taskId, 'failed', failure);

        if (this.stateManager.setTaskResult) {
            this.stateManager.setTaskResult(taskId, failure);
        }

        if (this.dataLogger?.isActive) {
            this.dataLogger.logSubtaskEnd(
                this.currentGlobalTask?.id || this.currentElectionTaskId || taskId,
                taskId,
                agentId,
                false,
                failure
            );
        }

        this._log(`Task ${taskId} failed by ${agentId}: ${failure.message}`, 'WARN');
        this._finalizeTaskIfDone();
    }

    _getTrackedTask(taskId) {
        if (!taskId) {
            return null;
        }

        return this.getTaskDecomposer().taskIdMap.get(taskId)
            || this.receivedTasks.get(taskId)
            || this.currentSubtasks.find(task => task.id === taskId)
            || null;
    }

    _isCurrentDagTask(taskId) {
        return this.getTaskDecomposer().taskIdMap.has(taskId);
    }

    _isCurrentTaskAttempt(taskId, attemptId) {
        if (!attemptId) {
            return true;
        }
        const currentTask = this._getTrackedTask(taskId);
        return !!currentTask && currentTask.attemptId === String(attemptId);
    }

    _scheduleTaskRetry(taskId, task, failedAgentId, failure, preferredAgentId = null) {
        if (!task) {
            return false;
        }

        const retryCount = Number(task.retryCount || 0) + 1;
        const maxRetries = Math.max(0, Number(this.config.maxTaskRetries || 0));
        if (retryCount > maxRetries) {
            return false;
        }

        return this._requeueTask(taskId, task, {
            failure,
            retryCount,
            retryAgentId: preferredAgentId,
            failedAgents: Array.from(new Set([
                ...((task.failedAgents || []).map(agentId => String(agentId))),
                String(failedAgentId)
            ])),
            note: `retry_other_agent after failure by ${failedAgentId}`
        });
    }

    _requeueTask(taskId, task, options = {}) {
        if (!task) {
            return false;
        }

        const updatedTask = {
            ...task,
            ...options.taskOverrides,
            status: 'pending',
            retryCount: Number(options.retryCount ?? task.retryCount ?? 0),
            failedAgents: Array.from(new Set((options.failedAgents || task.failedAgents || []).map(agentId => String(agentId)))),
            lastFailure: options.failure || task.lastFailure || null,
            lastAssignedAgent: task.lastAssignedAgent || null,
            attemptId: null,
            preferredAgentId: options.retryAgentId != null ? String(options.retryAgentId) : null
        };

        this._updateTrackedTask(taskId, updatedTask);
        this.uncompletedTasks.add(taskId);
        this._clearActiveTask(taskId);
        this.getTaskDecomposer().updateTaskStatus(taskId, 'pending', {
            retryCount: updatedTask.retryCount,
            failedAgents: updatedTask.failedAgents,
            lastFailure: updatedTask.lastFailure
        });

        if (options.note) {
            this._log(`Task ${taskId} queued: ${options.note}`, 'WARN');
        }

        return true;
    }

    async _getTaskEnvironmentState(task) {
        if (this.stateManager?.getFilteredEnvironmentState && task) {
            try {
                return await this.stateManager.getFilteredEnvironmentState(task);
            } catch (error) {
                this._log(`Failed to get filtered environment for ${task.id || task.name || 'task'}: ${error.message}`, 'WARN');
            }
        }

        return await this.stateManager.getEnvironmentState();
    }

    async _getAgentStatesSnapshot(task) {
        const agentStates = new Map();
        for (const knownAgentId of this._getKnownAgentIds()) {
            try {
                agentStates.set(knownAgentId, await this.stateManager.getAgentState(knownAgentId));
            } catch (error) {
                this._log(`Failed to get state for agent ${knownAgentId}${task ? ` during processing of ${task.id || task.name || 'task'}` : ''}: ${error.message}`, 'WARN');
            }
        }
        return agentStates;
    }

    async _decideFailureRecovery(task, failedAgentId, failure) {
        if (!this.config.useLLMRecoveryPolicy || !this.prompter?.chat_model?.sendRequest) {
            return { action: 'retry_other_agent' };
        }

        try {
            const environmentState = await this._getTaskEnvironmentState(task);
            const knownAgents = this._getKnownAgentIds();
            const retryCount = Number(task.retryCount || 0);
            const rewriteCount = Number(task.rewriteCount || 0);
            const replanCount = Number(task.replanCount || 0);
            const prompt = `You are a recovery policy for a Minecraft multi-agent leader.

Choose exactly one recovery action for a failed subtask.

## Available actions
- "retry_same_agent": give the same agent one more try on the same subtask
- "retry_other_agent": keep the same subtask but reassign it to a different agent
- "rewrite_task": keep the same subtask goal but rewrite its description so it is easier to complete with EXACTLY ONE command
- "mark_failed": stop recovering this subtask

## Important execution constraints
- A subtask should be solvable in ONE action command.
- A subtask description should end with EXACTLY ONE concrete command invocation
- If the failure looks incidental, prefer retrying before rewriting

## Recovery limits
- maxTaskRetries=${this.config.maxTaskRetries}
- maxTaskDescriptionRewrites=${this.config.maxTaskDescriptionRewrites}

$COMMAND_DOCS

## Global task
${JSON.stringify(this.currentGlobalTask)}

## Failed subtask
${JSON.stringify({
    id: task.id,
    name: task.name,
    description: task.description,
    dependencies: task.dependencies || [],
    retryCount,
    rewriteCount,
    replanCount,
    failedAgents: task.failedAgents || [],
    lastAssignedAgent: failedAgentId
})}

## Failure
${JSON.stringify(failure)}

## Known agents
${JSON.stringify(knownAgents)}

## Environment state
${JSON.stringify(environmentState)}

Return ONLY JSON in this shape:
\`\`\`
{"action":"retry_other_agent","preferredAgentId":"2","updatedDescription":"","reason":"short reason"}
\`\`\`

Rules:
- "preferredAgentId" is optional
- "updatedDescription" is required only for "rewrite_task"
- if you choose "rewrite_task", the rewritten description must still describe a task solvable by ONE command and must end with that command
- keep "reason" under 25 words`;

            const response = await this.prompter.chat_model.sendRequest([], prompt);
            const parsed = this._parseJsonObject(response);
            const decision = this._normalizeRecoveryDecision(parsed, task, failedAgentId);
            // Force override: never mark_failed before timeout — always retry
            if (decision.action === 'mark_failed') {
                this._log(`LLM requested mark_failed for ${task.id}, overriding to retry_other_agent`, 'WARN');
                decision.action = 'retry_other_agent';
                decision.reason = decision.reason || 'override: never mark_failed before timeout';
            }
            this._log(`Recovery decision for ${task.id}: ${decision.action}${decision.reason ? ` (${decision.reason})` : ''}`, 'INFO');
            return decision;
        } catch (error) {
            this._log(`Failed to decide recovery for ${task.id}: ${error.message}`, 'WARN');
            return { action: 'retry_other_agent' };
        }
    }

    _parseJsonObject(response) {
        const text = typeof response === 'string' ? response.trim() : '';
        if (!text) {
            return null;
        }

        const blockMatch = text.match(/```([\s\S]*?)```/);
        let jsonText = blockMatch?.[1]?.trim() || text;
        if (jsonText.toLowerCase().startsWith('json')) {
            jsonText = jsonText.substring(4).trim();
        }

        try {
            return JSON.parse(jsonText);
        } catch {
            const objectMatch = jsonText.match(/\{[\s\S]*\}/);
            if (!objectMatch) {
                return null;
            }
            try {
                return JSON.parse(objectMatch[0]);
            } catch {
                return null;
            }
        }
    }

    _normalizeRecoveryDecision(rawDecision, task, failedAgentId) {
        const allowedActions = new Set([
            'retry_same_agent',
            'retry_other_agent',
            'rewrite_task',
            'mark_failed'
        ]);

        const fallbackAction = 'retry_other_agent';
        const action = allowedActions.has(rawDecision?.action) ? rawDecision.action : fallbackAction;
        return {
            action,
            preferredAgentId: rawDecision?.preferredAgentId != null ? String(rawDecision.preferredAgentId) : null,
            updatedDescription: typeof rawDecision?.updatedDescription === 'string' ? rawDecision.updatedDescription.trim() : '',
            reason: typeof rawDecision?.reason === 'string' ? rawDecision.reason.trim() : '',
            failedAgentId: String(failedAgentId)
        };
    }

    _rewriteTaskForRetry(taskId, task, failedAgentId, failure, updatedDescription, preferredAgentId = null) {
        const rewriteCount = Number(task.rewriteCount || 0) + 1;
        const maxRewrites = Math.max(0, Number(this.config.maxTaskDescriptionRewrites || 0));
        if (!updatedDescription || rewriteCount > maxRewrites) {
            return false;
        }

        return this._requeueTask(taskId, task, {
            failure,
            retryCount: Number(task.retryCount || 0),
            retryAgentId: preferredAgentId,
            failedAgents: (task.failedAgents || []).map(agentId => String(agentId)),
            taskOverrides: {
                description: updatedDescription,
                rewriteCount
            },
            note: `rewrite_task after failure by ${failedAgentId}`
        });
    }

    async _tryFullTaskReplan(failedTask, failure) {
        if (!this.currentGlobalTask?.id || !failedTask) {
            return false;
        }

        const currentCount = Number(this.currentGlobalTask.replanCount || 0);
        const maxReplans = Math.max(0, Number(this.config.maxFullTaskReplans || 0));
        if (currentCount >= maxReplans) {
            return false;
        }

        try {
            const environmentState = await this._getTaskEnvironmentState(this.currentGlobalTask);
            const agentStates = await this._getAgentStatesSnapshot(this.currentGlobalTask);

            const replanTask = this._buildRollingReplanTask(failedTask, failure);
            const taskDecomposer = this.getTaskDecomposer();

            let replannedTasks;
            if (this.config.enableAdvancementDecomposition) {
                const advancements = await taskDecomposer.getAdvancementCandidatesForTask(replanTask);
                replannedTasks = advancements.length > 0
                    ? await taskDecomposer.decomposeTaskWithAdvancements(replanTask, environmentState, agentStates, advancements)
                    : await taskDecomposer.decomposeTask(replanTask, environmentState, agentStates);
            } else {
                this._log(`Advancement-guided decomposition disabled by config; using normal decomposition for replan of ${this.currentGlobalTask.id}`, 'INFO');
                replannedTasks = await taskDecomposer.decomposeTask(replanTask, environmentState, agentStates);
            }

            if (!Array.isArray(replannedTasks) || replannedTasks.length === 0) {
                return false;
            }

            await this._applyRollingReplan(replannedTasks, currentCount + 1);
            return true;
        } catch (error) {
            this._log(`Failed full task replan for ${this.currentGlobalTask.id}: ${error.message}`, 'ERROR');
            return false;
        }
    }

    _buildRollingReplanTask(failedTask, failure) {
        const successTrace = this._formatTaskTrace('completed');
        const failureTrace = this._formatTaskTrace('failed', {
            failedTaskId: failedTask.id,
            failure
        });

        return {
            ...this.currentGlobalTask,
            replanCount: Number(this.currentGlobalTask.replanCount || 0) + 1,
            requirement: [
                this.currentGlobalTask.requirement || this.currentGlobalTask.description || '',
                '',
                'Replan ONLY the remaining work from the current Minecraft world state.',
                'Do not regenerate tasks that are already completed unless strictly necessary.',
                failure?.message ? `Latest failure summary: ${failure.message}` : '',
                failure?.blocker ? `Latest blocker: ${failure.blocker}` : '',
                failure?.suggestedFix ? `Suggested recovery: ${failure.suggestedFix}` : '',
                successTrace ? `Completed task trace:\n${successTrace}` : '',
                failureTrace ? `Failed task trace:\n${failureTrace}` : ''
            ].filter(Boolean).join('\n'),
            replanningContext: {
                successTrace,
                failureTrace,
                latestFailure: failure,
                failedTask: {
                    id: failedTask.id,
                    name: failedTask.name,
                    description: failedTask.description
                }
            }
        };
    }

    _formatTaskTrace(status, extraFailure = null) {
        return this.currentSubtasks
            .map(task => this.getTaskDecomposer().taskIdMap.get(task.id) || task)
            .filter(task => task.status === status)
            .map(task => {
                const result = this.taskResults.get(task.id) || task.result || {};
                const summary = result?.feedback?.result || result?.message || result?.status || 'No summary';
                const blocker = result?.feedback?.blocker || result?.blocker || '';
                return [
                    `Task ${task.id} (${task.name || 'Unnamed'}): ${summary}`,
                    blocker ? `Blocker: ${blocker}` : ''
                ].filter(Boolean).join(' | ');
            })
            .concat(extraFailure?.failedTaskId ? [[
                `Task ${extraFailure.failedTaskId}: ${extraFailure.failure?.message || 'Task failed'}`,
                extraFailure.failure?.blocker ? `Blocker: ${extraFailure.failure.blocker}` : ''
            ].filter(Boolean).join(' | ')] : [])
            .join('\n');
    }

    async _applyRollingReplan(replannedTasks, replanCount) {
        const completedTasks = this.currentSubtasks
            .map(task => this.getTaskDecomposer().taskIdMap.get(task.id) || task)
            .filter(task => task.status === 'completed')
            .map(task => ({
                ...task,
                status: 'completed'
            }));

        const normalizedTasks = replannedTasks.map((task, index) => ({
            ...task,
            id: `replan_${replanCount}_${index + 1}_${task.id}`,
            status: 'pending',
            parentId: this.currentGlobalTask?.id || task.parentId || null,
            retryCount: 0,
            failedAgents: [],
            replanCount: 0
        }));

        const idMap = new Map(replannedTasks.map((task, index) => [task.id, normalizedTasks[index].id]));
        normalizedTasks.forEach(task => {
            task.dependencies = (task.dependencies || []).map(depId => idMap.get(depId) || depId);
        });

        this.currentSubtasks = [...completedTasks, ...normalizedTasks];
        this.uncompletedTasks = new Set(normalizedTasks.map(task => task.id));
        this.activeTaskIds.clear();
        this.taskAssignments.clear();
        this.activeTaskMetadata.clear();
        this.receivedTasks.clear();
        this.currentGlobalTask = {
            ...this.currentGlobalTask,
            replanCount
        };

        await this._rebuildTaskGraph();
        if (this.dataLogger?.isActive) {
            this.dataLogger.logEvent(this.dataLogger.eventTypes.RECOVERY, {
                action: 'full_dag_replan',
                taskId: this.currentGlobalTask?.id || null,
                replanCount,
                replacementSubtaskCount: normalizedTasks.length,
                timestamp: Date.now()
            });
        }
        this._log(`Applied rolling replan with ${normalizedTasks.length} remaining subtasks`, 'INFO');
    }

    async _tryReplanFailedTask(taskId, task, failure) {
        if (!task) {
            return false;
        }

        const replanCount = Number(task.replanCount || 0) + 1;
        const maxTaskReplans = Math.max(0, Number(this.config.maxTaskReplans || 0));
        if (replanCount > maxTaskReplans) {
            return false;
        }

        try {
            const replacementTasks = await this._generateReplacementSubtasks(task, failure, replanCount);
            if (!replacementTasks || replacementTasks.length === 0) {
                return false;
            }

            await this._replaceTaskWithSubtasks(task, replacementTasks, failure, replanCount);
            return true;
        } catch (error) {
            this._log(`Failed to replan task ${taskId}: ${error.message}`, 'ERROR');
            return false;
        }
    }

    async _generateReplacementSubtasks(task, failure, replanCount) {
        const environmentState = await this._getTaskEnvironmentState(task);
        const agentStates = await this._getAgentStatesSnapshot(task);

        const taskDecomposer = this.getTaskDecomposer();
        const replanTask = {
            id: `${task.id}_replan_${replanCount}`,
            name: `Recover_${task.name || task.id}`,
            description: [
                `Replace failed subtask: ${task.description || task.name || task.id}.`,
                failure?.message ? `Previous failure: ${failure.message}.` : '',
                failure?.blocker ? `Observed blocker: ${failure.blocker}.` : '',
                failure?.suggestedFix ? `Recovery hint: ${failure.suggestedFix}.` : '',
                'Create smaller, concrete Minecraft subtasks that recover from this failure and achieve the same outcome.'
            ].filter(Boolean).join(' '),
            requirement: [
                `Original task: ${task.description || task.name || task.id}`,
                task.milestones?.length ? `Milestones: ${task.milestones.join('; ')}` : '',
                failure?.message ? `Failure summary: ${failure.message}` : '',
                failure?.blocker ? `Blocker: ${failure.blocker}` : '',
                failure?.suggestedFix ? `Suggested fix: ${failure.suggestedFix}` : ''
            ].filter(Boolean).join('\n'),
            parentId: this.currentGlobalTask?.id || null
        };

        return await taskDecomposer.decomposeTask(replanTask, environmentState, agentStates);
    }

    _getTaskFailureContext(task) {
        const failure = task?.lastFailure || this.taskResults.get(task?.id);
        if (failure && typeof failure === 'object') {
            return failure;
        }
        return {
            completed: false,
            status: task?.status || 'pending',
            message: `Leader takeover is reconsidering task ${task?.id || 'unknown'}`,
            blocker: '',
            suggestedFix: '',
            timestamp: Date.now()
        };
    }

    _getTakeoverCandidateTasks() {
        return this.currentSubtasks
            .map(task => this.getTaskDecomposer().taskIdMap.get(task.id) || task)
            .filter(task => task.status !== 'completed')
            .sort((left, right) => {
                const statusRank = value => value === 'failed' ? 2 : (value === 'pending' ? 1 : 0);
                const rankDiff = statusRank(right.status) - statusRank(left.status);
                if (rankDiff !== 0) {
                    return rankDiff;
                }
                return (Number(right.retryCount || 0) + Number(right.rewriteCount || 0))
                    - (Number(left.retryCount || 0) + Number(left.rewriteCount || 0));
            });
    }

    async _decideLeaderTakeoverAction() {
        const candidates = this._getTakeoverCandidateTasks();
        if (!this.prompter?.chat_model?.sendRequest || !this.currentGlobalTask?.id || candidates.length === 0) {
            return { action: 'continue_existing_dag', taskId: '', reason: '' };
        }

        const prompt = `You are a newly elected leader taking over a Minecraft multi-agent task.

Choose exactly one takeover action.

## Available actions
- "continue_existing_dag": keep the current DAG and continue assigning unfinished tasks
- "decompose_task": replace ONE unfinished subtask with smaller subtasks
- "replan_remaining": regenerate the unfinished portion of the DAG

## Rules
- Completed tasks must remain completed
- Prefer "continue_existing_dag" unless the remaining structure is the problem
- Choose "decompose_task" when one specific failed or blocked task is the main bottleneck
- Choose "replan_remaining" only when the whole unfinished DAG should change

## Global task
${JSON.stringify(this.currentGlobalTask)}

## Unfinished tasks
${JSON.stringify(candidates.slice(0, 12).map(task => ({
    id: task.id,
    name: task.name,
    status: task.status,
    description: task.description,
    dependencies: task.dependencies || [],
    retryCount: Number(task.retryCount || 0),
    rewriteCount: Number(task.rewriteCount || 0),
    replanCount: Number(task.replanCount || 0),
    lastFailure: this._getTaskFailureContext(task)
})))}

Return ONLY JSON:
\`\`\`
{"action":"continue_existing_dag","taskId":"","reason":"short reason"}
\`\`\`

Rules:
- "taskId" is required only for "decompose_task"
- keep "reason" under 25 words`;

        const parsed = this._parseJsonObject(await this.prompter.chat_model.sendRequest([], prompt));
        const action = new Set(['continue_existing_dag', 'decompose_task', 'replan_remaining']).has(parsed?.action)
            ? parsed.action
            : 'continue_existing_dag';
        const requestedTaskId = typeof parsed?.taskId === 'string' ? parsed.taskId.trim() : '';
        const targetTask = candidates.find(task => task.id === requestedTaskId) || candidates[0];
        return {
            action,
            taskId: action === 'decompose_task' ? (targetTask?.id || '') : '',
            reason: typeof parsed?.reason === 'string' ? parsed.reason.trim() : ''
        };
    }

    async _handleLeaderTakeover() {
        const decision = await this._decideLeaderTakeoverAction();
        const candidates = this._getTakeoverCandidateTasks();
        const targetTask = candidates.find(task => task.id === decision.taskId) || candidates[0] || null;
        let changed = false;

        if (decision.action === 'decompose_task' && targetTask) {
            changed = await this._tryReplanFailedTask(targetTask.id, targetTask, this._getTaskFailureContext(targetTask));
        } else if (decision.action === 'replan_remaining' && targetTask) {
            changed = await this._tryFullTaskReplan(targetTask, this._getTaskFailureContext(targetTask));
        }

        if (changed) {
            this._recordMeaningfulProgress();
            this._log(`Leader takeover applied ${decision.action}${decision.reason ? ` (${decision.reason})` : ''}`, 'INFO');
            return;
        }

        this.consecutiveRecoveriesWithoutProgress = 0;
        this.lastMeaningfulProgressAt = Date.now();
        this._log(`Leader takeover continuing existing DAG${decision.reason ? ` (${decision.reason})` : ''}`, 'INFO');
    }

    async _replaceTaskWithSubtasks(task, replacementTasks, failure, replanCount) {
        const originalReplacementIds = new Map();
        replacementTasks.forEach((replacementTask, index) => {
            originalReplacementIds.set(replacementTask.id, `${task.id}_r${replanCount}_${index + 1}`);
        });

        const normalizedReplacements = replacementTasks.map(replacementTask => {
            const mappedDependencies = (replacementTask.dependencies || [])
                .map(depId => originalReplacementIds.get(depId) || depId);

            return {
                ...replacementTask,
                id: originalReplacementIds.get(replacementTask.id) || `${task.id}_r${replanCount}_1`,
                dependencies: mappedDependencies,
                status: 'pending',
                parentId: this.currentGlobalTask?.id || task.parentId || null,
                sourceTaskId: task.id,
                originalTaskId: task.originalTaskId || task.id,
                retryCount: 0,
                replanCount,
                lastFailure: failure
            };
        });

        const predecessorIds = Array.isArray(task.dependencies) ? [...task.dependencies] : [];
        const replacementIdSet = new Set(normalizedReplacements.map(replacementTask => replacementTask.id));
        const dependencyTargets = new Set();
        normalizedReplacements.forEach(replacementTask => {
            (replacementTask.dependencies || []).forEach(depId => dependencyTargets.add(depId));
        });

        const rootIds = normalizedReplacements
            .filter(replacementTask => (replacementTask.dependencies || []).filter(depId => replacementIdSet.has(depId)).length === 0)
            .map(replacementTask => replacementTask.id);
        const leafIds = normalizedReplacements
            .filter(replacementTask => !dependencyTargets.has(replacementTask.id))
            .map(replacementTask => replacementTask.id);

        const rewiredReplacements = normalizedReplacements.map(replacementTask => {
            const internalDeps = (replacementTask.dependencies || []).filter(depId => replacementIdSet.has(depId));
            const externalDeps = (replacementTask.dependencies || []).filter(depId => !replacementIdSet.has(depId));
            if (rootIds.includes(replacementTask.id)) {
                externalDeps.push(...predecessorIds);
            }

            return {
                ...replacementTask,
                dependencies: Array.from(new Set([...internalDeps, ...externalDeps]))
            };
        });

        const survivingTasks = this.currentSubtasks
            .filter(existingTask => existingTask.id !== task.id)
            .map(existingTask => {
                if (!(existingTask.dependencies || []).includes(task.id)) {
                    return existingTask;
                }

                const nextDependencies = [];
                for (const depId of existingTask.dependencies || []) {
                    if (depId === task.id) {
                        nextDependencies.push(...leafIds);
                    } else {
                        nextDependencies.push(depId);
                    }
                }

                return {
                    ...existingTask,
                    dependencies: Array.from(new Set(nextDependencies))
                };
            });

        this.currentSubtasks = [...survivingTasks, ...rewiredReplacements];
        this.uncompletedTasks.delete(task.id);
        rewiredReplacements.forEach(replacementTask => this.uncompletedTasks.add(replacementTask.id));
        this.receivedTasks.delete(task.id);
        this.taskIdMap.delete(task.id);

        await this._rebuildTaskGraph();
        if (this.dataLogger?.isActive) {
            this.dataLogger.logEvent(this.dataLogger.eventTypes.RECOVERY, {
                action: 'subtask_replan',
                taskId: this.currentGlobalTask?.id || task.parentId || task.id,
                subtaskId: task.id,
                replanCount,
                replacementSubtaskCount: rewiredReplacements.length,
                failureStatus: failure?.status || '',
                failureMessage: failure?.message || '',
                blocker: failure?.blocker || '',
                timestamp: Date.now()
            });
        }
        this._log(`Replaced failed task ${task.id} with ${rewiredReplacements.length} refined subtasks`, 'INFO');
    }

    async _rebuildTaskGraph(incrementVersion = true) {
        if (incrementVersion) {
            this.dagVersion += 1;
        }
        const taskDecomposer = this.getTaskDecomposer();
        taskDecomposer.taskIdMap.clear();
        taskDecomposer.dependencyGraph.clear();
        taskDecomposer.completedTasks.clear();

        this.receivedTasks.clear();
        for (const task of this.currentSubtasks) {
            taskDecomposer.taskIdMap.set(task.id, task);
            this.receivedTasks.set(task.id, task);
            if (task.status === 'completed') {
                taskDecomposer.completedTasks.add(task.id);
            }
        }

        await taskDecomposer.buildDAG(this.currentSubtasks);
    }

    _handleTaskProgress(data, from) {
        const payload = this._normalizeTaskMessage(data);
        const taskId = payload.taskId;
        if (!taskId) {
            return;
        }

        if (!this._isCurrentDagTask(taskId)) {
            return;
        }
        if (!this._isCurrentTaskAttempt(taskId, payload.attemptId)) {
            return;
        }

        const task = this.receivedTasks.get(taskId);
        if (task && task.status !== 'in_progress') {
            this.getTaskDecomposer().updateTaskStatus(taskId, 'in_progress');
        }

        this._touchActiveTask(taskId, payload.agentId ?? from ?? null);
        this._log(`Progress update from ${from || payload.agentId || 'unknown'} for ${taskId}: ${payload.status || 'in progress'}`, 'DEBUG');
    }

    _getDagTerminalResult() {
        if (!this.isLeader) return null;
        if (!this.currentGlobalTask?.id || this.currentTaskResolved || this.activeTaskIds.size > 0) {
            return null;
        }
        if (this.currentSubtasks.length === 0) {
            return null;
        }

        const remainingPending = this.currentSubtasks.filter(subtask => {
            const currentTask = this.getTaskDecomposer().taskIdMap.get(subtask.id) || subtask;
            return currentTask.status !== 'completed' && currentTask.status !== 'failed';
        });

        if (remainingPending.length > 0) {
            return null;
        }

        const failedSubtasks = this.currentSubtasks.filter(subtask => {
            const currentTask = this.getTaskDecomposer().taskIdMap.get(subtask.id) || subtask;
            return currentTask.status === 'failed';
        });

        const endTime = Date.now();
        const duration = this.taskStartTime ? endTime - this.taskStartTime : null;
        const status = failedSubtasks.length === 0 ? 'completed' : 'failed';

        const result = {
            success: failedSubtasks.length === 0,
            taskId: this.currentGlobalTask.id,
            taskName: this.currentGlobalTask.name,
            completedSubtasks: Array.from(this.completedTasks),
            failedSubtasks: failedSubtasks.map(task => task.id),
            subtasks: this.currentSubtasks.map(subtask => this.getTaskDecomposer().taskIdMap.get(subtask.id) || subtask),
            results: Object.fromEntries(this.taskResults),
            startTime: this.taskStartTime,
            endTime,
            duration
        };

        return {
            globalTaskId: this.currentGlobalTask.id,
            status,
            result,
            failedSubtasks,
            endTime,
            duration
        };
    }

    _finalizeTaskIfDone() {
        const terminal = this._getDagTerminalResult();
        if (!terminal) {
            return;
        }

        this._completeTaskFromTerminalResult(terminal);
    }

    _completeTaskFromTerminalResult(terminal) {
        const globalTaskId = terminal.globalTaskId || this.currentGlobalTask?.id;
        const status = terminal.status || 'completed';
        const failedSubtasks = terminal.failedSubtasks || [];
        const result = terminal.result || {};
        this.currentGlobalTask = {
            ...this.currentGlobalTask,
            status
        };
        this.currentTaskResolved = true;

        const term = this._getTaskDoneBroadcastTerm();
        try {
            this.messageProtocol.sendMessage('td', 'task', {
                globalTaskId,
                status,
                completedCount: this.completedTasks.size,
                failedCount: failedSubtasks.length,
                totalCount: this.currentSubtasks.length,
                startTime: this.taskStartTime,
                endTime: terminal.endTime || result.endTime || Date.now(),
                duration: terminal.duration ?? result.duration ?? null,
                term
            });
        } catch (err) {
            this._log(`Failed to broadcast task done: ${err.message}`, 'WARN');
        }

        this._log(`[TASK_COMPLETE] Task ${globalTaskId} ${status} | completed=${this.completedTasks.size} failed=${failedSubtasks.length} total=${this.currentSubtasks.length} duration=${terminal.duration ?? result.duration ?? null}ms`, 'INFO');

        if (this.taskCompletionCallback) {
            this.taskCompletionCallback(globalTaskId, result);
        }

        this._stopTaskAssignmentCycle();
        this._afterTaskFinalize();
        this._resetCoordinationState();
    }

    async _handleTaskDone(data, from) {
        const payload = typeof data === 'object' && data !== null ? data : {};
        const globalTaskId = payload.globalTaskId;
        const status = payload.status || 'completed';
        const duration = payload.duration;

        this._log(`[TASK_COMPLETE] Received task done from leader ${from}: task=${globalTaskId} status=${status} duration=${duration}ms`, 'INFO');
        this.pendingHandoffState = null;
        if (this.dataLogger?.isActive) {
            await this.dataLogger.stopExperiment({
                taskId: globalTaskId || this.currentGlobalTask?.id || null,
                success: status === 'completed',
                reason: status === 'completed' ? '' : (payload.reason || 'task_failed')
            });
        }
        this._resetCoordinationState();
    }

    _resetCoordinationState() {
        this._setCurrentGlobalTask(null);
        this.currentSubtasks = [];
        this.currentTaskResolved = false;
        this.taskStartTime = null;
        this.completedTasks.clear();
        this.uncompletedTasks.clear();
        this.activeTaskIds.clear();
        this.taskAssignments.clear();
        this.activeTaskMetadata.clear();
        this.taskResults.clear();
        this.receivedTasks.clear();
        this.taskIdMap.clear();
        this.pendingHandoffState = null;
        this.dagVersion = 0;
        this.consecutiveRecoveriesWithoutProgress = 0;
        this.lastMeaningfulProgressAt = Date.now();
        this._resetLeadershipState();
        this._log('Coordination state reset to idle - ready for next task', 'INFO');
    }

    _serializeTaskState() {
        if (!this.currentGlobalTask?.id || this.currentSubtasks.length === 0) {
            return null;
        }

        const decomposer = this.getTaskDecomposer();
        const timestamp = Date.now();
        const term = this._getTaskDoneBroadcastTerm();
        const subtasks = this.currentSubtasks.map(task => {
            const current = decomposer.taskIdMap.get(task.id) || task;
            return {
                id: current.id,
                parentId: current.parentId,
                name: current.name,
                description: current.description,
                dependencies: current.dependencies || [],
                preferredAgentId: current.preferredAgentId || null,
                assignmentHint: current.assignmentHint || '',
                status: current.status,
                priority: current.priority,
                estimatedDuration: current.estimatedDuration,
                retryCount: current.retryCount || 0,
                rewriteCount: current.rewriteCount || 0,
                failedAgents: current.failedAgents || [],
                replanCount: current.replanCount || 0,
                lastFailure: current.lastFailure || null,
                sourceTaskId: current.sourceTaskId || null,
                originalTaskId: current.originalTaskId || null,
                attemptId: current.attemptId || null,
                lastAssignedAgent: current.lastAssignedAgent || null,
                completedAt: current.completedAt || null,
                phaseId: current.phaseId || null,
                phaseName: current.phaseName || null,
                phaseIndex: current.phaseIndex ?? null
            };
        });

        const assignments = Array.from(this.taskAssignments.entries());
        const results = {};
        for (const [taskId, result] of this.taskResults.entries()) {
            results[taskId] = result;
        }

        const subtasksById = new Map(subtasks.map(task => [task.id, task]));
        const completionRecords = Array.from(this.completedTasks).map(taskId => {
            const task = subtasksById.get(taskId);
            if (!task) {
                return null;
            }
            return {
                taskId,
                attemptId: task.attemptId,
                agentId: task.lastAssignedAgent,
                completedAt: Number(task.completedAt || timestamp),
                term,
                dagVersion: this.dagVersion,
                result: Object.prototype.hasOwnProperty.call(results, taskId) ? results[taskId] : null
            };
        }).filter(Boolean);

        return {
            schemaVersion: 1,
            globalTaskId: this.currentGlobalTask.id,
            globalTask: this.currentGlobalTask,
            term,
            dagVersion: this.dagVersion,
            subtasks,
            completedTaskIds: Array.from(this.completedTasks),
            completionEvidence: {
                schemaVersion: 1,
                records: completionRecords
            },
            uncompletedTaskIds: Array.from(this.uncompletedTasks),
            activeTaskIds: Array.from(this.activeTaskIds),
            activeTaskMetadata: Array.from(this.activeTaskMetadata.entries()),
            assignments,
            results,
            phaseContext: this.currentPhaseContext || null,
            phaseHistory: Array.isArray(this.phaseHistory) ? this.phaseHistory : [],
            lastGlobalCompletionCheck: this.lastGlobalCompletionCheck || null,
            timestamp
        };
    }

    async _broadcastTaskState() {
        const state = this._serializeTaskState();
        if (!state) {
            this._log('No task state to broadcast (no active subtasks)', 'DEBUG');
            return;
        }

        try {
            this.pendingHandoffState = state;
            if (this.dataLogger?.isActive) {
                this.dataLogger.logEvent(this.dataLogger.eventTypes.HANDOFF_SEND, {
                    globalTaskId: state.globalTaskId,
                    completedCount: state.completedTaskIds.length,
                    activeCount: state.activeTaskIds.length
                });
            }
            await this.messageProtocol.sendMessage('tsh', 'task', {
                handoff: state,
                from: this.agentId,
                term: state.term
            });
            this._log(`Broadcasted task state handoff: ${state.subtasks.length} subtasks, ${state.completedTaskIds.length} completed`, 'INFO');
        } catch (error) {
            this._log(`Error broadcasting task state: ${error.message}`, 'ERROR');
        }
    }

    _handleTaskStateHandoff(data, from) {
        const payload = this._normalizeTaskMessage(data);
        const handoff = payload.handoff || data?.handoff;

        if (payload.term != null && Number(payload.term) !== Number(handoff?.term)) {
            this._log(`Invalid task state handoff from ${from}: envelope term does not match handoff term`, 'WARN');
            return;
        }

        const validationError = this._getHandoffValidationError(handoff);
        if (validationError) {
            this._log(`Ignoring invalid task state handoff from ${from}: ${validationError}`, 'WARN');
            return;
        }

        if (this.pendingHandoffState) {
            const current = this.pendingHandoffState;
            const isOlder = handoff.term < current.term
                || (handoff.term === current.term && handoff.dagVersion < current.dagVersion)
                || (handoff.term === current.term
                    && handoff.dagVersion === current.dagVersion
                    && handoff.timestamp <= current.timestamp);
            if (isOlder) {
                this._log(`Ignoring older task state handoff from ${from}`, 'DEBUG');
                return;
            }
        }

        this.pendingHandoffState = handoff;
        if (this.dataLogger?.isActive) {
            this.dataLogger.logEvent(this.dataLogger.eventTypes.HANDOFF_RECV, {
                globalTaskId: handoff.globalTaskId,
                completedCount: handoff.completedTaskIds?.length || 0,
                activeCount: handoff.activeTaskIds?.length || 0,
                term: handoff.term,
                dagVersion: handoff.dagVersion
            });
        }
        this._log(`Stored task state handoff from agent ${from}: ${handoff.subtasks.length} subtasks, ${handoff.completedTaskIds?.length || 0} completed, ${handoff.activeTaskIds?.length || 0} active`, 'INFO');
    }

    _getHandoffValidationError(handoff, options = {}) {
        if (!handoff || handoff.schemaVersion !== 1 || !handoff.globalTaskId || !Array.isArray(handoff.subtasks) || handoff.subtasks.length === 0) {
            return 'missing or unsupported required fields';
        }

        const expectedTaskId = options.expectedTaskId ?? this.currentGlobalTask?.id;
        if (!expectedTaskId || String(handoff.globalTaskId) !== String(expectedTaskId)) {
            return `task mismatch: ${handoff.globalTaskId} (current: ${expectedTaskId || 'none'})`;
        }

        const currentTerm = Number(this._getTaskDoneBroadcastTerm());
        const handoffTerm = Number(handoff.term);
        if (!Number.isInteger(handoffTerm) || handoffTerm < 0 || !Number.isInteger(currentTerm) || currentTerm < 0) {
            return 'invalid term';
        }
        if (options.requirePreviousTerm) {
            if (currentTerm <= 0 || handoffTerm !== currentTerm - 1) {
                return `term ${handoffTerm} cannot be restored in term ${currentTerm}`;
            }
        } else if (handoffTerm > currentTerm || handoffTerm < Math.max(0, currentTerm - 1)) {
            return `stale or future term ${handoffTerm} (current: ${currentTerm})`;
        }

        if (!Number.isInteger(handoff.dagVersion) || handoff.dagVersion < 0) {
            return 'invalid DAG version';
        }
        if (!Number.isFinite(handoff.timestamp) || handoff.timestamp <= 0) {
            return 'invalid timestamp';
        }

        const taskIds = new Set();
        for (const task of handoff.subtasks) {
            if (!task?.id || taskIds.has(task.id)) {
                return 'invalid or duplicate subtask ID';
            }
            taskIds.add(task.id);
        }

        const completedTaskIds = Array.isArray(handoff.completedTaskIds) ? handoff.completedTaskIds : null;
        const uncompletedTaskIds = Array.isArray(handoff.uncompletedTaskIds) ? handoff.uncompletedTaskIds : null;
        const activeTaskIds = Array.isArray(handoff.activeTaskIds) ? handoff.activeTaskIds : null;
        if (!completedTaskIds || !uncompletedTaskIds || !activeTaskIds) {
            return 'invalid task-state ID lists';
        }
        for (const taskId of [...completedTaskIds, ...uncompletedTaskIds, ...activeTaskIds]) {
            if (!taskIds.has(taskId)) {
                return `state references unknown subtask ${taskId}`;
            }
        }

        const evidence = handoff.completionEvidence;
        if (evidence?.schemaVersion !== 1 || !Array.isArray(evidence.records)) {
            return 'missing or unsupported completion-evidence schema';
        }

        const completedIdSet = new Set(completedTaskIds);
        const evidenceIds = new Set();
        for (const record of evidence.records) {
            const task = handoff.subtasks.find(candidate => candidate.id === record?.taskId);
            if (!task || evidenceIds.has(record.taskId) || !completedIdSet.has(record.taskId)) {
                return 'completion evidence does not match completed subtasks';
            }
            if (record.term !== handoff.term || record.dagVersion !== handoff.dagVersion) {
                return `completion evidence for ${record.taskId} has the wrong term or DAG version`;
            }
            if (!record.attemptId
                || !record.agentId
                || !Number.isFinite(record.completedAt)
                || record.completedAt <= 0
                || !Object.prototype.hasOwnProperty.call(record, 'result')
                || record.result == null
                || (typeof record.result === 'object' && record.result.completed === false)) {
                return `completion evidence for ${record.taskId} is incomplete`;
            }
            if (task.status !== 'completed') {
                return `completion evidence for non-completed subtask ${record.taskId}`;
            }
            if (record.attemptId && task.attemptId && String(record.attemptId) !== String(task.attemptId)) {
                return `completion evidence attempt mismatch for ${record.taskId}`;
            }
            evidenceIds.add(record.taskId);
        }
        if (evidenceIds.size !== completedIdSet.size) {
            return 'completed subtasks are missing completion evidence';
        }

        if (Array.isArray(handoff.assignments)) {
            for (const assignment of handoff.assignments) {
                if (!Array.isArray(assignment) || assignment.length < 2 || !taskIds.has(assignment[0])) {
                    return 'assignment references an unknown subtask';
                }
            }
        } else {
            return 'invalid assignments';
        }

        return null;
    }

    async _restoreFromHandoff(handoff) {
        try {
            const validationError = this._getHandoffValidationError(handoff, { requirePreviousTerm: true });
            if (validationError) {
                this._log(`Refusing task state handoff restoration: ${validationError}`, 'WARN');
                return false;
            }

            if (handoff.globalTask) {
                this._setCurrentGlobalTask(handoff.globalTask);
            }
            if (handoff.phaseContext) {
                this.currentPhaseContext = handoff.phaseContext;
            }
            if (Array.isArray(handoff.phaseHistory)) {
                this.phaseHistory = handoff.phaseHistory;
            }
            if (handoff.lastGlobalCompletionCheck) {
                this.lastGlobalCompletionCheck = handoff.lastGlobalCompletionCheck;
            }

            this.currentSubtasks = handoff.subtasks;
            this.currentTaskResolved = false;
            this.completedTasks = new Set(handoff.completionEvidence.records.map(record => record.taskId));
            this.uncompletedTasks = new Set(handoff.uncompletedTaskIds || []);
            this.activeTaskIds = new Set(handoff.activeTaskIds || []);
            this.activeTaskMetadata.clear();
            this.consecutiveRecoveriesWithoutProgress = 0;
            this.lastMeaningfulProgressAt = Date.now();

            this.taskAssignments.clear();
            if (Array.isArray(handoff.assignments)) {
                for (const [taskId, agentId] of handoff.assignments) {
                    this.taskAssignments.set(taskId, agentId);
                }
            }

            if (Array.isArray(handoff.activeTaskMetadata)) {
                for (const [taskId, metadata] of handoff.activeTaskMetadata) {
                    if (!this.activeTaskIds.has(taskId)) {
                        continue;
                    }
                    this.activeTaskMetadata.set(taskId, {
                        agentId: metadata?.agentId != null ? String(metadata.agentId) : null,
                        attemptId: metadata?.attemptId != null ? String(metadata.attemptId) : null,
                        assignedAt: Number(metadata?.assignedAt || Date.now()),
                        lastProgressAt: Number(metadata?.lastProgressAt || metadata?.assignedAt || Date.now())
                    });
                }
            }
            for (const taskId of this.activeTaskIds) {
                if (!this.activeTaskMetadata.has(taskId)) {
                    const task = this._getTrackedTask(taskId);
                    this._trackActiveTask(taskId, this.taskAssignments.get(taskId) ?? task?.lastAssignedAgent ?? null, task?.attemptId ?? null);
                }
            }

            this.taskResults.clear();
            if (handoff.results && typeof handoff.results === 'object') {
                for (const [taskId, result] of Object.entries(handoff.results)) {
                    this.taskResults.set(taskId, result);
                }
            }
            for (const record of handoff.completionEvidence.records) {
                this.taskResults.set(record.taskId, record.result);
            }

            this.receivedTasks.clear();
            this.taskIdMap.clear();
            for (const task of this.currentSubtasks) {
                this.receivedTasks.set(task.id, task);
                this.taskIdMap.set(task.id, task);
            }

            this.dagVersion = handoff.dagVersion;
            await this._rebuildTaskGraph(false);

            this._log(`Restored from handoff: ${this.currentSubtasks.length} subtasks, ${this.completedTasks.size} completed, ${this.activeTaskIds.size} active, ${this.uncompletedTasks.size} uncompleted`, 'INFO');
            return true;
        } catch (error) {
            this._log(`Error restoring from handoff: ${error.message}`, 'ERROR');
            return false;
        }
    }

    async _getAgentInventorySnapshot(agentId) {
        try {
            const state = await this.stateManager.getAgentState(agentId);
            return state?.inventory || [];
        } catch (error) {
            return [];
        }
    }

    startLeaderMonitor() {}

    cleanup() {
        this._stopTaskAssignmentCycle();

        if (this.electionManager) {
            this.electionManager.destroy();
            this.electionManager = null;
        }
        this._log('Coordinator cleanup complete', 'INFO');
    }
}

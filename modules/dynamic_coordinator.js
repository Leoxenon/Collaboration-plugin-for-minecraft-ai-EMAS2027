/**
 * Dynamic Coordinator for Collaboration
 *
 * Dynamic mode uses repeated phase elections. Each elected leader decomposes
 * only the next phase, checks whether the global task is done, and triggers a
 * new election if more work remains.
 */

import { ElectionManager } from './election/election_manager.js';
import { AgentCoordinator } from './coordination/agent_coordinator.js';

export class DynamicCoordinator extends AgentCoordinator {
    constructor(stateManager, agentId, prompter, agent, config = {}) {
        super(stateManager, agentId, prompter, agent, config, { logPrefix: 'DynamicCoordinator' });

        this.heartbeatIntervalId = null;
        this.currentPhaseContext = null;
        this.phaseHistory = [];
        this.lastGlobalCompletionCheck = null;
        this.phaseFinalizationInProgress = false;
        this.currentPhaseStartTime = null;
        this.enableRecoveryStallReelection = config.enable_recovery_stall_reelection !== false;

        this.electionManager = new ElectionManager(
            this.stateManager,
            this.agentId,
            prompter,
            { messageProtocol: this.messageProtocol },
            {
                ...(config.election || {}),
                enablePhaseVoting: true
            }
        );

        this.electionManager.onElectionResolved = async (result) => {
            const { task, winnerId, term, phaseVotes = [], electedPhaseContext = null } = result || {};
            const previousLeaderId = this.currentLeaderId;
            const previousState = this.electionState;

            if (!task?.id || !winnerId) {
                return;
            }

            const normalizedWinnerId = String(winnerId);
            const resultKey = `${task.id}:${term || this.electionManager.electionTerm}:${normalizedWinnerId}`;

            if (this.lastElectionResultKey === resultKey && previousLeaderId === normalizedWinnerId) {
                return;
            }

            this._setCurrentGlobalTask(task);
            this._ingestPhaseProgress(task.phaseProgress);
            this._syncElectionState();
            this.lastElectionResultKey = resultKey;

            const electionContext = { term, phaseVotes, electedPhaseContext };
            if (normalizedWinnerId === this.agentId) {
                if (previousLeaderId !== normalizedWinnerId || previousState !== 'leader') {
                    await this.becomeLeader(task, electionContext);
                }
            } else if (previousLeaderId !== normalizedWinnerId || previousState !== 'follower') {
                this.becomeFollower(normalizedWinnerId, `Agent ${normalizedWinnerId}`);
            }
        };

        this.electionManager.onReelection = async (reason = 'unknown') => {
            this._log('Re-election triggered, restarting election cycle for the active task', 'WARN');
            if (this.isLeader && this.currentSubtasks.length > 0) {
                await this._broadcastTaskState();
            }
            this.isLeader = false;
            this._stopTaskAssignmentCycle();
            this._stopHeartbeat();
            this._syncElectionState();
            if (this.currentGlobalTask?.id) {
                await this.startElection(this.currentGlobalTask, reason);
            }
        };

        this.electionManager.onStepDown = async () => {
            this._log('Leader stepped down due to newer election term', 'WARN');
            if (this.isLeader && this.currentSubtasks.length > 0) {
                await this._broadcastTaskState();
            }
            this.isLeader = false;
            this._stopTaskAssignmentCycle();
            this._stopHeartbeat();
            this._syncElectionState();
        };

        this._syncElectionState();
    }

    async _handleElectionMessage(type, data, from) {
        switch (type) {
            case 'es':
                await this.electionManager._handleElectionStart(data, from);
                this._syncElectionState();
                break;
            case 'c':
                this.electionManager._handleElectionCandidacy({ ...data, f: from });
                break;
            case 'vote_cast':
                this.electionManager._handleVoteCast({ ...data, f: from });
                break;
            case 'state_request':
                await this.electionManager._handleStateRequest(data, from);
                break;
            case 'state_response':
                await this.electionManager._handleStateResponse(data, from);
                break;
            case 'leader_step_down':
                this.electionManager._handleLeaderStepDown({ ...data, f: from });
                this._syncElectionState();
                break;
            case 'lh': {
                const hbTerm = data?.term ?? 0;
                if (hbTerm >= (this.electionManager.electionTerm || 0)) {
                    this.electionManager.leaderHeartbeat = Date.now();
                } else {
                    this._log(`Ignoring heartbeat from stale term ${hbTerm} (current: ${this.electionManager.electionTerm})`, 'DEBUG');
                }
                this._syncElectionState();
                break;
            }
            case 'er': {
                const winnerId = String(data?.winnerId ?? data?.winner ?? '');
                const task = data?.task || this.currentGlobalTask;
                const term = data?.term || this.electionManager.electionTerm || 0;
                const previousLeaderId = this.currentLeaderId;
                const resultKey = task?.id && winnerId ? `${task.id}:${term}:${winnerId}` : null;

                if (resultKey && this.lastElectionResultKey === resultKey && previousLeaderId === winnerId) {
                    this._log(`Ignoring duplicate election result for ${resultKey}`, 'DEBUG');
                    break;
                }

                this.electionManager._handleElectionResult(data, from);
                this._syncElectionState();

                if (!task?.id || !winnerId) break;
                this._setCurrentGlobalTask(task);
                this._ingestPhaseProgress(task.phaseProgress);
                this.lastElectionResultKey = resultKey || this.lastElectionResultKey;
                break;
            }
        }
    }

    _handlePhaseProgress(data, from) {
        const payload = this._normalizeTaskMessage(data);
        if (!payload?.globalTaskId || payload.globalTaskId !== this.currentGlobalTask?.id) {
            return;
        }

        this._ingestPhaseProgress(payload.phaseProgress);
        if (payload.globalTask) {
            this._setCurrentGlobalTask({
                ...payload.globalTask,
                phaseProgress: this._buildPhaseProgressSnapshot()
            });
        }
        this._log(`Received phase progress update from ${from || payload.from || 'unknown'}`, 'INFO');
    }

    _syncElectionState() {
        const state = this.electionManager?.getState?.() || {};
        this.electionState = state.electionState || 'idle';
        this.currentLeaderId = state.currentLeaderId != null ? String(state.currentLeaderId) : null;
        this.currentLeaderName = state.currentLeaderName || null;
        if (state.currentTask) {
            this._setCurrentGlobalTask(state.currentTask);
            this._ingestPhaseProgress(state.currentTask.phaseProgress);
        }
        this.isLeader = this.currentLeaderId === this.agentId && this.electionState === 'leader';
    }

    getElectionState() {
        return this.electionManager ? this.electionManager.getState() : super.getElectionState();
    }

    async startElection(globalTask, reason = 'initial') {
        try {
            const taskForElection = await this._buildTaskForPhaseElection(globalTask);
            this._setCurrentGlobalTask(taskForElection);
            this.currentTaskResolved = false;
            this.phaseFinalizationInProgress = false;
            this.lastElectionResultKey = null;
            await this.electionManager.startElection(taskForElection, reason);
            this._syncElectionState();
        } catch (error) {
            this._log(`Error starting election: ${error.message}`, 'ERROR');
            throw error;
        }
    }

    async becomeLeader(task, electionContext = {}) {
        await this.electionManager.becomeLeader(task);
        this._syncElectionState();
        this.isLeader = true;
        this._setCurrentGlobalTask(task);
        this._ingestPhaseProgress(task.phaseProgress);
        this.currentLeaderName = this.stateManager.agent.name;
        this.taskStartTime = this.taskStartTime || Date.now();
        this.currentPhaseStartTime = Date.now();

        this._startHeartbeat();

        if (this.pendingHandoffState && this.pendingHandoffState.globalTaskId === task.id && this._handoffHasActiveDag(this.pendingHandoffState)) {
            const restored = await this._restoreFromHandoff(this.pendingHandoffState);
            this.pendingHandoffState = null;
            if (restored) {
                this._log('Restored task progress from previous leader handoff', 'INFO');
                await this._handleLeaderTakeover();
                this._startTaskAssignmentCycle();
                await this._handleTaskAssignmentCycle();
                return;
            }
            this._log('Handoff restoration failed, falling back to fresh phase decomposition', 'WARN');
        }
        this.pendingHandoffState = null;

        this.currentPhaseContext = this._buildLeaderPhaseContext(task, electionContext);
        this.currentGlobalTask = {
            ...this.currentGlobalTask,
            status: 'in_progress',
            currentPhaseContext: this.currentPhaseContext,
            phaseProgress: this._buildPhaseProgressSnapshot()
        };

        this._log(
            `Leading phase ${this.currentPhaseContext.phaseIndex}: ${this.currentPhaseContext.name} - ${this.currentPhaseContext.goal}`,
            'INFO'
        );
        await this._prepareTaskExecution(this.currentGlobalTask, {
            phaseContext: this.currentPhaseContext,
            phaseProgress: this.currentGlobalTask.phaseProgress
        });
        this._startTaskAssignmentCycle();
        await this._handleTaskAssignmentCycle();
    }

    async _afterTaskRecovered(taskId) {
        const threshold = Number(this.electionManager?.failureThreshold || 0);
        if (!this.isLeader || !this.currentGlobalTask?.id || threshold <= 0) {
            return;
        }

        if (!this.enableRecoveryStallReelection) {
            return;
        }

        if (this.consecutiveRecoveriesWithoutProgress < threshold) {
            return;
        }

        this._log(`Recovered ${this.consecutiveRecoveriesWithoutProgress} times without task completion; triggering re-election from leader for ${taskId}`, 'WARN');
        await this._triggerLeaderReelection('recovery_stall');
    }

    async _triggerLeaderReelection(reason = 'recovery_stall') {
        if (!this.isLeader || !this.currentGlobalTask?.id) {
            return;
        }

        if (this.currentSubtasks.length > 0) {
            await this._broadcastTaskState();
        }

        await this.messageProtocol.sendMessage('leader_step_down', 'election', {
            from: this.agentId,
            timestamp: Date.now(),
            reason
        });

        this.isLeader = false;
        this._stopTaskAssignmentCycle();
        this._stopHeartbeat();
        this.electionManager.electionState = 'idle';
        this.electionManager.currentLeaderId = null;
        this.electionManager.currentLeaderName = null;
        this._syncElectionState();
        await this.startElection(this.currentGlobalTask, reason);
    }

    becomeFollower(leaderId, leaderName) {
        this._stopTaskAssignmentCycle();
        this._stopHeartbeat();

        this.electionManager.becomeFollower(String(leaderId), leaderName);
        this._syncElectionState();
        this.isLeader = false;
    }

    async _finalizeTaskIfDone() {
        if (this.phaseFinalizationInProgress) {
            return;
        }

        const terminal = this._getDagTerminalResult();
        if (!terminal) {
            return;
        }

        this.phaseFinalizationInProgress = true;
        this.currentTaskResolved = true;
        try {
            if (terminal.status === 'failed') {
                this._completeTaskFromTerminalResult(terminal);
                return;
            }

            const phaseResult = this._buildPhaseResult(terminal);
            const completion = await this._checkGlobalTaskCompletionAfterPhase(phaseResult);
            this.lastGlobalCompletionCheck = completion;

            if (completion.completed) {
                this._recordCompletedPhase(phaseResult, completion);
                terminal.result = {
                    ...terminal.result,
                    phaseHistory: [...this.phaseHistory],
                    globalCompletionCheck: completion
                };
                this._completeTaskFromTerminalResult(terminal);
                return;
            }

            this._recordCompletedPhase(phaseResult, completion);
            await this._broadcastPhaseProgress(phaseResult, completion);
            await this._startNextPhaseElection(completion);
        } catch (error) {
            this._log(`Phase finalization failed: ${error.message}`, 'ERROR');
            this.currentTaskResolved = false;
        } finally {
            this.phaseFinalizationInProgress = false;
        }
    }

    _buildPhaseResult(terminal) {
        const phase = this.currentPhaseContext || {
            phaseId: `${this.currentGlobalTask?.id || 'task'}_phase_unknown`,
            phaseIndex: this.phaseHistory.length + 1,
            name: 'unknown_phase',
            goal: this.currentGlobalTask?.requirement || this.currentGlobalTask?.description || ''
        };

        return {
            phaseId: phase.phaseId,
            phaseIndex: phase.phaseIndex,
            name: phase.name,
            goal: phase.goal,
            exitCondition: phase.exitCondition || '',
            leaderId: this.agentId,
            leaderName: this.stateManager.agent.name,
            completedSubtasks: Array.from(this.completedTasks),
            subtaskCount: this.currentSubtasks.length,
            results: Object.fromEntries(this.taskResults),
            startedAt: this.currentPhaseStartTime || this.taskStartTime,
            endedAt: terminal.endTime,
            duration: this.currentPhaseStartTime ? terminal.endTime - this.currentPhaseStartTime : terminal.duration,
            summary: `Phase ${phase.name} completed by agent ${this.agentId}`
        };
    }

    async _checkGlobalTaskCompletionAfterPhase(phaseResult) {
        const environmentState = await this._getTaskEnvironmentState(this.currentGlobalTask);
        const agentStates = await this._getAgentStatesSnapshot(this.currentGlobalTask);
        const teamSnapshot = this._summarizeTeamForPhaseProgress(agentStates);
        const resourceCompletion = this._checkTeamResourceCompletion(this.currentGlobalTask, teamSnapshot);
        if (resourceCompletion) {
            return resourceCompletion;
        }

        if (!this.prompter?.chat_model?.sendRequest) {
            return {
                completed: false,
                reason: 'No LLM completion checker available',
                nextPhaseHint: ''
            };
        }

        const prompt = `You are judging whether a Minecraft multi-agent GLOBAL task is complete after one dynamic leadership phase.

Be strict. A phase finishing is not enough unless the final global outcome is actually achieved.

## Global task
${JSON.stringify({
    id: this.currentGlobalTask?.id,
    name: this.currentGlobalTask?.name,
    requirement: this.currentGlobalTask?.requirement || this.currentGlobalTask?.description || ''
})}

## Completed phase history
${JSON.stringify([...this.phaseHistory, phaseResult])}

## Current phase result
${JSON.stringify(phaseResult)}

## Team state snapshot
${JSON.stringify(teamSnapshot)}

## Environment state
${JSON.stringify(environmentState)}

Return ONLY JSON:
\`\`\`
{"completed":false,"reason":"short reason","evidence":"brief evidence","nextPhaseHint":"what phase should happen next if incomplete"}
\`\`\``;

        try {
            const parsed = this._parseJsonObject(await this.prompter.chat_model.sendRequest([], prompt));
            const completedValue = parsed?.completed;
            const completed = typeof completedValue === 'string'
                ? completedValue.trim().toLowerCase() === 'true'
                : !!completedValue;
            return {
                completed,
                reason: typeof parsed?.reason === 'string' ? parsed.reason.slice(0, 180) : '',
                evidence: typeof parsed?.evidence === 'string' ? parsed.evidence.slice(0, 220) : '',
                nextPhaseHint: typeof parsed?.nextPhaseHint === 'string' ? parsed.nextPhaseHint.slice(0, 220) : ''
            };
        } catch (error) {
            this._log(`Global completion check failed: ${error.message}`, 'WARN');
            return {
                completed: false,
                reason: error.message,
                evidence: '',
                nextPhaseHint: ''
            };
        }
    }

    _checkTeamResourceCompletion(task, teamSnapshot = []) {
        const requirementText = [
            task?.requirement,
            task?.description,
            task?.name
        ].filter(Boolean).join(' ');
        const requirement = this._parseResourceCollectionRequirement(requirementText);
        if (!requirement) {
            return null;
        }

        const teamTotal = this._countTeamInventoryItem(teamSnapshot, requirement.item);
        if (teamTotal < requirement.count) {
            return null;
        }

        return {
            completed: true,
            reason: `Team already has ${teamTotal}/${requirement.count} ${requirement.item}`,
            evidence: `Summed current inventories across agents for ${requirement.item}.`,
            nextPhaseHint: ''
        };
    }

    _parseResourceCollectionRequirement(text = '') {
        const normalized = String(text || '').toLowerCase();
        if (!/\b(collect|gather|mine|obtain|get)\b/.test(normalized)) {
            return null;
        }
        if (/\b(give|deliver|transfer|bring|hand|supply|craft|smelt|build|place)\b/.test(normalized)) {
            return null;
        }

        const countMatch = normalized.match(/\b(\d+)\b/);
        if (!countMatch) {
            return null;
        }

        const afterCount = normalized.slice(countMatch.index + countMatch[0].length);
        const itemMatch = afterCount.match(/\b([a-z]+(?:_[a-z]+)+)\b/);
        if (!itemMatch) {
            return null;
        }

        return {
            count: Number(countMatch[1]),
            item: itemMatch[1]
        };
    }

    _countTeamInventoryItem(teamSnapshot = [], itemName = '') {
        let total = 0;
        for (const agent of teamSnapshot || []) {
            for (const item of agent?.inventory || []) {
                if (String(item?.name || '').toLowerCase() === itemName) {
                    total += Number(item?.count || 0);
                }
            }
        }
        return total;
    }

    _recordCompletedPhase(phaseResult, completion) {
        const existingIndex = this.phaseHistory.findIndex(phase => phase.phaseId === phaseResult.phaseId);
        const completedPhase = {
            ...phaseResult,
            globalCompletionCheck: completion
        };

        if (existingIndex >= 0) {
            this.phaseHistory[existingIndex] = completedPhase;
        } else {
            this.phaseHistory.push(completedPhase);
        }

        if (this.dataLogger?.isActive) {
            this.dataLogger.logEvent(this.dataLogger.eventTypes.PHASE_COMPLETE || 'phase_complete', {
                taskId: this.currentGlobalTask?.id || null,
                phaseId: completedPhase.phaseId,
                phaseIndex: completedPhase.phaseIndex,
                phaseName: completedPhase.name,
                leaderId: completedPhase.leaderId,
                globalCompleted: !!completion?.completed,
                nextPhaseHint: completion?.nextPhaseHint || ''
            });
        }

        this.currentGlobalTask = {
            ...this.currentGlobalTask,
            status: 'in_progress',
            currentPhaseContext: null,
            phaseProgress: this._buildPhaseProgressSnapshot()
        };
    }

    async _broadcastPhaseProgress(phaseResult, completion) {
        try {
            await this.messageProtocol.sendMessage('pp', 'task', {
                globalTaskId: this.currentGlobalTask.id,
                globalTask: this.currentGlobalTask,
                phaseResult,
                completion,
                phaseProgress: this._buildPhaseProgressSnapshot(),
                from: this.agentId,
                term: this._getTaskDoneBroadcastTerm(),
                timestamp: Date.now()
            });
        } catch (error) {
            this._log(`Failed to broadcast phase progress: ${error.message}`, 'WARN');
        }
    }

    async _startNextPhaseElection(completion) {
        this._log(`Global task incomplete after phase; starting next phase election (${completion.reason || 'needs more work'})`, 'INFO');
        this._stopTaskAssignmentCycle();
        this._stopHeartbeat();
        this._resetPhaseDagStateForNextElection();

        this.isLeader = false;
        this.electionManager.electionState = 'idle';
        this.electionManager.currentLeaderId = null;
        this.electionManager.currentLeaderName = null;
        this.electionManager.currentTask = this.currentGlobalTask;
        this.electionManager.electionInProgress = false;
        this.electionManager._stopLeaderMonitor();
        this.electionState = 'idle';
        this.currentLeaderId = null;
        this.currentLeaderName = null;

        await this.startElection(this.currentGlobalTask, 'phase_boundary');
    }

    _resetPhaseDagStateForNextElection() {
        this.currentPhaseContext = null;
        this.currentPhaseStartTime = null;
        this.currentSubtasks = [];
        this.currentTaskResolved = false;
        this.completedTasks.clear();
        this.uncompletedTasks.clear();
        this.activeTaskIds.clear();
        this.taskAssignments.clear();
        this.activeTaskMetadata.clear();
        this.taskResults.clear();
        this.receivedTasks.clear();
        this.taskIdMap.clear();
        this.pendingHandoffState = null;
        this.dagVersion += 1;
        const decomposer = this.getTaskDecomposer();
        decomposer.taskIdMap.clear();
        decomposer.dependencyGraph.clear();
        decomposer.completedTasks.clear();
    }

    async _buildTaskForPhaseElection(globalTask) {
        const baseTask = globalTask || this.currentGlobalTask || {};
        const phaseProgress = this._buildPhaseProgressSnapshot();
        phaseProgress.teamSnapshot = await this._buildTeamProgressSnapshot(baseTask);
        return {
            ...baseTask,
            status: baseTask.status === 'completed' ? 'completed' : 'in_progress',
            phaseProgress,
            currentPhaseContext: this.currentPhaseContext || null
        };
    }

    _buildLeaderPhaseContext(task, electionContext = {}) {
        const elected = electionContext.electedPhaseContext || {};
        const phaseVotes = Array.isArray(electionContext.phaseVotes) ? electionContext.phaseVotes : [];
        const fallbackPhase = phaseVotes.find(vote => vote?.phase)?.phase || {};
        const phaseIndex = this.phaseHistory.length + 1;
        const term = electionContext.term || this.electionManager?.electionTerm || phaseIndex;

        return {
            phaseId: `${task.id}_phase_${phaseIndex}_term_${term}`,
            phaseIndex,
            leaderId: this.agentId,
            leaderName: this.stateManager.agent.name,
            name: elected.name || fallbackPhase.name || `phase_${phaseIndex}`,
            goal: elected.goal || fallbackPhase.goal || task.requirement || task.description || task.name,
            exitCondition: elected.exitCondition || fallbackPhase.exitCondition || 'The elected phase goal is complete.',
            reason: elected.reason || fallbackPhase.reason || '',
            phaseVotes,
            previousProgress: task.phaseProgress || this._buildPhaseProgressSnapshot()
        };
    }

    _buildPhaseProgressSnapshot() {
        return {
            completedPhaseCount: this.phaseHistory.length,
            completedPhases: this.phaseHistory.map(phase => ({
                phaseId: phase.phaseId,
                phaseIndex: phase.phaseIndex,
                name: phase.name,
                goal: phase.goal,
                leaderId: phase.leaderId,
                completedSubtasks: phase.completedSubtasks || [],
                globalCompletionCheck: phase.globalCompletionCheck || null
            })),
            currentPhase: this.currentPhaseContext,
            lastGlobalCompletionCheck: this.lastGlobalCompletionCheck,
            recentSubtasks: this.currentSubtasks.slice(-8).map(task => ({
                id: task.id,
                name: task.name,
                status: this.getTaskDecomposer().taskIdMap.get(task.id)?.status || task.status,
                phaseId: task.phaseId || null
            }))
        };
    }

    async _buildTeamProgressSnapshot(task) {
        const agentStates = await this._getAgentStatesSnapshot(task);
        return this._summarizeTeamForPhaseProgress(agentStates);
    }

    _summarizeTeamForPhaseProgress(agentStates) {
        const entries = agentStates instanceof Map
            ? Array.from(agentStates.entries()).map(([agentId, state]) => ({ agentId, state }))
            : Object.entries(agentStates || {}).map(([agentId, state]) => ({ agentId, state }));

        return entries.map(({ agentId, state }) => ({
            agentId: String(agentId),
            position: state?.position || null,
            inventory: Array.isArray(state?.inventory)
                ? state.inventory.slice(0, 10).map(item => ({
                    name: item?.name || 'unknown',
                    count: Number(item?.count ?? 0)
                }))
                : [],
            equipment: state?.equipment || {},
            currentGoal: state?.currentGoal || '',
            taskProgress: state?.taskProgress || {},
            sharedInfo: state?.sharedInfo || '',
            leadershipAdvantage: state?.leadershipAdvantage || ''
        }));
    }

    _ingestPhaseProgress(phaseProgress = null) {
        if (!phaseProgress || typeof phaseProgress !== 'object') {
            return;
        }

        const incomingPhases = Array.isArray(phaseProgress.completedPhases)
            ? phaseProgress.completedPhases
            : [];
        for (const incoming of incomingPhases) {
            if (!incoming?.phaseId) {
                continue;
            }
            const existingIndex = this.phaseHistory.findIndex(phase => phase.phaseId === incoming.phaseId);
            if (existingIndex >= 0) {
                this.phaseHistory[existingIndex] = {
                    ...this.phaseHistory[existingIndex],
                    ...incoming
                };
            } else {
                this.phaseHistory.push(incoming);
            }
        }

        this.phaseHistory.sort((left, right) => Number(left.phaseIndex || 0) - Number(right.phaseIndex || 0));
        this.lastGlobalCompletionCheck = phaseProgress.lastGlobalCompletionCheck || this.lastGlobalCompletionCheck;
    }

    _handoffHasActiveDag(handoff) {
        if (!handoff || !Array.isArray(handoff.subtasks) || handoff.subtasks.length === 0) {
            return false;
        }
        const unfinished = handoff.subtasks.some(task => task.status !== 'completed' && task.status !== 'failed');
        const active = Array.isArray(handoff.activeTaskIds) && handoff.activeTaskIds.length > 0;
        const uncompleted = Array.isArray(handoff.uncompletedTaskIds) && handoff.uncompletedTaskIds.length > 0;
        return unfinished || active || uncompleted;
    }

    _startHeartbeat() {
        if (this.heartbeatIntervalId) {
            clearInterval(this.heartbeatIntervalId);
        }

        this.heartbeatIntervalId = setInterval(async () => {
            if (!this.isLeader || this.electionManager?.electionState !== 'leader') {
                return;
            }
            try {
                await this.electionManager.sendHeartbeat();
            } catch (error) {
                this._log(`Error sending heartbeat: ${error.message}`, 'ERROR');
            }
        }, this.electionManager?.heartbeatInterval || 5000);
    }

    _stopHeartbeat() {
        if (this.heartbeatIntervalId) {
            clearInterval(this.heartbeatIntervalId);
            this.heartbeatIntervalId = null;
        }
    }

    _canRunLeaderLoop() {
        return this.isLeader && this.electionManager?.electionState === 'leader';
    }

    _afterTaskFinalize() {
        this._stopHeartbeat();
    }

    _resetLeadershipState() {
        this.isLeader = false;
        if (this.electionManager) {
            this.electionManager.electionState = 'idle';
            this.electionManager.currentLeaderId = null;
            this.electionManager.currentLeaderName = null;
            this.electionManager.currentTask = null;
            this.electionManager._stopLeaderMonitor();
        }
        this._syncElectionState();
    }

    _resetCoordinationState() {
        super._resetCoordinationState();
        this.currentPhaseContext = null;
        this.phaseHistory = [];
        this.lastGlobalCompletionCheck = null;
        this.phaseFinalizationInProgress = false;
        this.currentPhaseStartTime = null;
    }

    cleanup() {
        this._stopHeartbeat();
        super.cleanup();
    }
}

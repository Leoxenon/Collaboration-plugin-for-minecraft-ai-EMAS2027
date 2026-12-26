/**
 * Static Coordinator for Collaboration Plugin
 *
 * Static mode fixes one leader for the whole task while repeating the same
 * phase-boundary evidence and voting pipeline used by dynamic coordination.
 * Later rounds choose the next phase but cannot transfer authority.
 */

import { ElectionManager } from './election/election_manager.js';
import { AgentCoordinator } from './coordination/agent_coordinator.js';

export class StaticCoordinator extends AgentCoordinator {
    constructor(stateManager, agentId, prompter, agent, config = {}) {
        super(stateManager, agentId, prompter, agent, config, { logPrefix: 'StaticCoordinator' });

        this.config = {
            ...this.config,
            fixedLeaderId: config.fixedLeaderId != null ? String(config.fixedLeaderId) : null
        };

        // taskLeaderId is the task-level invariant. ElectionManager's
        // currentLeaderId is intentionally transient while a phase election is
        // running, whereas this value never changes between task start/reset.
        this.taskLeaderId = this.config.fixedLeaderId ? String(this.config.fixedLeaderId) : null;

        this.electionManager = new ElectionManager(
            this.stateManager,
            this.agentId,
            prompter,
            { messageProtocol: this.messageProtocol },
            {
                ...(config.election || {}),
                enableLeaderMonitoring: false,
                enablePhaseVoting: true,
                forcedWinnerId: this.taskLeaderId
            }
        );

        this.currentLeaderId = this.taskLeaderId;
        this.currentLeaderName = this.currentLeaderId === this.agentId ? this.stateManager.agent.name : null;
        this.isLeader = this.currentLeaderId === this.agentId;
        this.currentPhaseContext = null;
        this.phaseHistory = [];
        this.lastGlobalCompletionCheck = null;
        this.phaseFinalizationInProgress = false;
        this.currentPhaseStartTime = null;

        this.electionManager.onElectionResolved = async (result) => {
            const {
                task,
                winnerId,
                electionState,
                term,
                phaseVotes = [],
                electedPhaseContext = null
            } = result || {};

            if (!task?.id || winnerId == null) {
                return;
            }

            const normalizedWinnerId = String(winnerId);
            const resultKey = `${task.id}:${term || this.electionManager.electionTerm}:${normalizedWinnerId}`;
            if (this.lastElectionResultKey === resultKey) {
                return;
            }

            this._setCurrentGlobalTask(task);
            this._ingestPhaseProgress(task.phaseProgress);
            this._syncElectionState();
            this.lastElectionResultKey = resultKey;

            if (!this.taskLeaderId) {
                this.taskLeaderId = normalizedWinnerId;
            }
            if (normalizedWinnerId !== this.taskLeaderId) {
                this._log(
                    `Ignoring invalid static authority transfer ${this.taskLeaderId} -> ${normalizedWinnerId}`,
                    'ERROR'
                );
                return;
            }
            this.electionManager.setForcedWinnerId(this.taskLeaderId);

            if (normalizedWinnerId === this.agentId && electionState === 'leader') {
                this._log(
                    `Static leader ${this.taskLeaderId} resolved phase ${this.phaseHistory.length + 1}; starting shared coordinator flow`,
                    'INFO'
                );
                await this._beginLeaderExecution(task, { term, phaseVotes, electedPhaseContext });
            }
        };

        this._log(`StaticCoordinator initialized with leader: ${this.currentLeaderId || 'unassigned'} (isLeader: ${this.isLeader})`, 'INFO');
    }

    async _beginLeaderExecution(task, electionContext = {}) {
        this._setCurrentGlobalTask(task);
        this.currentTaskResolved = false;
        this.taskStartTime = this.taskStartTime || Date.now();
        this.currentPhaseContext = this._buildStaticPhaseContext(task, electionContext);
        this.currentPhaseStartTime = Date.now();
        this.currentGlobalTask = {
            ...this.currentGlobalTask,
            status: 'in_progress',
            currentPhaseContext: this.currentPhaseContext,
            phaseProgress: this._buildPhaseProgressSnapshot()
        };
        await this._prepareTaskExecution(this.currentGlobalTask, {
            phaseContext: this.currentPhaseContext,
            phaseProgress: this.currentGlobalTask.phaseProgress
        });
        this._startTaskAssignmentCycle();
        await this._handleTaskAssignmentCycle();
    }

    async startElection(globalTask, reason = 'initial') {
        try {
            this._log(
                `Starting static phase election for: ${globalTask?.id || 'unknown'} (locked leader: ${this.taskLeaderId || 'select at task start'})`,
                'INFO'
            );
            const taskForElection = await this._buildTaskForPhaseElection(globalTask);
            this._setCurrentGlobalTask(taskForElection);
            this.currentTaskResolved = false;
            this.phaseFinalizationInProgress = false;
            this.lastElectionResultKey = null;
            this.electionManager.setForcedWinnerId(this.taskLeaderId);
            await this.electionManager.startElection(taskForElection, reason);
            this._syncElectionState();
        } catch (error) {
            this._log(`Error starting static phase election: ${error.message}`, 'ERROR');
            throw error;
        }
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
            case 'er': {
                this.electionManager._handleElectionResult(data, from);
                this.electionManager._stopLeaderMonitor();
                this._syncElectionState();

                const winnerId = String(data?.winnerId ?? data?.winner ?? '');
                if (data?.task) {
                    this._setCurrentGlobalTask(data.task);
                }
                if (!winnerId || !this.currentGlobalTask?.id) return;

                if (winnerId === this.agentId) {
                    this._log(`Static leader elected for task ${this.currentGlobalTask.id}; shared coordinator flow will handle execution`, 'INFO');
                } else {
                    this._log(`Agent ${this.agentId} is follower, waiting for assignments from elected leader ${winnerId}`, 'INFO');
                }
                break;
            }
            case 'lh':
                break;
        }
    }

    _syncElectionState() {
        const state = this.electionManager?.getState?.() || {};
        this.electionState = state.electionState || 'idle';
        this.currentLeaderId = state.currentLeaderId != null
            ? String(state.currentLeaderId)
            : (this.taskLeaderId || this.currentLeaderId);
        this.currentLeaderName = state.currentLeaderName || this.currentLeaderName;
        if (state.currentTask) {
            this._setCurrentGlobalTask(state.currentTask);
            this._ingestPhaseProgress(state.currentTask.phaseProgress);
        }
        this.isLeader = this.currentLeaderId === this.agentId && this.electionState === 'leader';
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
        this._log(`Received static phase progress update from ${from || payload.from || 'unknown'}`, 'INFO');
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
            await this._startNextStaticPhase(completion);
        } catch (error) {
            this._log(`Static phase finalization failed: ${error.message}`, 'ERROR');
            this.currentTaskResolved = false;
        } finally {
            this.phaseFinalizationInProgress = false;
        }
    }

    _buildStaticPhaseContext(task, electionContext = {}) {
        const elected = electionContext.electedPhaseContext || {};
        const phaseVotes = Array.isArray(electionContext.phaseVotes) ? electionContext.phaseVotes : [];
        const fallbackPhase = phaseVotes.find(vote => vote?.phase)?.phase || {};
        const phaseIndex = this.phaseHistory.length + 1;
        const term = electionContext.term || this.electionManager?.electionTerm || phaseIndex;
        return {
            phaseId: `${task.id}_static_phase_${phaseIndex}_term_${term}`,
            phaseIndex,
            leaderId: this.taskLeaderId || this.agentId,
            leaderName: this.currentLeaderName || this.stateManager.agent.name,
            name: elected.name || fallbackPhase.name || (phaseIndex === 1 ? 'initial_static_phase' : `static_followup_phase_${phaseIndex}`),
            goal: elected.goal || fallbackPhase.goal || task.requirement || task.description || task.name,
            exitCondition: elected.exitCondition || fallbackPhase.exitCondition || 'The elected phase goal is complete.',
            reason: elected.reason || fallbackPhase.reason || '',
            phaseVotes,
            previousProgress: task.phaseProgress || this._buildPhaseProgressSnapshot()
        };
    }

    _buildPhaseResult(terminal) {
        const phase = this.currentPhaseContext || this._buildStaticPhaseContext(this.currentGlobalTask);
        return {
            phaseId: phase.phaseId,
            phaseIndex: phase.phaseIndex,
            name: phase.name,
            goal: phase.goal,
            exitCondition: phase.exitCondition || '',
            leaderId: this.taskLeaderId || this.agentId,
            leaderName: this.currentLeaderName || this.stateManager.agent.name,
            completedSubtasks: Array.from(this.completedTasks),
            subtaskCount: this.currentSubtasks.length,
            results: Object.fromEntries(this.taskResults),
            startedAt: this.currentPhaseStartTime || this.taskStartTime,
            endedAt: terminal.endTime,
            duration: this.currentPhaseStartTime ? terminal.endTime - this.currentPhaseStartTime : terminal.duration,
            summary: `Static phase ${phase.name} completed by locked leader ${this.taskLeaderId || this.agentId}`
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
                evidence: '',
                nextPhaseHint: ''
            };
        }

        const prompt = `You are judging whether a Minecraft multi-agent STATIC fixed-leader task is complete after one leader phase.

Static mode has one fixed leader. If the global task is incomplete, the team will run another evidence-and-voting round to choose the next phase, but the SAME leader must retain authority.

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
{"completed":false,"reason":"short reason","evidence":"brief evidence","nextPhaseHint":"evidence the next phase-voting round should consider if incomplete"}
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
            this._log(`Static global completion check failed: ${error.message}`, 'WARN');
            return {
                completed: false,
                reason: error.message,
                evidence: '',
                nextPhaseHint: ''
            };
        }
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
                authorityLocked: true,
                electionTerm: this.electionManager?.electionTerm || null,
                phaseVoteCount: Array.isArray(this.currentPhaseContext?.phaseVotes)
                    ? this.currentPhaseContext.phaseVotes.length
                    : 0,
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

    async _startNextStaticPhase(completion) {
        this._log(
            `Global task incomplete after static phase; refreshing team evidence and electing the next phase with leader ${this.taskLeaderId} locked (${completion.reason || 'needs more work'})`,
            'INFO'
        );
        this._stopTaskAssignmentCycle();
        this._resetPhaseDagStateForNextPhase();

        // ElectionManager treats "leader" as a terminal state for a round. Put
        // it back into the idle state while preserving taskLeaderId as the
        // authority invariant for the forced-winner phase election.
        this.isLeader = false;
        this.electionState = 'idle';
        this.currentLeaderId = this.taskLeaderId;
        this.currentLeaderName = this.taskLeaderId === this.agentId
            ? this.stateManager.agent.name
            : `Agent ${this.taskLeaderId}`;
        this.electionManager.electionState = 'idle';
        this.electionManager.currentLeaderId = null;
        this.electionManager.currentLeaderName = null;
        this.electionManager.currentTask = this.currentGlobalTask;
        this.electionManager.electionInProgress = false;
        this.electionManager.setForcedWinnerId(this.taskLeaderId);
        this.electionManager._stopLeaderMonitor();

        await this.startElection(this.currentGlobalTask, 'phase_boundary');
    }

    async _broadcastPhaseProgress(phaseResult, completion) {
        try {
            await this.messageProtocol.sendMessage('pp', 'task', {
                globalTaskId: this.currentGlobalTask.id,
                globalTask: this.currentGlobalTask,
                phaseResult,
                completion,
                phaseProgress: this._buildPhaseProgressSnapshot(),
                lockedLeaderId: this.taskLeaderId,
                from: this.agentId,
                term: this._getTaskDoneBroadcastTerm(),
                timestamp: Date.now()
            });
        } catch (error) {
            this._log(`Failed to broadcast static phase progress: ${error.message}`, 'WARN');
        }
    }

    _resetPhaseDagStateForNextPhase() {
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

    async _buildTaskForPhaseElection(globalTask) {
        const baseTask = globalTask || this.currentGlobalTask || {};
        const phaseProgress = this._buildPhaseProgressSnapshot();
        phaseProgress.teamSnapshot = await this._buildTeamProgressSnapshot(baseTask);
        return {
            ...baseTask,
            status: baseTask.status === 'completed' ? 'completed' : 'in_progress',
            phaseProgress,
            currentPhaseContext: this.currentPhaseContext || null,
            lockedLeaderId: this.taskLeaderId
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

    _resetLeadershipState() {
        this.electionState = 'idle';
        this.isLeader = false;
        this.taskLeaderId = this.config.fixedLeaderId ? String(this.config.fixedLeaderId) : null;
        if (this.electionManager) {
            this.electionManager.electionState = 'idle';
            this.electionManager.currentLeaderId = null;
            this.electionManager.currentLeaderName = null;
            this.electionManager.currentTask = null;
            this.electionManager.electionInProgress = false;
            this.electionManager.setForcedWinnerId(this.taskLeaderId);
            this.electionManager._stopLeaderMonitor();
        }
        this.currentLeaderId = this.taskLeaderId;
        this.currentLeaderName = this.currentLeaderId === this.agentId ? this.stateManager.agent.name : null;
    }

    _resetCoordinationState() {
        super._resetCoordinationState();
        this.currentPhaseContext = null;
        this.phaseHistory = [];
        this.lastGlobalCompletionCheck = null;
        this.phaseFinalizationInProgress = false;
        this.currentPhaseStartTime = null;
        this.lastElectionResultKey = null;
    }

    startLeaderMonitor() {
        this._log('Leader monitoring is disabled because Static never transfers authority', 'INFO');
    }
}

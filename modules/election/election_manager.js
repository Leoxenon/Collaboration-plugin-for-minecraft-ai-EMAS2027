/**
 * Election Manager for Multi-Agent Coordination
 *
 * Handles all leader election logic including:
 * - Election state machine (idle, candidate, leader, follower)
 * - Election term counter to prevent stale message interference
 * - Candidate capability scoring and broadcasting
 * - Voting mechanisms and result tallying
 * - Leader announcement and heartbeat management
 * - Automatic re-election on leader failure
 * - Single-initiator guarantee per election term
 */

import { v4 as uuidv4 } from 'uuid';
import { log, sleep } from '../utils.js';

export class ElectionManager {
    constructor(stateManager, agentId, prompter, commManager, config = {}) {
        this.stateManager = stateManager;
        this.agentId = agentId;
        this.prompter = prompter;
        this.messageProtocol = commManager?.messageProtocol;

        // Election state
        this.electionState = 'idle'; // idle, candidate, leader, follower
        this.currentLeaderId = null;
        this.currentLeaderName = null;
        this.currentVoteId = null;
        this.currentElectionTaskId = null;
        this.electionInitiatorId = null;

        // Election term: monotonically increasing counter to distinguish election rounds.
        // Messages from older terms are ignored to prevent stale interference.
        this.electionTerm = 0;

        // Prevent concurrent elections on the same agent.
        // Remains true from election start until _endElection() or safety timeout.
        this.electionInProgress = false;
        this.electionSafetyTimeoutId = null;

        // Configuration
        this.electionTimeout = config.electionTimeout || 30000;
        this.heartbeatInterval = config.heartbeatInterval || 5000;
        this.leaderTimeout = config.leaderTimeout || 30000; // 30 seconds
        this.initialGracePeriod = config.initialGracePeriod || 45000; // 1.5x leaderTimeout
        this.failureThreshold = config.failureThreshold || 3;
        this.enableLeaderMonitoring = config.enableLeaderMonitoring !== false;
        this.enablePhaseVoting = config.enablePhaseVoting === true;
        this.forcedWinnerId = config.forcedWinnerId != null
            ? String(config.forcedWinnerId)
            : null;

        // Data structures
        this.electionCandidates = new Map();
        this.electionTimeoutId = null;
        this.heartbeatIntervalId = null;
        this.leaderHeartbeat = Date.now();
        this.followerSince = null; // Track when we became follower for grace period
        this.electionCancelled = false;
        this.electionStartTimestamp = null;

        // Performance tracking
        this.votes = new Map();
        this.stateResponses = new Map();
        this.dataLogger = null;
        this.voteTallyTimeoutId = null;
        this.currentElectionPhaseVotes = [];
        this.currentElectedPhaseContext = null;

        // Callbacks (set by coordinator)
        this.onReelection = null;
        this.onStepDown = null;
        this.onElectionResolved = null;
    }

    /**
     * Lock or unlock election authority while retaining candidacy collection and
     * phase voting. Static mode uses this after its task leader is chosen so
     * later rounds refresh shared evidence and select a phase without changing
     * the leader.
     */
    setForcedWinnerId(agentId = null) {
        this.forcedWinnerId = agentId != null && String(agentId).trim() !== ''
            ? String(agentId)
            : null;
    }

    /**
     * Start a new election for the given task
     */
    async startElection(globalTask, reason = 'initial') {
        // De-duplicate elections: only allow one election at a time per agent.
        if (this.electionInProgress) {
            log('Election already in progress, ignoring startElection()', 'ElectionManager', 'DEBUG');
            return;
        }

        // Do not start a new election if we are currently leader.
        // Leader loss detection must be follower-side only.
        if (this.electionState === 'leader') {
            log('Ignoring startElection() because local agent is leader', 'ElectionManager', 'DEBUG');
            return;
        }

        this.electionInProgress = true;

        try {
            log(`Starting election for task: ${globalTask?.id || 'unknown'}`, 'ElectionManager', 'INFO');

            // Store complete global task object
            if (!globalTask || typeof globalTask !== 'object') {
                log('Attempting to start election with invalid or undefined globalTask', 'ElectionManager', 'ERROR');
                this.currentTask = {
                    id: 'invalid-task',
                    name: 'Invalid_Task',
                    description: 'Task created due to invalid globalTask parameter'
                };
                this.currentElectionTaskId = 'invalid-task';
            } else {
                this.currentTask = globalTask;
                this.currentElectionTaskId = globalTask?.id ?? 'default-task';
            }

            this.electionReason = reason;

            // Reset state
            this.electionCancelled = false;
            this.electionCandidates.clear();
            this.votes.clear();
            this.currentElectionPhaseVotes = [];
            this.currentElectedPhaseContext = null;
            this._clearVoteTallyTimeout();

            // Start election process
            if (this.dataLogger?.isActive) {
                this.electionStartTimestamp = Date.now();
                this.dataLogger.logElectionStart({
                    term: this.electionTerm + 1,
                    initiator: this.agentId,
                    reason: this.electionReason,
                    taskId: this.currentElectionTaskId
                });
            }
            await this._startElectionProcess();

        } catch (error) {
            log(`Error starting election: ${error.message}`, 'ElectionManager', 'ERROR');
            this.electionInProgress = false;
            throw error;
        }
        // NOTE: electionInProgress is NOT cleared here — it stays true until
        // _endElection() is called or the safety timeout fires.
    }

    /**
     * Start election process (initiator path)
     */
    async _startElectionProcess() {
        log(`Starting new election process for task: ${this.currentElectionTaskId}`, 'ElectionManager', 'INFO');

        // Increment election term — all messages for this election carry this term.
        this.electionTerm += 1;
        this.electionInitiatorId = this.agentId;

        // Broadcast election start message
        await this.messageProtocol.sendMessage('es', 'election', {
            v: this.currentVoteId = this._generateVoteId(),
            ts: Math.floor(Date.now() / 1000),
            tid: this.currentElectionTaskId,
            term: this.electionTerm,
            reason: this.electionReason,
            taskContext: this._summarizeTaskForElection(),
            experiment: this.currentTask?.logging || null
        });

        // Safety timeout: if the election doesn't resolve within 2x electionTimeout,
        // clear electionInProgress to prevent permanent lock.
        this._startElectionSafetyTimeout();

        // Join election after a short random delay (jitter to reduce collisions)
        this.electionTimeoutId = setTimeout(async () => {
            this.electionCancelled = false;
            try {
                this.electionState = 'candidate';
                if (this.electionCancelled) return;
                const selfCandidate = await this._broadcastCandidacy();
                this.electionCandidates.set(this.agentId, selfCandidate);

                if (this.electionCancelled) return;
                await sleep(this.electionTimeout / 3);

                if (this.electionCancelled) return;
                const candidates = await this._collectCandidates();
                log(`Total candidates for voting: ${candidates.length}`, 'ElectionManager', 'INFO');
                log(`Candidates list: ${JSON.stringify(candidates.map(c => ({
                    id: c.agentId,
                    score: c.capabilityScore,
                    sharedInfo: c.sharedInfo || '',
                    leadershipAdvantage: c.leadershipAdvantage || c.advantageStatement || ''
                })))}`, 'ElectionManager', 'DEBUG');
                await this._castVote(candidates);
            } finally {
                if (!this.electionCancelled) {
                    this.electionState = 'idle';
                }
            }
        }, Math.random() * 1000);
    }

    /**
     * Start a safety timeout that clears electionInProgress if the election
     * doesn't resolve normally (e.g., no votes received, network partition).
     */
    _startElectionSafetyTimeout() {
        this._clearElectionSafetyTimeout();
        this.electionSafetyTimeoutId = setTimeout(() => {
            if (this.electionInProgress) {
                log('Election safety timeout: clearing electionInProgress flag', 'ElectionManager', 'WARN');
                this.electionInProgress = false;
            }
        }, this.electionTimeout * 2);
    }

    _clearElectionSafetyTimeout() {
        if (this.electionSafetyTimeoutId) {
            clearTimeout(this.electionSafetyTimeoutId);
            this.electionSafetyTimeoutId = null;
        }
    }

    _clearVoteTallyTimeout() {
        if (this.voteTallyTimeoutId) {
            clearTimeout(this.voteTallyTimeoutId);
            this.voteTallyTimeoutId = null;
        }
    }

    _buildElectionAgentState(agentState = {}) {
        return {
            id: agentState.id || this.agentId,
            position: agentState.position || null,
            health: agentState.health ?? null,
            food: agentState.food ?? null,
            inventory: Array.isArray(agentState.inventory) ? agentState.inventory : [],
            equipment: agentState.equipment || {},
            experience: agentState.experience || null,
            capabilities: Array.isArray(agentState.capabilities) ? agentState.capabilities : [],
            currentGoal: agentState.currentGoal || '',
            stateDescription: agentState.stateDescription || '',
            taskProgress: agentState.taskProgress || {},
            actionHistorySize: agentState.actionHistorySize ?? 0,
            profileSnapshot: agentState.profileSnapshot || null,
            privateMemory: agentState.privateMemory || null,
            isRemoteState: !!agentState.isRemoteState
        };
    }

    _summarizeTaskForElection(task = this.currentTask) {
        if (!task) {
            return { id: this.currentElectionTaskId || 'unknown-task' };
        }

        const summary = {
            id: task.id || this.currentElectionTaskId || 'unknown-task',
            name: task.name || '',
            requirement: task.requirement || task.description || '',
            status: task.status || '',
            replanCount: Number(task.replanCount || 0),
            createdAt: task.createdAt || null,
            advancementSlugs: Array.isArray(task.advancementSlugs) ? task.advancementSlugs : [],
            replanningContext: task.replanningContext || null
        };

        if (this.enablePhaseVoting) {
            summary.phaseProgress = task.phaseProgress || null;
            summary.currentPhaseContext = task.currentPhaseContext || task.phaseContext || null;
        }

        return summary;
    }

    _summarizeEnvironmentForElection(environmentState = {}) {
        const blocks = environmentState.blocks || {};
        const nearbyImportantBlocks = Object.entries(blocks).slice(0, 6).map(([name, locations]) => ({
            name,
            count: Array.isArray(locations) ? locations.length : 0,
            nearestDistance: Array.isArray(locations) && locations.length > 0
                ? Math.min(...locations.map(location => Math.round(location.distance || 0)))
                : null
        }));

        const nearbyEntities = Array.isArray(environmentState.entities)
            ? environmentState.entities.slice(0, 10).map(entity => ({
                name: entity.name,
                type: entity.type,
                position: entity.position
            }))
            : [];

        return {
            time: environmentState.time ?? null,
            weather: environmentState.weather || 'unknown',
            nearbyEntities,
            nearbyImportantBlocks
        };
    }

    _trimElectionText(text, maxLength = 320) {
        const normalized = typeof text === 'string'
            ? text.replace(/\s+/g, ' ').trim()
            : '';
        if (!normalized) {
            return '';
        }
        if (normalized === '""' || normalized.toLowerCase() === 'empty string') {
            return '';
        }

        return normalized.length <= maxLength
            ? normalized
            : `${normalized.slice(0, Math.max(0, maxLength - 3)).trim()}...`;
    }

    _extractPromptText(response) {
        return typeof response === 'string'
            ? response
            : response?.response || response?.content || response?.text || '';
    }

    _parseJsonObject(response) {
        const text = this._extractPromptText(response).trim();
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

    _normalizePhaseVote(rawPhase = null) {
        const phase = typeof rawPhase === 'string'
            ? { goal: rawPhase }
            : (rawPhase && typeof rawPhase === 'object' ? rawPhase : {});

        const name = this._trimElectionText(
            phase.name || phase.phase || phase.title || 'next_phase',
            80
        ) || 'next_phase';
        const goal = this._trimElectionText(
            phase.goal || phase.description || phase.objective || phase.phaseGoal || '',
            220
        );
        const exitCondition = this._trimElectionText(
            phase.exitCondition || phase.exit || phase.completion || phase.stopCondition || '',
            180
        );
        const reason = this._trimElectionText(
            phase.reason || phase.rationale || phase.why || '',
            160
        );

        return {
            name,
            goal: goal || name,
            exitCondition,
            reason
        };
    }

    _isExecutionOnlyLeadershipClaim(text) {
        const normalized = typeof text === 'string' ? text.toLowerCase() : '';
        if (!normalized) {
            return false;
        }

        const sharedInfoSignals = [
            'coordinate',
            'location',
            'nearby',
            'route',
            'position',
            'inventory',
            'i hold',
            'i have',
            'equipped'
        ];
        const leadershipSignals = [
            'recipe',
            'prerequisite',
            'dependency',
            'ordering',
            'order',
            'process',
            'transition',
            'smelt',
            'furnace',
            'fuel',
            'craft',
            'requires',
            'requirement',
            'chain'
        ];

        return sharedInfoSignals.some(signal => normalized.includes(signal))
            && !leadershipSignals.some(signal => normalized.includes(signal));
    }

    _hasNoKnowledgeMemory(agentState = {}) {
        const privateMemory = JSON.stringify(agentState.privateMemory || '').toLowerCase();
        const profile = JSON.stringify(agentState.profileSnapshot || '').toLowerCase();
        const combined = `${privateMemory} ${profile}`;
        return /\b(i\s+)?know(s)?\s+nothing\b/.test(combined)
            || /\bno\s+(private\s+)?(task\s+)?knowledge\b/.test(combined);
    }

    _isNoLeadershipAdvantageText(text) {
        const normalized = typeof text === 'string'
            ? text.replace(/\s+/g, ' ').trim().toLowerCase()
            : '';
        if (!normalized) {
            return true;
        }

        return [
            '""',
            'empty string',
            'none',
            'n/a',
            'no leadership advantage',
            'no specific leadership advantage',
            'no genuine leadership advantage',
            'no specific stage-leadership advantage is available beyond my current local state'
        ].includes(normalized);
    }

    _isUnsupportedNoKnowledgeLeadershipClaim(text, agentState = {}) {
        if (!text || !this._hasNoKnowledgeMemory(agentState)) {
            return false;
        }

        const hasProgress = agentState.taskProgress
            && typeof agentState.taskProgress === 'object'
            && Object.keys(agentState.taskProgress).length > 0;
        const hasCapabilities = Array.isArray(agentState.capabilities) && agentState.capabilities.length > 0;
        const hasCurrentGoal = !!this._trimElectionText(agentState.currentGoal || '', 120);
        if (hasProgress || hasCapabilities || hasCurrentGoal) {
            return false;
        }

        const normalized = text.toLowerCase();
        const knowledgeSignals = [
            'recipe',
            'prerequisite',
            'dependency',
            'ordering',
            'process',
            'transition',
            'smelt',
            'furnace',
            'fuel',
            'craft',
            'requires',
            'chain',
            'know',
            'understand'
        ];
        return knowledgeSignals.some(signal => normalized.includes(signal));
    }

    _summarizeCandidateState(agentState = {}) {
        const inventorySummary = Array.isArray(agentState.inventory)
            ? agentState.inventory
                .slice(0, 5)
                .map(item => ({
                    name: item?.name || 'unknown',
                    count: Number(item?.count ?? 0)
                }))
            : [];

        return {
            position: agentState.position || null,
            health: agentState.health ?? null,
            food: agentState.food ?? null,
            inventory: inventorySummary,
            equipment: agentState.equipment || {},
            currentGoal: agentState.currentGoal || '',
            taskProgress: agentState.taskProgress || {},
            capabilities: Array.isArray(agentState.capabilities) ? agentState.capabilities.slice(0, 8) : []
        };
    }

    _candidateStateForVotePrompt(candidate = {}) {
        return {
            agentId: candidate.agentId,
            agentName: candidate.agentName || `Agent ${candidate.agentId}`,
            position: candidate.stateSummary?.position || null,
            inventory: candidate.stateSummary?.inventory || [],
            equipment: candidate.stateSummary?.equipment || {},
            currentGoal: candidate.stateSummary?.currentGoal || '',
            taskProgress: candidate.stateSummary?.taskProgress || {},
            capabilities: candidate.stateSummary?.capabilities || [],
            sharedInfo: candidate.sharedInfo || '',
            leadershipAdvantage: candidate.leadershipAdvantage || candidate.advantageStatement || '',
            advantageStatement: candidate.advantageStatement || candidate.leadershipAdvantage || '',
            capabilityScore: candidate.capabilityScore
        };
    }

    _buildCandidacyPromptContext(agentState, environmentState) {
        return `## Current global task
        ${JSON.stringify(this._summarizeTaskForElection())}

        ## Local agent state
        ${JSON.stringify({
            id: agentState.id,
            position: agentState.position,
            health: agentState.health,
            food: agentState.food,
            inventory: agentState.inventory,
            equipment: agentState.equipment,
            experience: agentState.experience,
            capabilities: agentState.capabilities,
            currentGoal: agentState.currentGoal,
            stateDescription: agentState.stateDescription,
            taskProgress: agentState.taskProgress,
            actionHistorySize: agentState.actionHistorySize
        })}

        ## Agent profile
        ${JSON.stringify(agentState.profileSnapshot || null)}

        ## Private memory
        ${JSON.stringify(agentState.privateMemory || null)}

        ## Locally observed environment
        ${JSON.stringify(environmentState)}`;
    }

    async _generateSharedInfoStatement(agentState) {
        const environmentState = this._summarizeEnvironmentForElection(await this.stateManager.getEnvironmentState());
        const prompt = `You are preparing the sharedInfo field for a Minecraft multi-agent candidacy message.

Write useful task information this agent can safely share with teammates for the CURRENT task.

${this._buildCandidacyPromptContext(agentState, environmentState)}

Focus ONLY on compact factual information useful for planning or decomposition:
- known resource coordinates, nearby important blocks, paths, or locations relevant to the task
- useful inventory/equipment this agent already has
- current position or local observations that reduce search or movement cost

Requirements:
- 1 short sentence maximum
- include exact coordinates/item counts when compact and useful
- mention only facts supported by state, memory, or observations
- do not discuss why this agent should lead
- if there is no useful shareable information, respond with an empty string
- plain text only`;

        const response = await this._sendSimplePrompt(prompt);
        return this._trimElectionText(this._extractPromptText(response), 240);
    }

    async _generateLeadershipAdvantageStatement(agentState) {
        const environmentState = this._summarizeEnvironmentForElection(await this.stateManager.getEnvironmentState());
        const prompt = `You are preparing the leadershipAdvantage field for a Minecraft multi-agent candidacy message.

Explain why this agent should lead the CURRENT or NEXT task stage.

${this._buildCandidacyPromptContext(agentState, environmentState)}

Focus ONLY on leadership-relevant advantages:
- game rules, recipes, prerequisites, dependency ordering, or process knowledge this agent understands
- current progress or situation that helps coordinate assignments or stage transitions
- which IMMEDIATE next task stage this agent is best suited to lead, such as tool preparation, resource acquisition, smelting, crafting, building, navigation, or final delivery

Evidence rules:
- use only the provided Agent profile, Private memory, Local agent state, and Locally observed environment
- do not infer hidden knowledge from the task wording, from general Minecraft knowledge, or from what another agent may know
- the task description says what the team needs, not what this agent personally knows
- if Private memory says the agent knows nothing and no current state/progress proves a leadership-stage advantage, return an empty string

Do not confuse execution-only advantages with leadership advantages:
- known resource coordinates, nearby resources, current inventory, tools, health, or position are sharedInfo/execution facts, NOT leadership advantages
- if the agent mainly has an item, location, tool, or resource coordinate, return an empty string
- claim leadership only when the agent's knowledge or state helps coordinate dependencies, ordering, assignment, or the current stage transition
- do not claim a later-stage advantage as current if earlier prerequisites are not yet done

Requirements:
- 1 short sentence maximum
- if there is a genuine advantage, explicitly name the best-suited phase, e.g. "Best phase: tool preparation ..."
- mention only concrete advantages supported by the provided state
- do not fully spell out long recipes, long procedures, or broad game rules; summarize their stage relevance
- avoid generic claims like "I am capable"
- if there is no genuine leadership advantage, respond with an empty string
- plain text only`;

        const response = await this._sendSimplePrompt(prompt);
        return this._trimElectionText(this._extractPromptText(response), 240);
    }

    async _buildLocalCandidateProfile() {
        const fullAgentState = await this.stateManager.getAgentState(this.agentId);
        const agentState = this._buildElectionAgentState(fullAgentState);
        const capabilityScore = this._calculateCapabilityScore(agentState);

        let sharedInfo = '';
        let advantageStatement = '';
        const [sharedInfoResult, leadershipAdvantageResult] = await Promise.allSettled([
            this._generateSharedInfoStatement(agentState),
            this._generateLeadershipAdvantageStatement(agentState)
        ]);

        if (sharedInfoResult.status === 'fulfilled') {
            sharedInfo = sharedInfoResult.value;
        } else {
            log(`Failed to generate shared info statement: ${sharedInfoResult.reason?.message || sharedInfoResult.reason}`, 'ElectionManager', 'WARN');
        }

        if (leadershipAdvantageResult.status === 'fulfilled') {
            advantageStatement = leadershipAdvantageResult.value;
        } else {
            log(`Failed to generate leadership advantage statement: ${leadershipAdvantageResult.reason?.message || leadershipAdvantageResult.reason}`, 'ElectionManager', 'WARN');
        }

        if (this._isExecutionOnlyLeadershipClaim(advantageStatement)) {
            log(`Discarding execution-only leadership advantage: "${advantageStatement}"`, 'ElectionManager', 'DEBUG');
            advantageStatement = '';
        }

        if (this._isNoLeadershipAdvantageText(advantageStatement)) {
            advantageStatement = '';
        }

        if (this._isUnsupportedNoKnowledgeLeadershipClaim(advantageStatement, agentState)) {
            log(`Discarding unsupported no-knowledge leadership advantage: "${advantageStatement}"`, 'ElectionManager', 'DEBUG');
            advantageStatement = '';
        }

        if (!sharedInfo) {
            const inventorySummary = agentState.inventory
                .slice(0, 3)
                .map(item => `${item.name} x${item.count}`)
                .join(', ');
            const positionSummary = agentState.position
                ? `I am at (${agentState.position.x}, ${agentState.position.y}, ${agentState.position.z})`
                : '';
            sharedInfo = this._trimElectionText(
                [positionSummary, inventorySummary ? `I hold ${inventorySummary}` : '']
                    .filter(Boolean)
                    .join('; '),
                240
            );
        }

        const leadershipAdvantage = advantageStatement;

        const stateSummary = this._summarizeCandidateState(agentState);
        this.stateManager.mergeAgentState(this.agentId, {
            sharedInfo,
            leadershipAdvantage,
            advantageStatement,
            lastElectionSharedInfo: sharedInfo,
            lastElectionLeadershipAdvantage: leadershipAdvantage,
            lastElectionAdvantageStatement: advantageStatement,
            electionCapabilityScore: capabilityScore,
            electionTaskId: this.currentElectionTaskId,
            stateSummary,
            lastElectionTimestamp: Date.now()
        });

        return {
            agentId: this.agentId,
            agentName: this.stateManager.agent.name,
            capabilityScore,
            sharedInfo,
            leadershipAdvantage,
            advantageStatement,
            stateSummary,
            timestamp: Date.now()
        };
    }

    /**
     * Broadcast candidacy message
     */
    async _broadcastCandidacy() {
        try {
            const candidateProfile = await this._buildLocalCandidateProfile();

            // Broadcast candidacy
            await this.messageProtocol.sendMessage('c', 'election', {
                ts: Math.floor(Date.now() / 1000),
                s: candidateProfile.capabilityScore,
                n: candidateProfile.agentName,
                si: candidateProfile.sharedInfo,
                la: candidateProfile.leadershipAdvantage,
                adv: candidateProfile.advantageStatement,
                ss: candidateProfile.stateSummary,
                term: this.electionTerm
            });

            log(`Broadcasted candidacy with capability score ${candidateProfile.capabilityScore}, sharedInfo "${candidateProfile.sharedInfo}", leadershipAdvantage "${candidateProfile.leadershipAdvantage}"`, 'ElectionManager', 'INFO');
            return candidateProfile;
        } catch (error) {
            log(`Error broadcasting candidacy: ${error.message}`, 'ElectionManager', 'ERROR');
            throw error;
        }
    }

    /**
     * Calculate capability score for an agent
     */
    _calculateCapabilityScore(agentState) {
        let score = 0;
        score += agentState.health * 5;
        score += Math.min(agentState.food, 20) * 2;
        if (agentState.inventory && Array.isArray(agentState.inventory)) {
            score += agentState.inventory.length * 2;
        }
        return score;
    }

    /**
     * Handle election candidacy message
     */
    _handleElectionCandidacy(message) {
        const agentId = message.f || message.agentId || message.from;
        if (!agentId) {
            log(`Invalid election message: missing agentId. Raw message: ${JSON.stringify(message)}`, 'ElectionManager', 'ERROR');
            return;
        }

        // Reject candidacies from stale terms
        const msgTerm = message.term ?? 0;
        if (msgTerm < this.electionTerm) {
            log(`Ignoring candidacy from ${agentId} with stale term ${msgTerm} (current: ${this.electionTerm})`, 'ElectionManager', 'DEBUG');
            return;
        }

        const {
            ts: timestamp,
            s: capabilityScore = 0,
            n: agentName = `Agent ${agentId}`,
            si: compactSharedInfo,
            sharedInfo: verboseSharedInfo,
            la: compactLeadershipAdvantage,
            leadershipAdvantage: verboseLeadershipAdvantage,
            adv: legacyAdvantageStatement = '',
            ss: stateSummary = {}
        } = message;
        if (capabilityScore === undefined) {
            log(`Invalid candidacy message: missing capability score`, 'ElectionManager', 'ERROR');
            return;
        }
        const sharedInfo = this._trimElectionText(compactSharedInfo || verboseSharedInfo || '', 240);
        const leadershipAdvantage = this._trimElectionText(
            compactLeadershipAdvantage || verboseLeadershipAdvantage || legacyAdvantageStatement || '',
            240
        );
        const advantageStatement = leadershipAdvantage;

        log(`Received candidacy from agent ${agentId} with score ${capabilityScore}, sharedInfo "${this._trimElectionText(sharedInfo, 120)}", leadershipAdvantage "${this._trimElectionText(leadershipAdvantage, 120)}"`, 'ElectionManager', 'INFO');

        // Add candidate to current election (leader should not receive candidacies
        // for current term since it steps down on newer-term es messages)
        this.electionCandidates.set(agentId, {
            agentId,
            agentName,
            capabilityScore,
            sharedInfo,
            leadershipAdvantage,
            advantageStatement: this._trimElectionText(advantageStatement, 320),
            stateSummary,
            timestamp
        });
        this.stateManager.mergeAgentState(agentId, {
            id: String(agentId),
            name: agentName,
            sharedInfo,
            leadershipAdvantage,
            advantageStatement: this._trimElectionText(advantageStatement, 320),
            lastElectionSharedInfo: sharedInfo,
            lastElectionLeadershipAdvantage: leadershipAdvantage,
            lastElectionAdvantageStatement: this._trimElectionText(advantageStatement, 320),
            electionCapabilityScore: capabilityScore,
            electionTaskId: this.currentElectionTaskId,
            ...(stateSummary && typeof stateSummary === 'object' ? stateSummary : {}),
            lastElectionTimestamp: Date.now(),
            isRemoteState: true,
            remoteStateStatus: 'election_snapshot'
        });
        log(`Added candidate ${agentId} to election (total: ${this.electionCandidates.size})`, 'ElectionManager', 'DEBUG');
    }

    /**
     * Handle election start message from another agent
     */
    async _handleElectionStart(data, from) {
        // Handle multiple possible formats for from field
        const senderId = from || data.from || data.f || data.agentId;
        if (!senderId) {
            log(`Invalid election start message: missing sender ID. Data: ${JSON.stringify(data)}`, 'ElectionManager', 'ERROR');
            return;
        }

        // Ignore election messages sent by self
        if (String(senderId) === String(this.agentId)) {
            log(`Ignoring election start message from self (${this.agentId})`, 'ElectionManager', 'DEBUG');
            return;
        }

        const incomingTerm = data.term ?? 0;

        // Reject stale-term election starts
        if (incomingTerm < this.electionTerm) {
            log(`Ignoring election start with stale term ${incomingTerm} (current: ${this.electionTerm})`, 'ElectionManager', 'DEBUG');
            return;
        }

        // If we are leader and receive a newer-term election start, step down
        if (this.electionState === 'leader') {
            if (incomingTerm > this.electionTerm) {
                log(`Leader stepping down: received es with term ${incomingTerm} > current ${this.electionTerm}`, 'ElectionManager', 'INFO');
                this._stepDownFromLeader();
                // Fall through to join the election as a candidate
            } else {
                // Same term — leader ignores (it's already the leader for this term)
                log(`Ignoring election start with same term ${incomingTerm} as current leader`, 'ElectionManager', 'DEBUG');
                return;
            }
        }

        // If an election is already in progress, handle based on term
        if (this.electionInProgress) {
            if (incomingTerm > this.electionTerm) {
                // Newer term: cancel current election and join new one
                log(`Cancelling current election (term ${this.electionTerm}) to join newer term ${incomingTerm}`, 'ElectionManager', 'INFO');
                this.electionCancelled = true;
                clearTimeout(this.electionTimeoutId);
                this.electionInProgress = false;
                this._clearElectionSafetyTimeout();
            } else if (incomingTerm === this.electionTerm) {
                // Same term — if we also initiated, resolve by agent ID tiebreaker
                if (String(this.electionInitiatorId) === String(this.agentId)) {
                    if (String(senderId) < String(this.agentId)) {
                        // Sender has lower ID, yield initiator role
                        log(`Yielding initiator role to ${senderId} (lower ID) for term ${incomingTerm}`, 'ElectionManager', 'INFO');
                        this.electionCancelled = true;
                        clearTimeout(this.electionTimeoutId);
                        this._clearElectionSafetyTimeout();
                        // Fall through to rejoin as non-initiator
                    } else {
                        // We have lower ID, keep our election
                        log(`Keeping initiator role over ${senderId} (higher ID) for term ${incomingTerm}`, 'ElectionManager', 'DEBUG');
                        return;
                    }
                } else {
                    // Already participating as non-initiator, ignore duplicate
                    log(`Already in election for term ${incomingTerm}, ignoring duplicate es`, 'ElectionManager', 'DEBUG');
                    return;
                }
            }
        }

        // Adopt the incoming term
        this.electionTerm = incomingTerm;
        this.electionInProgress = true;

        // Stop any existing leader monitoring before joining new election
        this._stopLeaderMonitor();

        if (this.electionState === 'candidate') {
            log(`Already a candidate, canceling current election to start new one`, 'ElectionManager', 'INFO');
            clearTimeout(this.electionTimeoutId);
            this.electionState = 'idle';
        } else if (this.electionState !== 'idle' && this.electionState !== 'follower') {
            log(`Cannot join election from agent ${senderId}, current state: ${this.electionState}`, 'ElectionManager', 'WARN');
            this.electionInProgress = false;
            return;
        }

        // Capture taskId from election start message
        this.currentElectionTaskId = data.tid || data.taskId || 'default-task';
        if (data.taskContext && typeof data.taskContext === 'object') {
            this.currentTask = {
                ...(this.currentTask || {}),
                ...data.taskContext
            };
        }
        if (!this.dataLogger?.isActive && data.experiment?.experimentId) {
            this.dataLogger.startExperiment(data.experiment);
        }
        this.electionReason = data.reason || 'unknown';
        this.currentVoteId = data.v || data.voteId || this._generateVoteId();
        this.electionInitiatorId = senderId;

        // Reset election data for new term
        this.electionCancelled = false;
        this.electionCandidates.clear();
        this.votes.clear();
        this.currentElectionPhaseVotes = [];
        this.currentElectedPhaseContext = null;
        this._clearVoteTallyTimeout();

        log(`Received election start notification from agent ${senderId} for task: ${this.currentElectionTaskId} (term: ${this.electionTerm})`, 'ElectionManager', 'INFO');

        // Start safety timeout for this election
        this._startElectionSafetyTimeout();

        this.electionTimeoutId = setTimeout(async () => {
            this.electionCancelled = false;
            try {
                this.electionState = 'candidate';
                if (this.electionCancelled) return;
                const selfCandidate = await this._broadcastCandidacy();
                this.electionCandidates.set(this.agentId, selfCandidate);

                if (this.electionCancelled) return;
                await sleep(this.electionTimeout / 3);
                if (this.electionCancelled) return;
                await this._castVote(await this._collectCandidates());
            } finally {
                if (!this.electionCancelled) {
                    this.electionState = 'idle';
                }
            }
        }, Math.random() * 1000);
    }

    /**
     * Step down from leader role (called when a newer-term election starts)
     */
    _stepDownFromLeader() {
        log(`Stepping down from leader role (term: ${this.electionTerm})`, 'ElectionManager', 'INFO');
        this.electionState = 'idle';
        this.currentLeaderId = null;
        this.currentLeaderName = null;
        this._stopLeaderMonitor();
        // Notify coordinator to stop leader-side work
        this.onStepDown?.();
    }

    /**
     * Handle election result message
     */
    _handleElectionResult(data, from) {
        try {
            const task = data.task;
            const reportedWinner = data.winnerId || data.winner;
            const winner = this.forcedWinnerId || reportedWinner;
            const msgTerm = data.term ?? 0;

            if (!task || reportedWinner == null) {
                log(`Invalid election result message: missing task or winner ID. Data: ${JSON.stringify(data)}`, 'ElectionManager', 'ERROR');
                return;
            }

            if (this.forcedWinnerId && String(reportedWinner) !== this.forcedWinnerId) {
                log(
                    `Rejecting reported authority transfer to ${reportedWinner}; locked leader ${this.forcedWinnerId} remains winner`,
                    'ElectionManager',
                    'WARN'
                );
            }

            // Ignore results from stale terms
            if (msgTerm < this.electionTerm) {
                log(`Ignoring election result with stale term ${msgTerm} (current: ${this.electionTerm})`, 'ElectionManager', 'DEBUG');
                return;
            }

            log(`Received election result for task: ${task.id}, winner: agent ${winner} (term: ${msgTerm})`, 'ElectionManager', 'INFO');
            if (!this.dataLogger?.isActive && task?.logging?.experimentId) {
                this.dataLogger.startExperiment(task.logging);
            }
            this.electionReason = data.reason || 'unknown';
            this.electedLeaderName = data.leaderName || null;
            this.currentTask = task;
            this.currentElectionTaskId = task.id;
            this.currentElectionPhaseVotes = Array.isArray(data.phaseVotes) ? data.phaseVotes : [];
            this.currentElectedPhaseContext = data.electedPhaseContext || null;

            // Adopt the term from the result
            if (msgTerm > this.electionTerm) {
                this.electionTerm = msgTerm;
            }

            // End election process
            this._endElection(task, winner);

            // Update leader heartbeat time
            if (String(winner) !== String(this.agentId)) {
                this.currentLeaderId = winner;
                this.leaderHeartbeat = Date.now();
                if (data.leaderName) {
                    this.currentLeaderName = data.leaderName;
                }
            }
        } catch (error) {
            log(`Error handling election result: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    /**
     * End election and determine winner
     */
    _endElection(task, winnerId) {
        clearTimeout(this.electionTimeoutId);
        this._clearElectionSafetyTimeout();

        // Clear the election-in-progress flag
        this.electionInProgress = false;

        // Set election state based on winner
        this.electionState = String(winnerId) === String(this.agentId) ? 'leader' : 'follower';
        this.currentLeaderId = winnerId;

        if (String(winnerId) === String(this.agentId)) {
            this.currentLeaderName = this.stateManager.agent.name;
            log(`Election won: I am the leader for task ${task.id}`, 'ElectionManager', 'INFO');

            this.leaderHeartbeat = Date.now();
            this._stopLeaderMonitor();
        } else {
            this.currentLeaderName = null;
            log(`Election lost: Leader is agent ${winnerId} for task ${task.id}`, 'ElectionManager', 'INFO');

            this.leaderHeartbeat = Date.now();
            this.followerSince = Date.now();
            this._startLeaderMonitor();
        }

        log(`Election ended for task ${task.id}, state: ${this.electionState} (term: ${this.electionTerm})`, 'ElectionManager', 'INFO');
        if (this.dataLogger?.isActive) {
            this.dataLogger.logElectionEnd({
                term: this.electionTerm,
                winnerId,
                taskId: task.id,
                reason: this.electionReason,
                winnerName: this.electedLeaderName,
                phaseVotes: this.currentElectionPhaseVotes,
                duration: this.electionStartTimestamp ? Math.max(0, Date.now() - this.electionStartTimestamp) : 0,
                phase: this.currentElectedPhaseContext,
                authorityLocked: !!this.forcedWinnerId,
                lockedLeaderId: this.forcedWinnerId
            });
        }
        this.electionStartTimestamp = null;
        this.onElectionResolved?.({
            task,
            winnerId: String(winnerId),
            electionState: this.electionState,
            term: this.electionTerm,
            phaseVotes: this.currentElectionPhaseVotes,
            electedPhaseContext: this.currentElectedPhaseContext
        });
    }

    /**
     * Collect all candidates
     */
    async _collectCandidates() {
        return Array.from(this.electionCandidates.values());
    }

    /**
     * Generate unique vote ID
     */
    _generateVoteId() {
        return `vote_${uuidv4()}`;
    }

    /**
     * Cast vote for candidates
     */
    async _castVote(candidates) {
        try {
            log(`Casting vote among ${candidates.length} candidates`, 'ElectionManager', 'INFO');

            const votePrompt = this._prepareVotePrompt(candidates);

            log(`Sending voting prompt to LLM: ${votePrompt.substring(0, 100)}...`, 'ElectionManager', 'DEBUG');
            const voteData = await this._sendSimplePrompt(votePrompt);
            const voteDecision = this._parseVoteDecision(voteData, candidates);
            const chosenAgentId = voteDecision?.agentId;

            if (chosenAgentId) {
                log(
                    `Voting for candidate ${chosenAgentId}${voteDecision.phase ? ` for phase "${voteDecision.phase.name}"` : ''}`,
                    'ElectionManager',
                    'INFO'
                );

                await this.messageProtocol.sendMessage('vote_cast', 'election', {
                    from: this.agentId,
                    term: this.electionTerm,
                    data: {
                        voteId: this.currentVoteId,
                        voteTo: chosenAgentId,
                        phase: voteDecision.phase || null
                    }
                });

                // The election initiator ignores its own chat broadcast, so record
                // the local vote immediately to keep the tally complete.
                if (String(this.agentId) === String(this.electionInitiatorId)) {
                    this._recordVote(this.agentId, chosenAgentId, voteDecision.phase || null);
                }

                return chosenAgentId;
            } else {
                log('LLM returned invalid agent ID, abstaining from vote', 'ElectionManager', 'WARN');
                return null;
            }
        } catch (error) {
            log(`Error casting vote: ${error.message}`, 'ElectionManager', 'ERROR');
            return null;
        }
    }

    /**
     * Prepare vote prompt for LLM
     */
    _prepareVotePrompt(candidates) {
        const candidateList = candidates
            .map(candidate => JSON.stringify(this._candidateStateForVotePrompt(candidate)))
            .join('\n');

        if (this.enablePhaseVoting && this.forcedWinnerId) {
            return `You are selecting the next phase of a Minecraft multi-agent task with a task-fixed leader.
The leader is locked to agent ${this.forcedWinnerId} and MUST NOT change in this round.

Use the candidacies from every agent to refresh shared task information, then propose the immediate next incomplete phase for the fixed leader to coordinate.

## Current global task and progress
${JSON.stringify(this._summarizeTaskForElection())}

## Fixed leader
agent ${this.forcedWinnerId}

## Team candidacies and shared information
${candidateList}

Decision rules:
- infer the IMMEDIATE next incomplete phase from current progress, inventories, completed phases, sharedInfo, and the global requirement
- do not skip prerequisites; choose the closest unmet stage
- use evidence from every candidacy even though authority remains with the fixed leader
- phase scope must be small enough for one leader to decompose into a DAG now
- phase scope must stop at a concrete observable exit condition
- do not include the whole global task unless it is truly the final remaining phase
- do NOT select or recommend a different leader

Return ONLY JSON and repeat the fixed leader ID exactly:
\`\`\`
{"agentId":"${this.forcedWinnerId}","phase":{"name":"short_snake_case","goal":"one-sentence phase goal","exitCondition":"observable stop condition","reason":"short reason"}}
\`\`\``;
        }

        if (this.enablePhaseVoting) {
            return `You are voting for the next phase leader of a Minecraft multi-agent task.
Choose both:
1. the candidate who should coordinate the NEXT useful phase from the current progress state
2. the phase that candidate should lead now

## Current global task and progress
${JSON.stringify(this._summarizeTaskForElection())}

## Candidates
${candidateList}

Decision rules:
- first infer the IMMEDIATE next incomplete phase from current progress, inventories, completed phases, and the global requirement
- do not skip prerequisites; choose the closest unmet stage, not an attractive later stage
- choose the candidate whose leadershipAdvantage best fits that immediate next phase
- phase scope must be small enough for one leader to decompose into a DAG now
- phase scope must stop at a concrete exit condition; do not include the whole global task unless it is truly the final remaining phase
- treat resource coordinates, known locations, inventory, tools, health, or position as sharedInfo/execution evidence only
- do NOT elect a candidate mainly because they know coordinates or hold tools; any leader can use sharedInfo when assigning executors
- prefer leadershipAdvantage that explains recipes, prerequisites, dependency ordering, or stage transition knowledge
- if a candidate's leadershipAdvantage is generic or only execution/location based, treat it as no leadership advantage
- do NOT use capability score as the main criterion

Minecraft dependency reminders:
- tool/resource phases usually precede smelting and final crafting phases

Return ONLY JSON:
\`\`\`
{"agentId":"2","phase":{"name":"short_snake_case","goal":"one-sentence phase goal","exitCondition":"observable stop condition","reason":"short reason"}}
\`\`\``;
        }

        return `You are voting for the leader of a Minecraft multi-agent task.
Choose the candidate whose CURRENT advantages make them the best coordinator for this task state.

## Current global task
${JSON.stringify(this._summarizeTaskForElection())}

## Candidates
${candidateList}

Decision rules:
- treat leadershipAdvantage as the main reason to choose a leader
- use sharedInfo as supporting context and task-useful evidence, not as an automatic reason to elect that agent
- use the structured candidate state to verify whether each leadershipAdvantage is grounded in current position, inventory, tools, goal, progress, or sharedInfo
- prefer the candidate whose leadershipAdvantage most directly helps with planning, dependency ordering, assignment, or coordinating the current task stage
- do NOT use capability score as the main criterion
- if multiple candidates seem equally suitable, still pick the best task-fit candidate; the system will use capability score only as a final tally tie-break

Respond with only the chosen agent ID.`;
    }

    _parseVoteDecision(voteData, candidates) {
        if (!this.enablePhaseVoting) {
            return {
                agentId: this.forcedWinnerId || this._parseVoteResult(voteData, candidates),
                phase: null
            };
        }

        const candidateIds = candidates.map(candidate => String(candidate.agentId));
        const parsed = this._parseJsonObject(voteData);
        const requestedAgentId = parsed?.agentId ?? parsed?.voteTo ?? parsed?.leaderId ?? parsed?.candidateId;
        const normalizedAgentId = requestedAgentId != null ? String(requestedAgentId).trim() : '';
        const agentId = this.forcedWinnerId || (
            candidateIds.includes(normalizedAgentId)
                ? normalizedAgentId
                : this._parseVoteResult(voteData, candidates)
        );

        if (!agentId) {
            return { agentId: null, phase: null };
        }

        const rawPhase = parsed?.phase || parsed?.nextPhase || parsed?.stage || null;
        const phase = this._normalizePhaseVote(rawPhase || {
            name: 'next_phase',
            goal: 'Coordinate the next incomplete stage of the global task from current progress.',
            reason: 'Fallback phase because the vote response did not include a phase.'
        });

        return { agentId, phase };
    }

    /**
     * Parse vote result from LLM
     */
    _parseVoteResult(voteData, candidates) {
        const candidateIds = candidates.map(c => c.agentId.toString());

        log(`Raw vote data from LLM: ${JSON.stringify(voteData)}`, 'ElectionManager', 'DEBUG');

        let responseText = '';
        if (typeof voteData === 'string') {
            responseText = voteData;
        } else if (voteData && voteData.response) {
            responseText = voteData.response;
        } else if (voteData && voteData.content) {
            responseText = voteData.content;
        } else if (voteData && voteData.text) {
            responseText = voteData.text;
        }

        responseText = responseText.trim().toLowerCase();

        log(`LLM response text: "${responseText}"`, 'ElectionManager', 'DEBUG');
        log(`Available candidate IDs: ${candidateIds.join(', ')}`, 'ElectionManager', 'DEBUG');

        const match = responseText.match(/agent[_\s-]?(\d+)/i) ||
                     responseText.match(/(\d+)/);

        if (match && candidateIds.includes(match[1])) {
            log(`Found matching candidate ID: ${match[1]}`, 'ElectionManager', 'INFO');
            return match[1];
        }

        for (const id of candidateIds) {
            if (responseText.includes(id)) {
                log(`Found candidate ID in response: ${id}`, 'ElectionManager', 'INFO');
                return id;
            }
        }

        log(`No valid candidate ID found in LLM response`, 'ElectionManager', 'WARN');
        return null;
    }

    /**
     * Tally votes and determine winner
     */
    async _tallyVotes() {
        try {
            const voteMap = this.votes.get(this.currentVoteId);
            if (!voteMap || voteMap.size === 0) {
                log(`No votes cast for election ${this.currentVoteId}`, 'ElectionManager', 'WARN');
                return;
            }

            // Only allow the first tally per vote ID
            const tallyKey = `tally_${this.currentVoteId}`;
            if (this[tallyKey]) {
                log(`Vote tally already completed for ${this.currentVoteId}, skipping`, 'ElectionManager', 'DEBUG');
                return;
            }
            this[tallyKey] = true;

            const voteCounts = new Map();
            for (const [agentId, vote] of voteMap.entries()) {
                const targetId = vote.voteTo;
                voteCounts.set(targetId, (voteCounts.get(targetId) || 0) + 1);
                log(`Vote from ${agentId} for ${targetId}`, 'ElectionManager', 'DEBUG');
            }

            let winnerId = null;
            let maxVotes = 0;
            for (const [agentId, voteCount] of voteCounts.entries()) {
                if (voteCount > maxVotes) {
                    maxVotes = voteCount;
                    winnerId = agentId;
                }
            }

            const tiedCandidates = Array.from(voteCounts.entries())
                .filter(([, voteCount]) => voteCount === maxVotes)
                .map(([agentId]) => String(agentId));

            if (tiedCandidates.length > 1) {
                winnerId = tiedCandidates
                    .slice()
                    .sort((left, right) => {
                        const leftScore = Number(this.electionCandidates.get(left)?.capabilityScore || 0);
                        const rightScore = Number(this.electionCandidates.get(right)?.capabilityScore || 0);
                        if (rightScore !== leftScore) {
                            return rightScore - leftScore;
                        }
                        return left.localeCompare(right);
                    })[0];
                log(`Vote tie among ${tiedCandidates.join(', ')}; resolved with capability-score tie-break in favor of ${winnerId}`, 'ElectionManager', 'INFO');
            }

            if (this.forcedWinnerId && String(winnerId) !== this.forcedWinnerId) {
                log(
                    `Authority is locked to agent ${this.forcedWinnerId}; overriding voted winner ${winnerId}`,
                    'ElectionManager',
                    'INFO'
                );
                winnerId = this.forcedWinnerId;
            }

            log(`Vote tally complete. Winner: ${winnerId} with ${maxVotes} votes. Total votes: ${voteMap.size}`, 'ElectionManager', 'INFO');

            await this._announceWinner(winnerId);

        } catch (error) {
            log(`Error tallying votes: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    /**
     * Announce election winner
     */
    async _announceWinner(winnerId) {
        try {
            const winnerName = this.electionCandidates.get(winnerId)?.agentName || `Agent ${winnerId}`;
            const phaseVotes = this.enablePhaseVoting
                ? this._getPhaseVotesForWinner(winnerId)
                : [];
            const electedPhaseContext = this.enablePhaseVoting
                ? await this._synthesizeElectedPhaseContext(winnerId, phaseVotes)
                : null;
            this.currentElectionPhaseVotes = phaseVotes;
            this.currentElectedPhaseContext = electedPhaseContext;

            const resultMessage = {
                task: this.currentTask || { id: this.currentElectionTaskId, name: 'Build', description: 'Build task' },
                winnerId: winnerId,
                leaderName: winnerName,
                reason: this.electionReason,
                term: this.electionTerm,
                authorityLocked: !!this.forcedWinnerId,
                lockedLeaderId: this.forcedWinnerId
            };
            if (this.enablePhaseVoting) {
                resultMessage.phaseVotes = phaseVotes;
                resultMessage.electedPhaseContext = electedPhaseContext;
            }

            log(`Broadcasting election result: winner=${winnerId}, task=${this.currentTask?.id || this.currentElectionTaskId} (term: ${this.electionTerm})`, 'ElectionManager', 'INFO');

            await this.messageProtocol.sendMessage('er', 'election', resultMessage);

            // Handle result locally
            this._handleElectionResult(resultMessage, null);

        } catch (error) {
            log(`Error announcing winner: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    _getPhaseVotesForWinner(winnerId) {
        const voteMap = this.votes.get(this.currentVoteId);
        if (!voteMap || !this.enablePhaseVoting) {
            return [];
        }

        return Array.from(voteMap.entries())
            .filter(([, vote]) => String(vote.voteTo) === String(winnerId))
            .map(([voterId, vote]) => ({
                voterId: String(voterId),
                voteTo: String(vote.voteTo),
                phase: this._normalizePhaseVote(vote.phase),
                timestamp: vote.timestamp || Date.now()
            }));
    }

    _buildElectedPhaseContext(winnerId, phaseVotes = []) {
        if (!this.enablePhaseVoting) {
            return null;
        }

        const normalizedVotes = Array.isArray(phaseVotes) ? phaseVotes : [];
        const primaryVote = normalizedVotes.find(vote => vote?.phase?.goal) || normalizedVotes[0] || null;
        const phase = this._normalizePhaseVote(primaryVote?.phase || null);
        return {
            leaderId: String(winnerId),
            name: phase.name,
            goal: phase.goal,
            exitCondition: phase.exitCondition,
            reason: phase.reason,
            voteCount: normalizedVotes.length,
            voters: normalizedVotes.map(vote => String(vote.voterId)).filter(Boolean),
            phaseVotes: normalizedVotes
        };
    }

    /**
     * Use one LLM call on the election initiator to turn every phase proposal
     * submitted for the winner into the single phase broadcast to all agents.
     */
    async _synthesizeElectedPhaseContext(winnerId, phaseVotes = []) {
        if (!this.enablePhaseVoting) {
            return null;
        }

        const normalizedVotes = Array.isArray(phaseVotes) ? phaseVotes : [];
        const fallbackContext = this._buildElectedPhaseContext(winnerId, normalizedVotes);
        const winner = this.electionCandidates.get(String(winnerId))
            || this.electionCandidates.get(winnerId)
            || {};
        const phaseProposals = normalizedVotes.map(vote => ({
            voterId: String(vote.voterId || ''),
            phase: this._normalizePhaseVote(vote.phase)
        }));

        const prompt = `You are consolidating the phase proposals submitted by agents who voted for the elected leader of a Minecraft multi-agent task.

The leader has already been elected. Do NOT reconsider or change the leader. Synthesize ONE final phase for that leader from ALL phase proposals below.

## Current global task and progress
${JSON.stringify(this._summarizeTaskForElection())}

## Elected leader
${JSON.stringify(this._candidateStateForVotePrompt({
    ...winner,
    agentId: String(winnerId)
}))}

## Phase proposals from votes for this leader
${JSON.stringify(phaseProposals)}

Synthesis rules:
- consider every proposal; merge compatible wording and objectives instead of selecting one proposal verbatim
- infer the strongest shared intent, while preserving required Minecraft prerequisites and the immediate next incomplete stage
- repeated agreement is useful evidence, but do not skip an unmet prerequisite even if a later phase is popular
- produce exactly one bounded phase that this leader can decompose into a DAG now
- do not expand the phase into the whole global task unless only the final stage remains
- the exit condition must be concrete and observable
- do not invent an unrelated phase that is unsupported by the proposals or current progress

Return ONLY JSON:
\`\`\`
{"name":"short_snake_case","goal":"one-sentence final phase goal","exitCondition":"observable stop condition","reason":"short explanation of how the proposals were consolidated"}
\`\`\``;

        try {
            log(
                `Synthesizing final phase from ${phaseProposals.length} vote proposal(s) for winner ${winnerId}`,
                'ElectionManager',
                'INFO'
            );
            const parsed = this._parseJsonObject(await this._sendSimplePrompt(prompt));
            const rawPhase = parsed?.phase && typeof parsed.phase === 'object'
                ? parsed.phase
                : parsed;
            const rawName = this._trimElectionText(
                rawPhase?.name || rawPhase?.phase || rawPhase?.title || '',
                80
            );
            const rawGoal = this._trimElectionText(
                rawPhase?.goal || rawPhase?.description || rawPhase?.objective || rawPhase?.phaseGoal || '',
                220
            );

            if (!rawPhase || typeof rawPhase !== 'object' || !rawName || !rawGoal) {
                throw new Error('LLM phase synthesis returned invalid or incomplete JSON');
            }

            const synthesizedPhase = this._normalizePhaseVote(rawPhase);
            const electedPhaseContext = {
                ...fallbackContext,
                name: synthesizedPhase.name,
                goal: synthesizedPhase.goal,
                exitCondition: synthesizedPhase.exitCondition || fallbackContext.exitCondition,
                reason: synthesizedPhase.reason || fallbackContext.reason
            };
            log(
                `Synthesized final phase for winner ${winnerId}: ${electedPhaseContext.name} - ${electedPhaseContext.goal}`,
                'ElectionManager',
                'INFO'
            );
            return electedPhaseContext;
        } catch (error) {
            log(
                `Failed to synthesize final phase for winner ${winnerId}; using deterministic fallback: ${error.message}`,
                'ElectionManager',
                'WARN'
            );
            return fallbackContext;
        }
    }

    /**
     * Become leader after winning election
     */
    async becomeLeader(task) {
        log(`Becoming leader for task: ${task.id} (term: ${this.electionTerm})`, 'ElectionManager', 'INFO');
        this.electionState = 'leader';
        this.currentLeaderId = this.agentId;
        this.currentLeaderName = this.stateManager.agent.name;
        this.currentTask = task;
        this.currentElectionTaskId = task.id;
        this.leaderHeartbeat = Date.now();
        this.followerSince = null;

        this._stopLeaderMonitor();
    }

    /**
     * Become follower after losing election
     */
    becomeFollower(leaderId, leaderName) {
        log(`Becoming follower with leader: ${leaderId} (term: ${this.electionTerm})`, 'ElectionManager', 'INFO');
        this.electionState = 'follower';
        this.currentLeaderId = leaderId;
        this.currentLeaderName = leaderName;
        this.leaderHeartbeat = Date.now();
        this.followerSince = Date.now();

        this._startLeaderMonitor();
    }

    /**
     * Start leader monitoring
     */
    _startLeaderMonitor() {
        if (!this.enableLeaderMonitoring) {
            this._stopLeaderMonitor();
            return;
        }

        this._stopLeaderMonitor();

        this.heartbeatIntervalId = setInterval(() => {
            this._checkLeaderHealth();
        }, this.heartbeatInterval);

        log(`Started leader monitoring for agent ${this.currentLeaderId}`, 'ElectionManager', 'DEBUG');
    }

    /**
     * Stop leader monitoring
     */
    _stopLeaderMonitor() {
        if (this.heartbeatIntervalId) {
            clearInterval(this.heartbeatIntervalId);
            this.heartbeatIntervalId = null;
        }
    }

    /**
     * Check leader health via heartbeat.
     * Uses an extended timeout (initialGracePeriod) right after becoming follower
     * to give the leader time to initialize (e.g., LLM-based task decomposition).
     */
    _checkLeaderHealth() {
        if (!this.enableLeaderMonitoring) {
            return;
        }

        if (this.electionState !== 'follower' || this.currentLeaderId == null) {
            return;
        }

        const now = Date.now();
        const timeSinceLastHeartbeat = now - this.leaderHeartbeat;
        const timeSinceFollower = now - (this.followerSince || 0);

        // Use extended timeout during grace period after becoming follower
        const effectiveTimeout = timeSinceFollower < this.initialGracePeriod
            ? this.initialGracePeriod
            : this.leaderTimeout;

        if (timeSinceLastHeartbeat > effectiveTimeout) {
            log(`Leader heartbeat timeout (${timeSinceLastHeartbeat}ms, effective timeout: ${effectiveTimeout}ms), triggering new election`, 'ElectionManager', 'WARN');
            this._triggerReelection('heartbeat_timeout');
        }
    }

    /**
     * Trigger re-election due to leader failure or step-down
     */
    _triggerReelection(reason = 'unknown') {
        if (!this.enableLeaderMonitoring) {
            return;
        }

        if (this.electionState !== 'follower' && this.electionState !== 'idle') {
            return;
        }

        // Prevent triggering multiple re-elections
        if (this.electionInProgress) {
            log('Election already in progress, skipping re-election trigger', 'ElectionManager', 'DEBUG');
            return;
        }

        log('Triggering re-election due to leader failure', 'ElectionManager', 'INFO');
        this.currentLeaderId = null;
        this.currentLeaderName = null;
        this.electionState = 'idle';
        this.followerSince = null;
        this._stopLeaderMonitor();

        // Notify coordinator to start new election
        this.onReelection?.(reason);
    }

    /**
     * Send heartbeat as leader
     */
    async sendHeartbeat() {
        if (this.electionState !== 'leader') {
            return;
        }

        try {
            await this.messageProtocol.sendMessage('lh', 'election', {
                ts: Date.now(),
                tc: this.electionCandidates.size,
                f: this.agentId,
                fn: this.stateManager.agent.name,
                term: this.electionTerm
            });

            this.leaderHeartbeat = Date.now();
            if (this.dataLogger?.isActive) {
                this.dataLogger.logHeartbeat({
                    leaderId: this.agentId,
                    term: this.electionTerm
                });
            }
            log(`Heartbeat sent successfully (term: ${this.electionTerm})`, 'ElectionManager', 'DEBUG');
        } catch (error) {
            log(`Error sending heartbeat: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    _recordVote(agentId, targetAgentId, phase = null) {
        if (!this.votes.has(this.currentVoteId)) {
            this.votes.set(this.currentVoteId, new Map());
        }

        const voteMap = this.votes.get(this.currentVoteId);
        const isFirstVote = voteMap.size === 0;

        voteMap.set(agentId, {
            voteId: this.currentVoteId,
            voteTo: targetAgentId,
            phase: this.enablePhaseVoting ? this._normalizePhaseVote(phase) : null,
            timestamp: Date.now()
        });

        if (isFirstVote && !this.voteTallyTimeoutId) {
            log(`First vote received, setting timer to tally votes in 3 seconds`, 'ElectionManager', 'INFO');
            this.voteTallyTimeoutId = setTimeout(() => {
                this.voteTallyTimeoutId = null;
                this._tallyVotes();
            }, 3000);
        }
    }

    /**
     * Handle vote cast message
     */
    _handleVoteCast(message) {
        try {
            // Reject votes from stale terms
            const msgTerm = message.term ?? 0;
            if (msgTerm < this.electionTerm) {
                log(`Ignoring vote from stale term ${msgTerm} (current: ${this.electionTerm})`, 'ElectionManager', 'DEBUG');
                return;
            }

            // Handle multiple possible formats for vote cast messages
            let agentId, voteData;

            if (message.from && message.data) {
                agentId = message.from;
                voteData = message.data;
            } else if (message.f && message.data) {
                agentId = message.f;
                voteData = message.data;
            } else if (message.from && message.d) {
                agentId = message.from;
                voteData = message.d;
            } else if (message.f && message.d) {
                agentId = message.f;
                voteData = message.d;
            } else if (message.agentId && message.voteData) {
                agentId = message.agentId;
                voteData = message.voteData;
            } else {
                log(`Invalid vote cast message: unknown format. Raw message: ${JSON.stringify(message)}`, 'ElectionManager', 'ERROR');
                return;
            }

            if (!agentId || !voteData || (!voteData.voteTo && !voteData.vote_to)) {
                log(`Invalid vote cast message: missing required fields. agentId: ${agentId}, voteData: ${JSON.stringify(voteData)}`, 'ElectionManager', 'ERROR');
                return;
            }

            const targetAgentId = voteData.voteTo || voteData.vote_to;
            const phase = voteData.phase || voteData.nextPhase || voteData.stage || null;

            log(
                `Received vote from agent ${agentId} for vote to agent ${targetAgentId}${phase ? ' with phase' : ''}`,
                'ElectionManager',
                'DEBUG'
            );

            // Only the election initiator processes vote tallies
            if (String(this.agentId) !== String(this.electionInitiatorId)) {
                log(`Ignoring vote tally on non-initiator agent ${this.agentId}`, 'ElectionManager', 'DEBUG');
                return;
            }

            // Store vote for processing
            this._recordVote(agentId, targetAgentId, phase);

        } catch (error) {
            log(`Error handling vote cast: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    /**
     * Handle state request
     */
    async _handleStateRequest(data, from) {
        try {
            const requesterId = from || data.from || data.f || data.agentId;
            if (!requesterId) {
                log(`Invalid state request: missing requester ID. Data: ${JSON.stringify(data)}`, 'ElectionManager', 'ERROR');
                return;
            }

            log(`Received state request from ${requesterId}`, 'ElectionManager', 'DEBUG');

            const agentState = await this.stateManager.getAgentState(this.agentId);

            await this.messageProtocol.sendMessage('state_response', 'election', {
                f: this.agentId,
                to: requesterId,
                data: {
                    requestId: data.requestId || data.request_id,
                    state: agentState
                }
            });
        } catch (error) {
            log(`Error handling state request: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    /**
     * Handle state response
     */
    async _handleStateResponse(data, from) {
        try {
            const responderId = data?.from || data?.f || data?.agentId;
            const responseData = data?.data;

            if (!responderId || !responseData) {
                log(`Invalid state response message: missing responder ID or response data. Data: ${JSON.stringify(data)}`, 'ElectionManager', 'ERROR');
                return;
            }

            log(`Received state response from agent ${responderId}`, 'ElectionManager', 'DEBUG');

            if (!this.stateResponses) {
                this.stateResponses = new Map();
            }
            this.stateResponses.set(responderId, responseData);

        } catch (error) {
            log(`Error handling state response: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    /**
     * Handle leader step down
     */
    _handleLeaderStepDown(message) {
        try {
            const steppingDownId = message?.from || message?.f || message?.agentId;
            if (!steppingDownId) {
                log(`Invalid leader step down message: missing agentId. Message: ${JSON.stringify(message)}`, 'ElectionManager', 'ERROR');
                return;
            }

            log(`Received leader step down from agent ${steppingDownId}`, 'ElectionManager', 'INFO');

            if (steppingDownId === this.currentLeaderId) {
                log(`Leader ${steppingDownId} stepped down, triggering new election`, 'ElectionManager', 'INFO');
                this.currentLeaderId = null;
                this.currentLeaderName = null;
                this.electionState = 'idle';

                this._triggerReelection(message.reason || 'leader_step_down');
            }

        } catch (error) {
            log(`Error handling leader step down: ${error.message}`, 'ElectionManager', 'ERROR');
        }
    }

    /**
     * Get current election state
     */
    getState() {
        return {
            electionState: this.electionState,
            electionTerm: this.electionTerm,
            currentLeaderId: this.currentLeaderId,
            currentLeaderName: this.currentLeaderName,
            currentTask: this.currentTask,
            candidates: Array.from(this.electionCandidates.values()),
            phaseVotes: this.currentElectionPhaseVotes,
            electedPhaseContext: this.currentElectedPhaseContext
        };
    }

    /**
     * Clean up resources
     */
    destroy() {
        this._stopLeaderMonitor();
        this._clearElectionSafetyTimeout();
        if (this.electionTimeoutId) {
            clearTimeout(this.electionTimeoutId);
        }
        this._clearVoteTallyTimeout();
        this.electionCandidates.clear();
        this.votes.clear();
        this.stateResponses.clear();
        this.electionInProgress = false;
    }

    /**
     * Send a simple prompt using the prompter's chat model
     */
    async _sendSimplePrompt(prompt) {
        try {
            return await this.prompter.chat_model.sendRequest([], prompt);
        } catch (error) {
            log(`Error sending simple prompt: ${error.message}`, 'ElectionManager', 'ERROR');
            return null;
        }
    }
}

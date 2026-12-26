/**
 * Data Logger for Collaboration Experiments
 *
 * Collects experimental data for research validation (RQ1, RQ2, RQ3).
 * Exports structured CSV data for analysis.
 */

import { log } from './modules/utils.js';
import fs from 'fs/promises';
import path from 'path';

export class DataLogger {
    constructor(config = {}) {
        this.config = {
            experimentId: config.experimentId || `exp_${Date.now()}`,
            logDirectory: config.logDirectory || 'logs',
            loggerId: config.loggerId || 'local',
            enableCsvLogging: config.enableCsvLogging !== false, // Default: true
            autoCreateDir: config.autoCreateDir !== false, // Default: true
            logEvents: config.logEvents !== false, // Default: true
            logTasks: config.logTasks !== false, // Default: true
            logPerformance: config.logPerformance !== false, // Default: true
            heartbeatProcessCostMs: config.heartbeatProcessCostMs || 50,
            protocolMessageCostMs: config.protocolMessageCostMs || 5,
            fragmentedMessageExtraCostMs: config.fragmentedMessageExtraCostMs || 10
        };

        this.eventWriteQueue = Promise.resolve();
        this.events = [];
        this.tasks = [];
        this.performance = [];
        this.startTime = null;
        this.isActive = false;
        this.currentTask = null;
        this.exportBaseFilename = null;

        // Event types
        this.eventTypes = {
            TASK_CREATE: 'task_create',
            TASK_START: 'task_start',
            TASK_ASSIGN: 'task_assign',
            SUBTASK_START: 'subtask_start',
            SUBTASK_END: 'subtask_end',
            TASK_COMPLETE: 'task_complete',
            TASK_FAIL: 'task_fail',
            ELECTION_START: 'election_start',
            ELECTION_END: 'election_end',
            LEADER_CHANGE: 'leader_change',
            AGENT_JOIN: 'agent_join',
            AGENT_LEAVE: 'agent_leave',
            FAILURE_INJECT: 'failure_inject',
            RECOVERY: 'recovery',
            MSG_SEND: 'msg_send',
            MSG_RECV: 'msg_recv',
            HEARTBEAT: 'heartbeat',
            AGENT_ACTION: 'agent_action',
            LLM_CALL: 'llm_call',
            HANDOFF_SEND: 'handoff_send',
            HANDOFF_RECV: 'handoff_recv',
            PHASE_COMPLETE: 'phase_complete'
        };

        // Initialize directory
        this.initializeDirectory();
    }

    /**
     * Initialize log directory
     */
    async initializeDirectory() {
        if (!this.config.autoCreateDir) {
            return;
        }

        try {
            await fs.mkdir(this.config.logDirectory, { recursive: true });
            log(`Data logger directory ready: ${this.config.logDirectory}`, 'DataLogger', 'INFO');
        } catch (error) {
            log(`Failed to create directory: ${error.message}`, 'DataLogger', 'ERROR');
        }
    }

    /**
     * Start a new experiment session
     */
    startExperiment(metadata = {}) {
        if (this.isActive) {
            log('Experiment already active', 'DataLogger', 'WARN');
            return;
        }

        this.isActive = true;
        this.config.experimentId = metadata.experimentId || this.config.experimentId || `exp_${Date.now()}`;
        this.config.logDirectory = metadata.logDirectory || this.config.logDirectory;
        this.startTime = Date.now();
        this.events = [];
        this.tasks = [];
        this.performance = [];
        this.currentTask = {
            taskId: metadata.taskId || null,
            taskName: metadata.taskName || metadata.goal || null,
            goal: metadata.goal || metadata.requirement || metadata.taskName || '',
            requirement: metadata.requirement || '',
            condition: metadata.condition || (this.config.experimentId.includes('dynamic') ? 'DYNAMIC' : 'STATIC'),
            mode: metadata.mode || (this.config.experimentId.includes('dynamic') ? 'DYNAMIC' : 'STATIC'),
            agentCount: metadata.agentCount || null,
            timeoutSeconds: metadata.timeoutSeconds || null,
            targetItems: metadata.targetItems || null,
            targetPlacements: metadata.targetPlacements || null
        };
        this.exportBaseFilename = null;
        this.initializeDirectory();

        log(`Experiment started: ${this.config.experimentId}`, 'DataLogger', 'INFO');

        this.logEvent(this.eventTypes.TASK_CREATE, {
            taskId: this.currentTask.taskId,
            goal: this.currentTask.goal,
            requirement: this.currentTask.requirement,
            taskName: this.currentTask.taskName,
            agentCount: this.currentTask.agentCount,
            condition: this.currentTask.condition,
            mode: this.currentTask.mode
        });
        if (this.currentTask.taskId) {
            this.logTask(this.currentTask.taskId, 'create', {
                taskName: this.currentTask.taskName,
                goal: this.currentTask.goal,
                condition: this.currentTask.condition
            });
        }
    }

    /**
     * Stop experiment session
     */
    async stopExperiment(finalData = {}) {
        if (!this.isActive) {
            return;
        }

        const duration = Date.now() - this.startTime;
        const taskId = finalData.taskId || this.currentTask?.taskId || null;
        const success = finalData.success !== undefined ? !!finalData.success : true;

        if (success) {
            this.logEvent(this.eventTypes.TASK_COMPLETE, {
                taskId,
                duration,
                finalInventories: finalData.finalInventories || null,
                success: true,
                reason: finalData.reason || ''
            });
            if (taskId) {
                this.logTask(taskId, 'complete', {
                    duration,
                    success: true
                });
            }
        } else {
            this.logEvent(this.eventTypes.TASK_FAIL, {
                taskId,
                duration,
                reason: finalData.reason || 'task_failed',
                finalInventories: finalData.finalInventories || null,
                success: false
            });
            if (taskId) {
                this.logTask(taskId, 'fail', {
                    duration,
                    success: false,
                    reason: finalData.reason || 'task_failed'
                });
            }
        }

        this.isActive = false;

        try {
            await this.exportData();
        } catch (error) {
            log(`Failed to export data: ${error.message}`, 'DataLogger', 'ERROR');
        }

        log(`Experiment stopped after ${duration}ms`, 'DataLogger', 'INFO');
    }

    /**
     * Log an event
     */
    logEvent(type, data = {}) {
        if (!this.config.logEvents || !this.startTime) {
            return;
        }

        const now = Date.now();
        const event = {
            timestamp: now,
            relativeTime: now - this.startTime,
            type: type,
            data: data
        };

        this.events.push(event);

        // Capture path and JSON now: a later experiment must not redirect queued writes.
        // The append-only journal also survives an interrupted run; exports stay unchanged.
        if (this.config.enableCsvLogging) {
            const filename = path.join(this.config.logDirectory, 'raw',
                `${this.config.experimentId}_agent_${this.config.loggerId}_events.jsonl`);
            const line = JSON.stringify(event) + '\n';
            this.eventWriteQueue = this.eventWriteQueue.then(async () => {
                await fs.mkdir(path.dirname(filename), { recursive: true });
                await fs.appendFile(filename, line, 'utf8');
            }).catch(error => {
                log(`Event journal write failed (${filename}): ${error.message}`, 'DataLogger', 'ERROR');
            });
        }

        // Log to console for debugging
        log(`[${type}] ${JSON.stringify(data)}`, 'DataLogger', 'DEBUG');
    }

    /**
     * Log task-related data
     */
    logTask(taskId, action, data = {}) {
        if (!this.config.logTasks || !this.startTime) {
            return;
        }

        const now = Date.now();
        const task = {
            timestamp: now,
            relativeTime: now - this.startTime,
            taskId: taskId,
            action: action,
            data: data
        };

        this.tasks.push(task);

        // Log to console for debugging
        log(`[TASK:${taskId}] ${action}: ${JSON.stringify(data)}`, 'DataLogger', 'DEBUG');
    }

    /**
     * Log performance metrics
     */
    logPerformance(metric, value, unit = '', data = {}) {
        if (!this.config.logPerformance || !this.startTime) {
            return;
        }

        const now = Date.now();
        const performance = {
            timestamp: now,
            relativeTime: now - this.startTime,
            metric: metric,
            value: value,
            unit: unit,
            data: data
        };

        this.performance.push(performance);

        // Log to console for debugging
        log(`[PERF] ${metric}: ${value} ${unit}`, 'DataLogger', 'DEBUG');
    }

    /**
     * Log task metrics
     */
    logTaskMetrics(taskId, metrics) {
        // Time to Completion (TTC)
        if (metrics.startTime && metrics.endTime) {
            const ttc = metrics.endTime - metrics.startTime;
            this.logPerformance('TTC', ttc, 'ms', {
                taskId: taskId,
                taskName: metrics.taskName
            });
        }

        // Task success rate
        if (metrics.success !== undefined) {
            this.logPerformance('task_success', metrics.success ? 1 : 0, '', {
                taskId: taskId
            });
        }

        // Number of assignments
        if (metrics.assignments) {
            this.logPerformance('task_assignments', metrics.assignments, '', {
                taskId: taskId
            });
        }

        // Task failures
        if (metrics.failures) {
            this.logPerformance('task_failures', metrics.failures, '', {
                taskId: taskId
            });
        }
    }

    setTaskMetadata(metadata = {}) {
        if (!this.currentTask) {
            this.currentTask = {};
        }
        this.currentTask = {
            ...this.currentTask,
            ...metadata
        };
    }

    logTaskAssignment(taskId, subtaskId, agentId, task = {}, metadata = {}) {
        this.logEvent(this.eventTypes.TASK_ASSIGN, {
            taskId,
            subtaskId,
            agentId,
            dagVersion: metadata.dagVersion ?? null,
            estimatedDuration: task.estimatedDuration ?? metadata.estimatedDuration ?? null,
            dependencies: task.dependencies || metadata.dependencies || [],
            agentInventory: metadata.agentInventory || [],
            taskName: task.name || metadata.taskName || '',
            taskDescription: task.description || metadata.taskDescription || '',
            retryCount: Number(task.retryCount || 0),
            rewriteCount: Number(task.rewriteCount || 0),
            replanCount: Number(task.replanCount || 0)
        });
        this.logTask(taskId || subtaskId, 'assign', {
            subtaskId,
            agentId
        });
    }

    logSubtaskStart(taskId, subtaskId, agentId, metadata = {}) {
        this.logEvent(this.eventTypes.SUBTASK_START, {
            taskId,
            subtaskId,
            agentId,
            ...metadata
        });
    }

    logSubtaskEnd(taskId, subtaskId, agentId, success, metadata = {}) {
        this.logEvent(this.eventTypes.SUBTASK_END, {
            taskId,
            subtaskId,
            agentId,
            success: !!success,
            ...metadata
        });
    }

    logElectionStart(metadata = {}) {
        this.logEvent(this.eventTypes.ELECTION_START, metadata);
    }

    logElectionEnd(metadata = {}) {
        this.logEvent(this.eventTypes.ELECTION_END, metadata);
    }

    logHeartbeat(metadata = {}) {
        this.logEvent(this.eventTypes.HEARTBEAT, metadata);
    }

    logMessageSend(metadata = {}) {
        this.logEvent(this.eventTypes.MSG_SEND, metadata);
    }

    logMessageReceive(metadata = {}) {
        this.logEvent(this.eventTypes.MSG_RECV, metadata);
    }

    logAgentAction(metadata = {}) {
        this.logEvent(this.eventTypes.AGENT_ACTION, metadata);
    }

    logLlmCall(metadata = {}) {
        this.logEvent(this.eventTypes.LLM_CALL, metadata);
    }

    /**
     * Export all data to CSV files
     */
    async exportData() {
        await this.eventWriteQueue;
        if (!this.config.enableCsvLogging) {
            return;
        }

        try {
            await fs.mkdir(this.config.logDirectory, { recursive: true });
            const rawLogDirectory = path.join(this.config.logDirectory, 'raw');
            await fs.mkdir(rawLogDirectory, { recursive: true });
            const rawBaseFilename = path.join(
                rawLogDirectory,
                `${this.config.experimentId}_agent_${this.config.loggerId}`
            );
            const aggregateBaseFilename = path.join(this.config.logDirectory, this.config.experimentId);
            this.exportBaseFilename = aggregateBaseFilename;

            // Export local raw events first so later aggregation can see this agent's data.
            await this.exportToCsv(`${rawBaseFilename}_events.csv`, this.events, [
                'timestamp',
                'relativeTime',
                'type',
                'data'
            ]);
            await fs.writeFile(`${rawBaseFilename}_events.json`, JSON.stringify(this.events, null, 2));

            await this.exportToCsv(`${rawBaseFilename}_tasks.csv`, this.tasks, [
                'timestamp',
                'relativeTime',
                'taskId',
                'action',
                'data'
            ]);

            const aggregatedEvents = await this.loadAggregatedEvents();
            const metrics = this.computeCollabBenchMetrics(aggregatedEvents);

            this.logPerformance('TCR', metrics.tcr, '', {
                taskId: this.currentTask?.taskId || null
            });
            this.logPerformance('TTC', metrics.ttc_seconds, 's', {
                taskId: this.currentTask?.taskId || null
            });
            this.logPerformance('CER', metrics.cer, '', {
                taskId: this.currentTask?.taskId || null,
                criticalPathMs: metrics.critical_path_ms
            });
            this.logPerformance('COI', metrics.coi, '', {
                taskId: this.currentTask?.taskId || null,
                communicationMs: metrics.communication_ms
            });
            this.logPerformance('llm_call_count', metrics.llm_call_count, '', {
                taskId: this.currentTask?.taskId || null
            });
            this.logPerformance('action_count', metrics.action_count, '', {
                taskId: this.currentTask?.taskId || null,
                uniqueActionCount: metrics.unique_action_count,
                duplicatedActionCount: metrics.duplicated_action_count
            });

            await this.exportToCsv(`${rawBaseFilename}_performance.csv`, this.performance, [
                'timestamp',
                'relativeTime',
                'metric',
                'value',
                'unit',
                'data'
            ]);

            await this.exportToCsv(`${aggregateBaseFilename}_metrics.csv`, [
                ...this.formatMetricsVertical(metrics),
                ...this.formatLeaderTrace(aggregatedEvents)
            ], [
                'metric',
                'value'
            ]);

            log('Data exported successfully', 'DataLogger', 'INFO');
        } catch (error) {
            log(`Failed to export data: ${error.message}`, 'DataLogger', 'ERROR');
        }
    }

    formatLeaderTrace(events) {
        // Each agent observes the same election; show it only once in metrics.
        const rounds = new Map();
        for (const { type, data } of events) {
            if (type !== this.eventTypes.ELECTION_END || data?.winnerId == null) continue;
            if (this.currentTask?.taskId && data.taskId !== this.currentTask.taskId) continue;
            if (!Number.isFinite(data.term)) continue;
            if (!rounds.has(data.term)) rounds.set(data.term, new Map());
            const leaders = rounds.get(data.term);
            const id = String(data.winnerId);
            if (!leaders.has(id) || (!leaders.get(id).winnerName && data.winnerName)) {
                leaders.set(id, data);
            }
        }
        return [...rounds].sort(([a], [b]) => a - b).map(([term, leaders], index) => ({
            metric: `phase_${index + 1}_leader`,
            value: `${leaders.size > 1 ? 'CONFLICT: ' : ''}${[...leaders].map(([id, data]) =>
                `${data.winnerName || 'Agent'} (ID: ${id}; term: ${term}; reason: ${data.reason || 'unknown'})`
            ).join(' | ').replace(/[\r\n]+/g, ' ')}`
        }));
    }

    async loadAggregatedEvents() {
        const prefix = `${this.config.experimentId}_agent_`;
        const rawLogDirectory = path.join(this.config.logDirectory, 'raw');
        try {
            const entries = await fs.readdir(rawLogDirectory);
            const eventFiles = entries
                .filter(name => name.startsWith(prefix) && name.endsWith('_events.json'))
                .map(name => path.join(rawLogDirectory, name));

            if (eventFiles.length === 0) {
                return [...this.events];
            }

            const aggregated = [];
            for (const filename of eventFiles) {
                try {
                    const content = await fs.readFile(filename, 'utf8');
                    const parsed = JSON.parse(content);
                    if (Array.isArray(parsed)) {
                        aggregated.push(...parsed);
                    }
                } catch (error) {
                    log(`Failed to read aggregated events from ${filename}: ${error.message}`, 'DataLogger', 'WARN');
                }
            }
            return aggregated.length > 0 ? aggregated : [...this.events];
        } catch (error) {
            log(`Failed to load aggregated events: ${error.message}`, 'DataLogger', 'WARN');
            return [...this.events];
        }
    }

    /**
     * Export array to CSV
     */
    async exportToCsv(filename, data, headers) {
        if (data.length === 0) {
            // Create empty file with headers
            await fs.writeFile(filename, headers.join(',') + '\n');
            return;
        }

        // Convert to CSV
        const csvRows = [];

        // Headers
        csvRows.push(headers.join(','));

        // Data rows
        for (const row of data) {
            const csvRow = headers.map(header => {
                const value = row[header];
                // Handle nested data
                if (typeof value === 'object' && value !== null) {
                    return `"${JSON.stringify(value).replace(/"/g, '""')}"`;
                }
                // Escape quotes and wrap in quotes if contains comma
                if (typeof value === 'string' && (value.includes(',') || value.includes('"'))) {
                    return `"${value.replace(/"/g, '""')}"`;
                }
                return value;
            });
            csvRows.push(csvRow.join(','));
        }

        // Write to file
        await fs.writeFile(filename, csvRows.join('\n'));

        log(`Exported ${data.length} rows to ${filename}`, 'DataLogger', 'INFO');
    }

    formatMetricsVertical(metrics = {}) {
        return Object.entries(metrics).map(([metric, value]) => ({
            metric,
            value: typeof value === 'object' && value !== null
                ? JSON.stringify(value)
                : value
        }));
    }

    computeCollabBenchMetrics(events = this.events) {
        const allEvents = (Array.isArray(events) ? events : this.events)
            .filter(Boolean)
            .sort((a, b) => (a.timestamp || 0) - (b.timestamp || 0));
        const taskCreateEvent = allEvents.find(event => event.type === this.eventTypes.TASK_CREATE);
        const successEvent = allEvents.find(event => event.type === this.eventTypes.TASK_COMPLETE);
        const failureEvent = [...allEvents].reverse().find(event => event.type === this.eventTypes.TASK_FAIL);
        const terminalEvent = successEvent || failureEvent;

        const startTimestamp = taskCreateEvent?.timestamp ?? this.startTime ?? Date.now();
        const endTimestamp = terminalEvent?.timestamp ?? Date.now();
        const actualTtcMs = Math.max(0, endTimestamp - startTimestamp);
        const actualTtcSeconds = actualTtcMs / 1000;
        const taskSucceeded = terminalEvent?.type === this.eventTypes.TASK_COMPLETE;

        const subtaskAssignments = allEvents.filter(event => event.type === this.eventTypes.TASK_ASSIGN);
        const subtaskEndEvents = allEvents.filter(event => event.type === this.eventTypes.SUBTASK_END);
        const subtaskOutcomeStats = this._computeSubtaskOutcomeStats(subtaskAssignments, subtaskEndEvents);
        const subtaskCount = subtaskOutcomeStats.subtaskCount;
        const subtaskSuccessCount = subtaskOutcomeStats.subtaskSuccessCount;
        const subtaskFailureCount = subtaskOutcomeStats.subtaskFailureCount;
        const subtaskCompletionRate = subtaskCount > 0 ? subtaskSuccessCount / subtaskCount : 0;
        const observedDurations = this._buildObservedDurationMap(allEvents);
        const criticalPathMs = this._computeCriticalPathMs(subtaskAssignments, observedDurations);
        const rawCer = actualTtcMs > 0 ? criticalPathMs / actualTtcMs : 0;
        const cer = Math.min(1, Math.max(0, rawCer));

        const mode = String(this.currentTask?.mode || '').toUpperCase();
        const electionMs = this._sumElectionOverheadMs(allEvents);
        const heartbeatCount = allEvents.filter(event => event.type === this.eventTypes.HEARTBEAT).length;
        const messageOverheadMs = this._estimateProtocolOverheadMs(allEvents, mode);
        const handoffMs = this._sumHandoffOverheadMs(allEvents);
        const communicationMs = mode === 'BASELINE'
            ? messageOverheadMs
            : electionMs +
                (heartbeatCount * this.config.heartbeatProcessCostMs) +
                messageOverheadMs +
                handoffMs;
        const coi = actualTtcMs > 0 ? communicationMs / actualTtcMs : 0;
        const actionStats = this._computeActionStats(allEvents);
        const llmCallCount = allEvents.filter(event => event.type === this.eventTypes.LLM_CALL).length;
        const recoveryStats = this._computeRecoveryStats(allEvents);

        return {
            experimentId: this.config.experimentId,
            taskId: this.currentTask?.taskId || '',
            taskName: this.currentTask?.taskName || '',
            condition: this.currentTask?.condition || '',
            mode: this.currentTask?.mode || '',
            startedAt: startTimestamp,
            endedAt: endTimestamp,
            tcr: taskSucceeded ? 1 : 0,
            ttc_seconds: Number(actualTtcSeconds.toFixed(3)),
            cer: Number(cer.toFixed(4)),
            coi: Number(coi.toFixed(4)),
            critical_path_ms: criticalPathMs,
            communication_ms: communicationMs,
            election_ms: electionMs,
            heartbeat_count: heartbeatCount,
            total_handoff_count: recoveryStats.totalHandoffCount,
            handoff_send_count: recoveryStats.handoffSendCount,
            handoff_recv_count: recoveryStats.handoffRecvCount,
            message_overhead_ms: messageOverheadMs,
            handoff_ms: handoffMs,
            llm_call_count: llmCallCount,
            action_count: actionStats.actionCount,
            unique_action_count: actionStats.uniqueActionCount,
            duplicated_action_count: actionStats.duplicatedActionCount,
            total_failed_task_recovery_count: recoveryStats.totalFailedTaskRecoveryCount,
            max_retries_on_single_subtask: recoveryStats.maxRetriesOnSingleSubtask,
            max_description_rewrites_on_single_subtask: recoveryStats.maxDescriptionRewritesOnSingleSubtask,
            max_subtask_replans_on_single_subtask: recoveryStats.maxSubtaskReplansOnSingleSubtask,
            total_full_dag_replans: recoveryStats.totalFullDagReplans,
            assignment_count: subtaskAssignments.length,
            subtask_count: subtaskCount,
            subtask_success_count: subtaskSuccessCount,
            subtask_failure_count: subtaskFailureCount,
            subtask_completion_rate: Number(subtaskCompletionRate.toFixed(4)),
            timeout_seconds: this.currentTask?.timeoutSeconds || 300
        };
    }

    _computeRecoveryStats(events = this.events) {
        const recoveryEvents = events.filter(event => event.type === this.eventTypes.RECOVERY);
        const assignmentEvents = events.filter(event => event.type === this.eventTypes.TASK_ASSIGN);
        const handoffSendCount = events.filter(event => event.type === this.eventTypes.HANDOFF_SEND).length;
        const handoffRecvCount = events.filter(event => event.type === this.eventTypes.HANDOFF_RECV).length;

        const retryBySubtask = new Map();
        const rewriteBySubtask = new Map();
        const replanBySubtask = new Map();

        const observeSubtaskCounts = (subtaskId, data = {}) => {
            if (!subtaskId) {
                return;
            }
            retryBySubtask.set(subtaskId, Math.max(
                retryBySubtask.get(subtaskId) || 0,
                Number(data.retryCount || 0)
            ));
            rewriteBySubtask.set(subtaskId, Math.max(
                rewriteBySubtask.get(subtaskId) || 0,
                Number(data.rewriteCount || 0)
            ));
            replanBySubtask.set(subtaskId, Math.max(
                replanBySubtask.get(subtaskId) || 0,
                Number(data.replanCount || 0)
            ));
        };

        for (const event of assignmentEvents) {
            observeSubtaskCounts(event.data?.subtaskId, event.data || {});
        }

        for (const event of recoveryEvents) {
            observeSubtaskCounts(event.data?.subtaskId, event.data || {});
        }

        const maxFromMap = map => {
            const values = Array.from(map.values());
            return values.length > 0 ? Math.max(...values) : 0;
        };

        return {
            totalFailedTaskRecoveryCount: recoveryEvents
                .filter(event => event.data?.action !== 'full_dag_replan')
                .length,
            totalFullDagReplans: recoveryEvents
                .filter(event => event.data?.action === 'full_dag_replan')
                .length,
            maxRetriesOnSingleSubtask: maxFromMap(retryBySubtask),
            maxDescriptionRewritesOnSingleSubtask: maxFromMap(rewriteBySubtask),
            maxSubtaskReplansOnSingleSubtask: maxFromMap(replanBySubtask),
            totalHandoffCount: handoffSendCount,
            handoffSendCount,
            handoffRecvCount
        };
    }

    _computeSubtaskOutcomeStats(assignments = [], endEvents = []) {
        const assignmentLookup = this._buildAssignmentInstanceLookup(assignments);
        const outcomes = new Map();

        for (const event of assignments) {
            const key = this._getSubtaskInstanceKey(event);
            if (!key) {
                continue;
            }
            if (!outcomes.has(key)) {
                outcomes.set(key, {
                    hasSuccess: false,
                    hasFailure: false
                });
            }
        }

        for (const event of endEvents) {
            const key = this._getSubtaskInstanceKey(event, assignmentLookup);
            if (!key) {
                continue;
            }
            if (!outcomes.has(key)) {
                outcomes.set(key, {
                    hasSuccess: false,
                    hasFailure: false
                });
            }
            const outcome = outcomes.get(key);
            if (event.data?.success) {
                outcome.hasSuccess = true;
            } else if (event.data?.success === false) {
                outcome.hasFailure = true;
            }
        }

        let subtaskSuccessCount = 0;
        let subtaskFailureCount = 0;
        for (const outcome of outcomes.values()) {
            if (outcome.hasSuccess) {
                subtaskSuccessCount += 1;
            } else if (outcome.hasFailure) {
                subtaskFailureCount += 1;
            }
        }

        return {
            subtaskCount: outcomes.size,
            subtaskSuccessCount,
            subtaskFailureCount
        };
    }

    _buildAssignmentInstanceLookup(assignments = []) {
        const lookup = new Map();
        for (const event of assignments) {
            const data = event.data || {};
            if (!data.subtaskId) {
                continue;
            }
            const lookupKey = this._getSubtaskLookupKey(data);
            if (!lookup.has(lookupKey)) {
                lookup.set(lookupKey, []);
            }
            lookup.get(lookupKey).push({
                timestamp: event.timestamp || 0,
                instanceKey: this._getSubtaskInstanceKey(event),
                dagVersion: data.dagVersion
            });
        }

        for (const records of lookup.values()) {
            records.sort((a, b) => a.timestamp - b.timestamp);
        }
        return lookup;
    }

    _getSubtaskLookupKey(data = {}) {
        return [
            data.taskId || '',
            data.subtaskId || ''
        ].join('::');
    }

    _getSubtaskInstanceKey(event = {}, assignmentLookup = null) {
        const data = event.data || {};
        const subtaskId = data.subtaskId;
        if (!subtaskId) {
            return null;
        }

        let dagVersion = data.dagVersion;
        if ((dagVersion === undefined || dagVersion === null) && assignmentLookup) {
            const records = assignmentLookup.get(this._getSubtaskLookupKey(data)) || [];
            for (let index = records.length - 1; index >= 0; index -= 1) {
                if (records[index].timestamp <= (event.timestamp || 0)) {
                    dagVersion = records[index].dagVersion;
                    break;
                }
            }
        }

        return [
            data.taskId || '',
            dagVersion === undefined || dagVersion === null ? 'unknown_dag' : `dag_${dagVersion}`,
            subtaskId
        ].join('::');
    }

    _computeCriticalPathMs(assignments, observedDurations = new Map()) {
        if (!assignments.length) {
            return 0;
        }

        const assignmentLookup = this._buildAssignmentInstanceLookup(assignments);
        const nodes = new Map();
        for (const event of assignments) {
            const subtaskKey = this._getSubtaskInstanceKey(event);
            if (!subtaskKey) {
                continue;
            }
            const data = event.data || {};
            nodes.set(subtaskKey, {
                durationMs: observedDurations.get(subtaskKey) ?? this._normalizeDurationMs(data.estimatedDuration),
                dependencies: Array.isArray(data.dependencies)
                    ? data.dependencies.map(depId => this._resolveDependencyInstanceKey(data, depId, assignmentLookup))
                    : []
            });
        }

        const memo = new Map();
        const visit = (nodeId, visiting = new Set()) => {
            if (!nodes.has(nodeId)) {
                return 0;
            }
            if (memo.has(nodeId)) {
                return memo.get(nodeId);
            }
            if (visiting.has(nodeId)) {
                return nodes.get(nodeId).durationMs;
            }

            visiting.add(nodeId);
            const node = nodes.get(nodeId);
            let bestPredecessor = 0;
            for (const depId of node.dependencies) {
                bestPredecessor = Math.max(bestPredecessor, visit(depId, visiting));
            }
            visiting.delete(nodeId);

            const total = bestPredecessor + node.durationMs;
            memo.set(nodeId, total);
            return total;
        };

        let criticalPathMs = 0;
        for (const nodeId of nodes.keys()) {
            criticalPathMs = Math.max(criticalPathMs, visit(nodeId));
        }

        return criticalPathMs;
    }

    _resolveDependencyInstanceKey(taskData = {}, dependencySubtaskId, assignmentLookup = new Map()) {
        const dependencyData = {
            taskId: taskData.taskId || '',
            subtaskId: dependencySubtaskId,
            dagVersion: taskData.dagVersion
        };
        const exactKey = this._getSubtaskInstanceKey({ data: dependencyData });
        const records = assignmentLookup.get(this._getSubtaskLookupKey(dependencyData)) || [];
        if (records.some(record => record.dagVersion === taskData.dagVersion)) {
            return exactKey;
        }
        return [
            taskData.taskId || '',
            'unknown_dag',
            dependencySubtaskId
        ].join('::');
    }

    _buildObservedDurationMap(events = this.events) {
        const startEvents = events.filter(event => event.type === this.eventTypes.SUBTASK_START);
        const endEvents = events.filter(event => event.type === this.eventTypes.SUBTASK_END);
        const assignmentEvents = events.filter(event => event.type === this.eventTypes.TASK_ASSIGN);
        const assignmentLookup = this._buildAssignmentInstanceLookup(assignmentEvents);
        const startsBySubtask = new Map();
        const durationsBySubtask = new Map();

        for (const startEvent of startEvents) {
            const subtaskKey = this._getSubtaskInstanceKey(startEvent, assignmentLookup);
            if (!subtaskKey) {
                continue;
            }
            if (!startsBySubtask.has(subtaskKey)) {
                startsBySubtask.set(subtaskKey, []);
            }
            startsBySubtask.get(subtaskKey).push(startEvent.timestamp);
        }

        for (const timestamps of startsBySubtask.values()) {
            timestamps.sort((a, b) => a - b);
        }

        for (const endEvent of endEvents) {
            const subtaskKey = this._getSubtaskInstanceKey(endEvent, assignmentLookup);
            const timestamps = startsBySubtask.get(subtaskKey);
            if (!subtaskKey || !timestamps?.length) {
                continue;
            }

            const startTimestamp = timestamps.shift();
            const durationMs = Math.max(0, endEvent.timestamp - startTimestamp);
            if (!durationsBySubtask.has(subtaskKey)) {
                durationsBySubtask.set(subtaskKey, []);
            }
            durationsBySubtask.get(subtaskKey).push(durationMs);
        }

        const observedDurations = new Map();
        for (const [subtaskKey, durations] of durationsBySubtask.entries()) {
            if (!durations.length) {
                continue;
            }
            observedDurations.set(subtaskKey, Math.min(...durations));
        }

        return observedDurations;
    }

    _sumElectionOverheadMs(events = this.events) {
        const electionEnds = events.filter(event => event.type === this.eventTypes.ELECTION_END);
        let total = 0;

        for (const event of electionEnds) {
            if (typeof event.data?.duration === 'number') {
                total += event.data.duration;
                continue;
            }

            const term = event.data?.term;
            const start = events.find(candidate =>
                candidate.type === this.eventTypes.ELECTION_START &&
                candidate.data?.term === term &&
                candidate.timestamp <= event.timestamp
            );
            if (start) {
                total += Math.max(0, event.timestamp - start.timestamp);
            }
        }

        return total;
    }

    _sumHandoffOverheadMs(events = this.events) {
        const sendEvents = events.filter(event => event.type === this.eventTypes.HANDOFF_SEND);
        const recvEvents = events.filter(event => event.type === this.eventTypes.HANDOFF_RECV);
        let total = 0;

        for (const sendEvent of sendEvents) {
            const matchingRecv = recvEvents.find(recvEvent =>
                recvEvent.data?.globalTaskId === sendEvent.data?.globalTaskId &&
                recvEvent.timestamp >= sendEvent.timestamp
            );
            if (matchingRecv) {
                total += Math.max(0, matchingRecv.timestamp - sendEvent.timestamp);
            }
        }

        return total;
    }

    _estimateProtocolOverheadMs(events = this.events, mode = '') {
        const sentMessages = events.filter(event => {
            if (event.type !== this.eventTypes.MSG_SEND) {
                return false;
            }
            if (mode === 'BASELINE') {
                return event.data?.category === 'baseline_free_chat';
            }
            return event.data?.category !== 'baseline';
        });
        let total = 0;

        for (const event of sentMessages) {
            total += this.config.protocolMessageCostMs;
            if (event.data?.fragmented) {
                total += this.config.fragmentedMessageExtraCostMs;
            }
        }

        return total;
    }

    _computeActionStats(events = this.events) {
        const actionEvents = events.filter(event => event.type === this.eventTypes.AGENT_ACTION);
        const actionAgents = new Map();

        for (const event of actionEvents) {
            const key = this._normalizeActionKey(event.data);
            if (!key) {
                continue;
            }
            if (!actionAgents.has(key)) {
                actionAgents.set(key, new Set());
            }
            if (event.data?.agentId != null) {
                actionAgents.get(key).add(String(event.data.agentId));
            }
        }

        const duplicatedActionCount = Array.from(actionAgents.values())
            .filter(agentIds => agentIds.size > 1)
            .length;

        return {
            actionCount: actionEvents.length,
            uniqueActionCount: actionAgents.size,
            duplicatedActionCount
        };
    }

    _normalizeActionKey(data = {}) {
        const raw = data.commandExecuted || data.action || '';
        return String(raw)
            .toLowerCase()
            .replace(/\s+/g, ' ')
            .replace(/\([^)]*\)/g, '')
            .trim();
    }

    _normalizeDurationMs(duration) {
        if (typeof duration === 'number' && Number.isFinite(duration)) {
            return duration > 0 ? duration : 1000;
        }
        if (typeof duration === 'string') {
            const numeric = Number(duration);
            if (Number.isFinite(numeric) && numeric > 0) {
                return numeric;
            }
            const minuteMatch = duration.match(/(\d+(?:\.\d+)?)\s*(m|min|minute)/i);
            if (minuteMatch) {
                return Number(minuteMatch[1]) * 60000;
            }
            const secondMatch = duration.match(/(\d+(?:\.\d+)?)\s*(s|sec|second)/i);
            if (secondMatch) {
                return Number(secondMatch[1]) * 1000;
            }
        }
        return 1000;
    }

    _countDistinct(values) {
        return new Set(values).size;
    }

    /**
     * Get summary statistics
     */
    getSummary() {
        const summary = {
            experimentId: this.config.experimentId,
            startTime: this.startTime,
            endTime: Date.now(),
            duration: Date.now() - this.startTime,
            totalEvents: this.events.length,
            totalTasks: this.tasks.length,
            totalPerformanceMetrics: this.performance.length,
            mode: this.currentTask?.mode || (this.config.experimentId.includes('dynamic') ? 'DYNAMIC' : 'STATIC')
        };

        const metrics = this.computeCollabBenchMetrics();
        summary.tcr = metrics.tcr;
        summary.ttcSeconds = metrics.ttc_seconds;
        summary.cer = metrics.cer;
        summary.coi = metrics.coi;

        // Calculate statistics
        if (this.performance.length > 0) {
            const ttcMetrics = this.performance.filter(p => p.metric === 'TTC');
            if (ttcMetrics.length > 0) {
                summary.avgTTC = ttcMetrics.reduce((sum, p) => sum + p.value, 0) / ttcMetrics.length;
                summary.minTTC = Math.min(...ttcMetrics.map(p => p.value));
                summary.maxTTC = Math.max(...ttcMetrics.map(p => p.value));
            }

            const successMetrics = this.performance.filter(p => p.metric === 'task_success');
            if (successMetrics.length > 0) {
                summary.successRate = successMetrics.reduce((sum, p) => sum + p.value, 0) / successMetrics.length;
            }
        }

        return summary;
    }

    /**
     * Generate experimental report
     */
    async generateReport() {
        const summary = this.getSummary();

        const report = `
# Experiment Report: ${summary.experimentId}

## Summary
- **Mode**: ${summary.mode}
- **Duration**: ${summary.duration}ms
- **Total Events**: ${summary.totalEvents}
- **Total Tasks**: ${summary.totalTasks}
- **Total Performance Metrics**: ${summary.totalPerformanceMetrics}

## Performance Metrics
- **Average TTC**: ${summary.avgTTC ? summary.avgTTC.toFixed(2) + 'ms' : 'N/A'}
- **Min TTC**: ${summary.minTTC ? summary.minTTC + 'ms' : 'N/A'}
- **Max TTC**: ${summary.maxTTC ? summary.maxTTC + 'ms' : 'N/A'}
- **Success Rate**: ${summary.successRate !== undefined ? (summary.successRate * 100).toFixed(2) + '%' : 'N/A'}
- **TCR**: ${summary.tcr}
- **TTC (seconds)**: ${summary.ttcSeconds}
- **CER**: ${summary.cer}
- **COI**: ${summary.coi}

## Recent Events
${this.events.slice(-10).map(e => `- [${e.relativeTime}ms] ${e.type}: ${JSON.stringify(e.data)}`).join('\n')}

## Tasks Completed
${this.tasks.filter(t => t.action === 'complete').slice(-5).map(t => `- [${t.relativeTime}ms] Task ${t.taskId} completed`).join('\n')}
        `;

        // Save report
        const reportPath = `${this.config.logDirectory}/${this.config.experimentId}_report.md`;
        await fs.writeFile(reportPath, report);

        log(`Report generated: ${reportPath}`, 'DataLogger', 'INFO');
        return reportPath;
    }
}

// Export for use in other modules
export default DataLogger;

/**
 * Collaboration Plugin for minecraft-ai
 *
 * Implements the core architecture of VillagerAgent, including task decomposition, agent collaboration, and environment awareness.
 * Through the collaboration of the task decomposer, agent controller, state manager, and base agent,
 * manages the full process from complex task decomposition to execution.
 */


import { DynamicCoordinator } from './modules/dynamic_coordinator.js';
import { StaticCoordinator } from './modules/static_coordinator.js';
import { BaselineCoordinator } from './modules/baseline_coordinator.js';
import { StateManager } from './modules/state_manager.js';
import { BaseAgent } from './modules/base_agent.js';
import { log } from './modules/utils.js';
import { DataLogger } from './data_logger.js';
import fs from 'fs/promises';
import path from 'path';

export class PluginInstance {
    constructor(agent) {
        this.agent = agent;
        this.config = null;
        this.experimentMode = 'DYNAMIC'; // Default to dynamic mode
        this.updateIntervalId = null;

        // Initialize core components that don't require count_id
        this.stateManager = new StateManager(agent);

        // Delay initialization of components requiring count_id until init()
        this.baseAgent = null;
        this.agentController = null;
        this.dataLogger = null;
        
        // Task execution state
        this.activeTaskIds = new Set();
        this.maxConcurrentTasks = 3;
        // Store task callback functions
        this.taskCallbacks = new Map();
        this.taskTimeouts = new Map();
        this.taskTimeoutMs = 300000;

        log(`Collaboration Plugin constructor called for agent: ${agent.name}`, 'Collaboration');
    }

    static ENV_UPDATE_INTERVAL_MS = 60000;

    /**
     * Initialize the plugin
     */
    async init() {
        try {
            // Load configuration
            await this._loadConfig();
            this.taskTimeoutMs = Number.isFinite(this.config?.experiment_settings?.experiment_timeout_ms)
                ? this.config.experiment_settings.experiment_timeout_ms
                : 300000;

            // Initialize components in sequence
            // Initialize components requiring count_id now that agent is ready
            this.baseAgent = new BaseAgent(this.agent.count_id, this.agent.bot, this.agent.prompter, this.agent);

            const sharedCoordinatorConfig = {
                ...(this.config?.experiment_settings || {}),
                advancement_decomposition: this.config?.advancement_decomposition,
                election: {
                    electionTimeout: this.config?.experiment_settings?.election_timeout,
                    heartbeatInterval: this.config?.experiment_settings?.heartbeat_interval,
                    leaderTimeout: this.config?.experiment_settings?.election_timeout,
                    failureThreshold: this.config?.experiment_settings?.leader_failure_threshold
                }
            };

            // Create appropriate coordinator based on experiment mode
            if (this.experimentMode === 'BASELINE') {
                log('Using Baseline Coordinator for experiment', 'Collaboration', 'INFO');
                this.agentController = new BaselineCoordinator(
                    this.stateManager,
                    this.agent.count_id,
                    this.agent.prompter,
                    this.agent,
                    sharedCoordinatorConfig
                );
            } else if (this.experimentMode === 'STATIC') {
                log('Using Static Coordinator for experiment', 'Collaboration', 'INFO');
                this.agentController = new StaticCoordinator(
                    this.stateManager,
                    this.agent.count_id,
                    this.agent.prompter,
                    this.agent,
                    {
                        ...sharedCoordinatorConfig,
                        ...(this.config?.static_coordinator || {}),
                        fixedLeaderId: this.config?.static_coordinator?.fixed_leader_id
                    }
                );
            } else {
                log('Using Dynamic Coordinator for experiment', 'Collaboration', 'INFO');
                this.agentController = new DynamicCoordinator(
                    this.stateManager,
                    this.agent.count_id,
                    this.agent.prompter,
                    this.agent,
                    sharedCoordinatorConfig
                );
            }
            
            // Register base agent
            this.agentController.registerAgent(this.agent.count_id, this.baseAgent);
            this._initializeDataLogger();
            this._hookLlmCallLogging();
            
            // Set task completion callback
            this.agentController.setTaskCompletionCallback(async (taskId, result) => {
                log(`Task ${taskId} completed with result: ${JSON.stringify(result)}`, 'Collaboration', 'INFO');
                const taskSucceeded = result?.success ?? result?.completed ?? false;
                try {
                    await this._finalizeTaskLogging(taskId, result);
                } catch (error) {
                    log(`Failed to finalize task logging for ${taskId}: ${error.message}`, 'Collaboration', 'ERROR');
                }
                // Call corresponding task callback
                if (this.taskCallbacks.has(taskId)) {
                    const resolve = this.taskCallbacks.get(taskId);
                    resolve({
                        success: taskSucceeded,
                        message: taskSucceeded
                            ? `Task ${taskId} completed successfully`
                            : `Task ${taskId} completed with failures`,
                        result: result,
                        taskId: taskId
                    });
                    this.taskCallbacks.delete(taskId);
                    this.activeTaskIds.delete(taskId);
                }
                this._clearTaskTimeout(taskId);
            });
            
            await this.stateManager.init();
            
            // Set up periodic updates
            this._setupPeriodicUpdates();

            log('Collaboration Plugin fully initialized', 'Collaboration');
        } catch (error) {
            log(`Error during initialization: ${error.message}`, 'Collaboration', 'ERROR');
            throw error;
        }
    }

    _initializeDataLogger() {
        const logDirectory = path.resolve('./src/plugins/Collaboration/logs');
        this.dataLogger = new DataLogger({
            experimentId: `collaboration_${this.experimentMode.toLowerCase()}`,
            logDirectory,
            loggerId: String(this.agent.count_id)
        });

        this.baseAgent.dataLogger = this.dataLogger;
        this.agentController.dataLogger = this.dataLogger;
        if (this.agentController.messageProtocol) {
            this.agentController.messageProtocol.dataLogger = this.dataLogger;
        }
        if (this.agentController.electionManager) {
            this.agentController.electionManager.dataLogger = this.dataLogger;
        }
    }

    _hookLlmCallLogging() {
        const hookModel = (model, label) => {
            if (!model || typeof model.sendRequest !== 'function' || model.__collaborationLlmHooked) {
                return;
            }

            const originalSendRequest = model.sendRequest.bind(model);
            model.sendRequest = async (...args) => {
                const startedAt = Date.now();
                try {
                    return await originalSendRequest(...args);
                } finally {
                    if (this.dataLogger?.isActive) {
                        this.dataLogger.logLlmCall({
                            model: model.model || model.name || label,
                            durationMs: Date.now() - startedAt
                        });
                    }
                }
            };
            model.__collaborationLlmHooked = true;
        };

        hookModel(this.agent.prompter?.chat_model, 'chat_model');
        hookModel(this.agent.prompter?.code_model, 'code_model');
    }

    /**
     * Get plugin-provided commands
     */
    getPluginActions() {
        return [
            {                
                name: '!collaborationTask',                
                description: 'Create and manage a task using the Collaboration system',                
                params: {
                    'task_name': { 
                        type: 'string', 
                        description: 'Name of the task to create', 
                        required: true 
                    },
                    'requirement': { 
                        type: 'string', 
                        description: 'Detailed requirements for the task', 
                        required: true 
                    }
                },
                perform: async function (agent, task_name, requirement) {
                    try {
                        log(`Received task parameters - task_name: '${task_name}', requirement: '${requirement}'`, 'Collaboration', 'DEBUG');

                        if (!task_name || !requirement) {
                            log('Missing task parameters', 'Collaboration', 'WARN');
                            return 'Error: Task name and requirement are required';
                        }
                        // Find the plugin instance from the agent's plugin manager
                        const collaborationPlugin = agent.plugin.plugins['Collaboration'];
                        if (!collaborationPlugin) {
                            return 'Error: Collaboration plugin not found';
                        }
                        let taskResult = await collaborationPlugin._handleNewTask(task_name, requirement);
                        taskResult = typeof taskResult === 'object' && taskResult !== null ? taskResult : {};
                        taskResult.subtasks = Array.isArray(taskResult.subtasks) ? taskResult.subtasks : [];
                        return collaborationPlugin._formatTaskResultForCommand(taskResult);
                    } catch (error) {
                        log(`Task processing error: ${error.message}`, 'Collaboration', 'ERROR');
                        return `Failed to process task - ${error.message}`;
                    }
                }
            },
            {
                name: '!collaborationStatus',
                description: 'Get the current Collaboration system status',
                params: {},
                perform: async (agent) => {
                    return await this._getSystemStatus();
                }
            },
            {
                name: '!collaborationCancel',
                description: 'Cancel a running task',
                params: {
                    'task_id': { 
                        type: 'string', 
                        description: 'ID of the task to cancel' 
                    }
                },
                perform: async (agent, task_id) => {
                    return await this._cancelTask(task_id);
                }
            }
        ];
    }

    /**
     * Handle new task
     * @private
     */
    async _handleNewTask(taskName, requirement) {
        return new Promise(async (resolve, reject) => {
            let globalTask = null;
            try {
                log(`Handling new task: ${taskName}`, 'Collaboration', 'INFO');

                // Check current active task count
                if (this.activeTaskIds.size >= this.maxConcurrentTasks) {
                    return resolve({
                            success: false,
                            message: `Maximum concurrent tasks (${this.maxConcurrentTasks}) reached. Please cancel some tasks first.`,
                            subtasks: []
                        });
                }
                
                // Create global task object
                globalTask = {
                    id: `task_${Date.now()}`,
                    name: taskName,
                    requirement,
                    createdAt: Date.now(),
                    status: 'pending'
                };
                
                // Parse advancement slugs from requirement if present
                // Format: "requirement text [adv:story/mine_stone,story/upgrade_tools]"
                const advMatch = requirement.match(/\[adv:([\w\/:,\s]+)\]/);
                if (advMatch) {
                    const slugs = advMatch[1].split(',').map(s => s.trim()).filter(Boolean);
                    if (slugs.length > 0) {
                        globalTask.advancementSlugs = slugs;
                        log(`Parsed advancement slugs from requirement: ${slugs.join(', ')}`, 'Collaboration', 'INFO');
                    }
                }
                
                // Store task callback
                this.taskCallbacks.set(globalTask.id, resolve);
                this.activeTaskIds.add(globalTask.id);
                this._startTaskLogging(globalTask);
                this._scheduleTaskTimeout(globalTask);
                
                // Trigger election when new task received
                log(`User task command received, triggering election for: ${taskName}`, 'Collaboration', 'INFO');
                // Pass complete global task object to election process
                await this.agentController.startElection(globalTask);
                
            } catch (error) {
                log(`Error handling new task: ${error.message}`, 'Collaboration', 'ERROR');
                await this._stopTaskLoggingOnFailure({
                    taskId: globalTask?.id || null,
                    reason: error.message
                });
                reject({
                    success: false,
                    message: `Failed to create task: ${error.message}`
                });
            }
        });
    }

    /**
     * Get system status
     * @private
     */
    async _getSystemStatus() {
        try {
            // Get environment state
            const environmentState = await this.stateManager.getEnvironmentState();
            
            // Get agent state
            const agentState = await this.stateManager.getAgentState(this.agent.count_id);
            
            // Get executable tasks
            const executableTasks = await this.agentController.getTaskDecomposer().getExecutableTasks();
            
            // Get active tasks
            const activeTasks = Array.from(this.activeTaskIds);
            
            return {
                success: true,
                environment: {
                    time: environmentState.time,
                    weather: environmentState.weather,
                    nearbyEntities: environmentState.entities ? environmentState.entities.length : 0
                },
                agent: {
                    position: agentState.position,
                    health: agentState.health,
                    food: agentState.food,
                    inventorySize: agentState.inventory ? agentState.inventory.length : 0
                },
                tasks: {
                    active: activeTasks,
                    executable: executableTasks,
                    assignments: Array.from(this.agentController.getTaskAssignments())
                }
            };
        } catch (error) {
            log(`Error getting system status: ${error.message}`, 'Collaboration', 'ERROR');
            return {
                success: false,
                message: `Failed to get status: ${error.message}`
            };
        }
    }

    /**
     * Cancel a task
     * @private
     */
    async _cancelTask(taskId) {
        try {
            log(`Cancelling task: ${taskId}`, 'Collaboration', 'INFO');

            // Check if the task exists
            if (!this.activeTaskIds.has(taskId)) {
                return {
                    success: false,
                    message: `Task ${taskId} not found or already completed`
                };
            }
            
            // Mark task as completed (cancelled)
            await this.agentController.markTaskCompleted(taskId, 'cancelled');
            
            // Remove from active tasks
            this.activeTaskIds.delete(taskId);
            this._clearTaskTimeout(taskId);
            await this._stopTaskLoggingOnFailure({
                taskId,
                reason: 'cancelled'
            });
            
            return {
                success: true,
                message: `Task ${taskId} cancelled successfully`
            };
        } catch (error) {
            log(`Error cancelling task: ${error.message}`, 'Collaboration', 'ERROR');
            return {
                success: false,
                message: `Failed to cancel task: ${error.message}`
            };
        }
    }

    _startTaskLogging(globalTask) {
        if (!this.dataLogger) {
            return;
        }

        const experimentId = this._buildExperimentId(globalTask);
        const condition = `${this.experimentMode}-Manual`;
        const taskLogDirectory = path.resolve('./src/plugins/Collaboration/logs', experimentId);
        globalTask.logging = {
            experimentId,
            logDirectory: taskLogDirectory,
            taskId: globalTask.id,
            taskName: globalTask.name,
            goal: globalTask.requirement,
            requirement: globalTask.requirement,
            condition,
            mode: this.experimentMode,
            agentCount: this._estimateAgentCount(),
            timeoutSeconds: this.taskTimeoutMs / 1000
        };
        this.dataLogger.startExperiment(globalTask.logging);
    }

    async _finalizeTaskLogging(taskId, result) {
        if (!this.dataLogger?.isActive) {
            return;
        }

        const finalInventories = await this._collectFinalInventories();
        this._clearTaskTimeout(taskId);
        await this.dataLogger.stopExperiment({
            taskId,
            success: !!(result?.success ?? result?.completed),
            reason: result?.reason || ((result?.success ?? result?.completed) ? '' : 'task_failed'),
            finalInventories
        });
    }

    async _stopTaskLoggingOnFailure({ taskId, reason }) {
        if (!this.dataLogger?.isActive) {
            return;
        }

        const finalInventories = await this._collectFinalInventories();
        if (taskId) {
            this._clearTaskTimeout(taskId);
        }
        await this.dataLogger.stopExperiment({
            taskId,
            success: false,
            reason,
            finalInventories
        });
    }

    async _collectFinalInventories() {
        const agentIds = typeof this.agentController._getKnownAgentIds === 'function'
            ? this.agentController._getKnownAgentIds()
            : [String(this.agent.count_id)];

        const finalInventories = {};
        const localAgentId = String(this.agent.count_id);
        for (const agentId of agentIds) {
            try {
                // Terminal export must never wait for getAgentState(): a cache miss
                // there can issue an unbounded LLM request before metrics are saved.
                // Remote inventories are last-known observations, not fresh snapshots.
                const inventory = String(agentId) === localAgentId
                    ? this.stateManager.bot?.inventory?.items?.()
                    : this.stateManager.agentStates.get(String(agentId))?.inventory;
                finalInventories[String(agentId)] = Array.isArray(inventory)
                    ? inventory.map(item => ({ name: item.name, count: item.count, slot: item.slot }))
                    : null;
            } catch (error) {
                finalInventories[String(agentId)] = null;
            }
        }

        return finalInventories;
    }

    _estimateAgentCount() {
        if (typeof this.agentController?._getKnownAgentIds === 'function') {
            return this.agentController._getKnownAgentIds().length;
        }
        return 1;
    }

    _buildExperimentId(globalTask) {
        const safeTaskName = (globalTask?.name || 'task')
            .replace(/[^a-zA-Z0-9_-]+/g, '_')
            .replace(/^_+|_+$/g, '')
            .slice(0, 40) || 'task';
        return `${safeTaskName}_${this.experimentMode.toLowerCase()}_${Date.now()}`;
    }

    _formatTaskResultForCommand(taskResult) {
        const success = !!taskResult?.success;
        const taskId = taskResult?.taskId || 'unknown_task';
        const message = typeof taskResult?.message === 'string' && taskResult.message.length > 0
            ? taskResult.message
            : (success ? `Task ${taskId} completed successfully` : `Task ${taskId} failed`);

        const subtasks = Array.isArray(taskResult?.result?.subtasks)
            ? taskResult.result.subtasks
            : Array.isArray(taskResult?.subtasks)
                ? taskResult.subtasks
                : [];

        return [
            `success=${success}`,
            `taskId=${taskId}`,
            `message=${message}`,
            `subtasks=${subtasks.length}`
        ].join(' | ');
    }

   

    /**
     * Set up periodic updates
     * @private
     */
    _setupPeriodicUpdates() {
        // Update environment data every minute
        this.updateIntervalId = setInterval(async () => {
            try {
                if (this.activeTaskIds.size > 0) {
                    await this.stateManager.updateEnvironmentState();
                    // Update agent state with correct count_id
                    await this.stateManager.updateAgentState(this.agent.count_id);
                }
            } catch (error) {
                log(`Error in periodic update: ${error.message}`, 'Collaboration', 'ERROR');
            }
        }, PluginInstance.ENV_UPDATE_INTERVAL_MS);
    }

    /**
     * Load experiment configuration
     * @private
     */
    async _loadConfig() {
        try {
            const configPath = './src/plugins/Collaboration/config.json';
            const configData = await fs.readFile(configPath, 'utf8');
            this.config = JSON.parse(configData);
            this.experimentMode = String(this.config.experiment_mode || 'DYNAMIC').toUpperCase();

            log(`Configuration loaded: mode=${this.experimentMode}`, 'Collaboration', 'INFO');
        } catch (error) {
            log(`Failed to load config, using defaults: ${error.message}`, 'Collaboration', 'WARN');
            // Use default configuration
            this.config = {
                experiment_mode: 'DYNAMIC',
                experiment_settings: {
                    max_concurrent_tasks: 3,
                    experiment_timeout_ms: 300000,
                    election_timeout: 30000,
                    heartbeat_interval: 5000
                }
            };
            this.experimentMode = 'DYNAMIC';
        }
    }

    /**
     * Get current experiment mode
     */
    getExperimentMode() {
        return this.experimentMode;
    }

    /**
     * Clean up plugin resources
     */
    async cleanup() {
        try {
            log('Cleaning up Collaboration Plugin resources', 'Collaboration', 'INFO');

            // Clear intervals
            if (this.updateIntervalId) {
                clearInterval(this.updateIntervalId);
                this.updateIntervalId = null;
            }
            
            // Cancel all active tasks
            for (const taskId of this.activeTaskIds) {
                try {
                    await this._cancelTask(taskId);
                } catch (error) {
                    log(`Error cancelling task ${taskId}: ${error.message}`, 'Collaboration', 'ERROR');
                }
            }
            
            // Clean up all components
            await Promise.all([
                this.stateManager.cleanup(),
                this.agentController.getTaskDecomposer().cleanup(),
                this.agentController.cleanup(),
                this.baseAgent.cleanup(),
        
            ]);
            
            // Reset state
            this.activeTaskIds.clear();
            for (const timeoutId of this.taskTimeouts.values()) {
                clearTimeout(timeoutId);
            }
            this.taskTimeouts.clear();

            log('Collaboration Plugin cleanup completed successfully', 'Collaboration', 'INFO');

        } catch (error) {
            log(`Error during cleanup: ${error.message}`, 'Collaboration', 'ERROR');
            throw error;
        }
    }

    _scheduleTaskTimeout(globalTask) {
        this._clearTaskTimeout(globalTask.id);

        const timeoutId = setTimeout(async () => {
            try {
                if (!this.activeTaskIds.has(globalTask.id)) {
                    return;
                }

                log(`Task ${globalTask.id} timed out after ${this.taskTimeoutMs}ms`, 'Collaboration', 'WARN');
                try {
                    this.agentController.messageProtocol?.sendMessage('td', 'task', {
                        globalTaskId: globalTask.id,
                        status: 'failed',
                        reason: 'timeout',
                        duration: this.taskTimeoutMs
                    });
                } catch (broadcastError) {
                    log(`Failed to broadcast timeout for task ${globalTask.id}: ${broadcastError.message}`, 'Collaboration', 'WARN');
                }
                await this._stopTaskLoggingOnFailure({
                    taskId: globalTask.id,
                    reason: 'timeout'
                });
                this.activeTaskIds.delete(globalTask.id);

                if (this.taskCallbacks.has(globalTask.id)) {
                    const resolve = this.taskCallbacks.get(globalTask.id);
                    resolve({
                        success: false,
                        message: `Task ${globalTask.id} timed out after ${Math.round(this.taskTimeoutMs / 1000)} seconds`,
                        result: {
                            success: false,
                            taskId: globalTask.id,
                            taskName: globalTask.name,
                            timeout: true,
                            duration: this.taskTimeoutMs
                        },
                        taskId: globalTask.id
                    });
                    this.taskCallbacks.delete(globalTask.id);
                }
            } catch (error) {
                log(`Failed to handle timeout for task ${globalTask.id}: ${error.message}`, 'Collaboration', 'ERROR');
            } finally {
                this._clearTaskTimeout(globalTask.id);
            }
        }, this.taskTimeoutMs);

        this.taskTimeouts.set(globalTask.id, timeoutId);
    }

    _clearTaskTimeout(taskId) {
        const timeoutId = this.taskTimeouts.get(taskId);
        if (timeoutId) {
            clearTimeout(timeoutId);
            this.taskTimeouts.delete(taskId);
        }
    }
}

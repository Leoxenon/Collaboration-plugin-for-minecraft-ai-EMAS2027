/**
 * Base Agent for Collaboration
 * Implements task execution and feedback following VillagerAgent's ReAct framework
 */

import { log } from './utils.js';


export class BaseAgent {
    constructor(agentId, bot, prompter, agent) {
        this.agentId = agentId;
        this.bot = bot;
        this.agent = agent;
        this.prompter = prompter;

        // How many commands the underlying agent may execute per assigned subtask.
        // NOTE: Collaboration plugin now runs subtasks in a SINGLE handleMessage iteration for controllability.
        // Keep this as a fallback default, but _executeTaskInternal() will clamp to 1.
        this.subtaskMaxResponses = 6;
        
        // Task queue for sequential execution
        this.taskQueue = [];
        this.isExecutingTask = false;
    }

    static TRUNCATE_PROGRESS_PRIMARY = 80;
    static TRUNCATE_COMPLETION_FEEDBACK = 80;
    static TRUNCATE_FAILURE_PRIMARY = 100;
    static TRUNCATE_FAILURE_SECONDARY = 50;
    static EXECUTION_SETTLE_TIMEOUT_MS = 30000;
    static EXECUTION_SETTLE_IDLE_POLL_MS = 500;
    static EXECUTION_SETTLE_STABLE_WINDOW_MS = 1500;
    static EXECUTION_SETTLE_STABLE_POLLS = 3;

    _hasLeader(controller) {
        return !!controller && (controller.currentLeaderId === 0 || !!controller.currentLeaderId) && controller.electionState !== 'leader';
    }

    _sendTaskMessageFallback(prefix, data, controller) {
        const messageContent = JSON.stringify(data, null, 0);
        const fullMessage = `${prefix}${messageContent}`;
        if (controller && controller.stateManager && controller.stateManager.bot) {
            // Ensure message is sent as a plain string to avoid command parsing issues
            controller.stateManager.bot.chat(fullMessage.toString());
        }
        return fullMessage.length;
    }

    _getMemoryBank() {
        if (this.agent?.history?.memory && typeof this.agent.history.memory === 'object') {
            return this.agent.history.memory;
        }
        if (this.bot?.memory && typeof this.bot.memory === 'object') {
            return this.bot.memory;
        }
        return null;
    }

    _rememberTask(taskId, taskDescription) {
        const memoryBank = this._getMemoryBank();
        if (!memoryBank) {
            log('BaseAgent: WARNING - Could not access memory for persistent task storage', 'BaseAgent', 'WARN');
            return null;
        }

        if (!memoryBank.bank || typeof memoryBank.bank !== 'object') {
            memoryBank.bank = {};
        }

        memoryBank.bank.current_task = taskDescription;
        memoryBank.bank.task_id = taskId;
        log(`BaseAgent: Stored task in memory.bank: "${taskDescription}"`, 'BaseAgent', 'DEBUG');
        return memoryBank;
    }

    _clearRememberedTask(taskId, memoryBank = this._getMemoryBank()) {
        if (memoryBank?.bank?.task_id !== taskId) {
            return;
        }

        delete memoryBank.bank.current_task;
        delete memoryBank.bank.task_id;
        log(`BaseAgent: Cleaned up task ${taskId} from memory.bank`, 'BaseAgent', 'DEBUG');
    }

    _getRememberedTaskDescription(fallbackDescription) {
        const rememberedTask = this._getMemoryBank()?.bank?.current_task;
        if (typeof rememberedTask === 'string' && rememberedTask.length > 0) {
            log(`BaseAgent: Retrieved task from memory.bank: "${rememberedTask}"`, 'BaseAgent', 'DEBUG');
            return rememberedTask;
        }

        log('BaseAgent: WARNING - Could not retrieve task from memory.bank, using fallback', 'BaseAgent', 'WARN');
        return fallbackDescription;
    }

    /**
     * Initialize agent
     */
    async init() {
        log(`Initializing agent: ${this.agentId}`, 'BaseAgent', 'INFO');
    }

    /**
     * Clean up agent resources
     */
    async cleanup() {
        log(`Cleaning up agent: ${this.agentId}`, 'BaseAgent', 'INFO');
        this.taskQueue = [];
        this.isExecutingTask = false;
    }


    /**
     * Execute assigned task (new version: based on handleMessage)
     * Tasks are queued and executed sequentially to avoid conflicts
     * @param {string} taskId - Task ID
     * @param {Object} task - Task object
     * @param {Object} controller - AgentController instance (for callbacks and state management)
     * @returns {Promise<Object>} - Execution result
     */
    async executeAssignedTask(taskId, task, controller) {
        log(`BaseAgent: Queueing task ${taskId} for execution`, 'BaseAgent', 'INFO');
        
        // Add task to queue
        return new Promise((resolve, reject) => {
            this.taskQueue.push({
                taskId,
                task,
                controller,
                resolve,
                reject
            });
            
            // Start processing queue if not already processing
            this._processTaskQueue();
        });
    }

    /**
     * Process task queue sequentially
     * @private
     */
    async _processTaskQueue() {
        // If already executing, just return
        if (this.isExecutingTask) {
            log(`BaseAgent: Already executing a task, ${this.taskQueue.length} tasks in queue`, 'BaseAgent', 'DEBUG');
            return;
        }
        
        // If no tasks in queue, return
        if (this.taskQueue.length === 0) {
            return;
        }
        
        this.isExecutingTask = true;
        
        while (this.taskQueue.length > 0) {
            const taskItem = this.taskQueue.shift();
            const { taskId, task, controller, resolve, reject } = taskItem;
            
            log(`BaseAgent: Executing task ${taskId} from queue (${this.taskQueue.length} remaining)`, 'BaseAgent', 'INFO');
            
            try {
                const result = await this._executeTaskInternal(taskId, task, controller);
                resolve(result);
            } catch (error) {
                log(`BaseAgent: Task ${taskId} execution error: ${error.message}`, 'BaseAgent', 'ERROR');
                reject(error);
            }
        }
        
        this.isExecutingTask = false;
        log(`BaseAgent: Task queue empty, ready for new tasks`, 'BaseAgent', 'DEBUG');
    }

    /**
     * Main entry for executing a subtask.
     *
     * Simplified strategy:
     * - Build a single high-quality task prompt (includes state + predecessor results).
     * - Delegate execution to minecraft-ai Agent.handleMessage(), allowing it to run multiple commands.
     * - Use checkTaskCompletion() (LLM) to decide completion and produce feedback.
     *
     * This avoids BaseAgent re-implementing a second ReAct loop, which previously caused
     * action/observation mismatches and "headless chicken" behaviour.
     */
    async _executeTaskInternal(taskId, task, controller) {
        try {
            log(`BaseAgent: Starting task execution: taskId=${taskId}`, 'BaseAgent', 'INFO');
            
            // CRITICAL: Store task description in agent memory for persistent goal tracking
            // This ensures the task description survives across conversation turns
            const taskDescription = task.description || task.name || 'Complete assigned task';
            const memoryBank = this._rememberTask(taskId, taskDescription);

            // Progress: started
            if (this._hasLeader(controller)) {
                await this.sendTaskProgress(taskId, 'Task started', controller);
            }

            // Build prompt once.
            const taskPrompt = this._buildTaskPrompt(task, controller);

            // Allow per-task override, else controller config, else BaseAgent default.
            // IMPORTANT: For simplicity and controllability, clamp subtask execution to ONE handleMessage iteration.
            // Subtasks should be decomposed to be doable with a single command.
            const configuredMaxRaw =
                (typeof task?.maxResponses === 'number' && Number.isFinite(task.maxResponses) && task.maxResponses > 0)
                    ? task.maxResponses
                    : (typeof controller?.config?.baseAgentMaxResponses === 'number' && Number.isFinite(controller.config.baseAgentMaxResponses) && controller.config.baseAgentMaxResponses > 0)
                        ? controller.config.baseAgentMaxResponses
                        : this.subtaskMaxResponses;
            const configuredMax = 1;

            if (configuredMaxRaw !== 1) {
                log(`BaseAgent: Clamping max_responses from ${configuredMaxRaw} to 1 for task ${taskId}`, 'BaseAgent', 'DEBUG');
            }

            // Get leader's name as the message source (simulate leader talking to agent, not system prompt).
            // This makes agent treat it like a user instruction rather than a system self-prompt.
            let leaderSource = 'collaboration_leader'; // Default fallback
            
            // Prefer currentLeaderName from controller (set when task assignment is received)
            if (controller && controller.currentLeaderName) {
                leaderSource = controller.currentLeaderName;
                log(`BaseAgent: Using leader name from controller: ${leaderSource}`, 'BaseAgent', 'DEBUG');
            } 
            // Fallback: if we're the leader executing our own task, use our own name
            else if (controller && controller.electionState === 'leader' && 
                     controller.stateManager && controller.stateManager.agent && controller.stateManager.agent.name) {
                leaderSource = controller.stateManager.agent.name;
                log(`BaseAgent: Leader executing own task, using self name: ${leaderSource}`, 'BaseAgent', 'DEBUG');
            } else {
                log(`BaseAgent: Could not get leader name, using fallback: ${leaderSource}`, 'BaseAgent', 'WARN');
            }

            log(`BaseAgent: Delegating to agent.handleMessage(source='${leaderSource}', max_responses=${configuredMax}) for task ${taskId}`, 'BaseAgent', 'INFO');

            // Let minecraft-ai drive the real execution loop.
            // IMPORTANT: Use leader's name as source, NOT 'system', to avoid self-prompt behavior.
            const usedCommand = await this.agent.handleMessage(leaderSource, taskPrompt, configuredMax);

            await this._waitForExecutionSettled(taskId);

            const executionResult = this._collectExecutionResult();
            if (controller?.stateManager?.recordAction) {
                controller.stateManager.recordAction(
                    this.agentId,
                    executionResult.action,
                    executionResult.observation
                );
            }
            if (this.dataLogger?.isActive) {
                this.dataLogger.logAgentAction({
                    taskId: controller?.currentGlobalTask?.id || task.parentId || taskId,
                    subtaskId: taskId,
                    agentId: this.agentId,
                    action: executionResult.action,
                    observation: executionResult.observation,
                    commandExecuted: executionResult.commandExecuted,
                    trigger: 'task_assignment'
                });
            }

            // Ask LLM to judge completion using environment + recent history.
            const completion = await this.checkTaskCompletion(taskId, task, controller);

            const result = {
                completed: !!completion?.completed,
                initialized: true,
                usedCommand: !!usedCommand,
                steps: null,
                feedback: {
                    result: completion?.feedback?.result || (completion?.completed ? 'Task completed' : 'Task not completed'),
                    keyLocations: completion?.feedback?.keyLocations || [],
                    blocker: completion?.feedback?.blocker || '',
                    suggestedFix: completion?.feedback?.suggestedFix || ''
                },
                actions: [],
                observations: []
            };

            log(`BaseAgent: Task ${taskId} completion=${result.completed}`, 'BaseAgent', 'INFO');
            
            // Clean up task from memory.bank after evaluation (whether completed or failed)
            this._clearRememberedTask(taskId, memoryBank);

            // Report completion/failure to leader (or locally if leader)
            if (controller) {
                log(`[TaskInternal] Task ${taskId} result: completed=${result.completed}, electionState=${controller.electionState}, leaderId=${controller.currentLeaderId}`, 'BaseAgent', 'INFO');

                if (controller.electionState === 'follower' && controller.currentLeaderId !== null && controller.currentLeaderId !== undefined) {
                    if (result.completed) {
                        await this.sendTaskCompletion(taskId, result, controller);
                    } else {
                        await this.notifyTaskFailure(taskId, 'incomplete', result.feedback?.result || 'Task not completed', controller, result.feedback);
                    }
                } else if (controller.electionState === 'leader') {
                    const leaderMessage = {
                        f: this.agentId,
                        data: {
                            taskId: taskId,
                            attemptId: task?.attemptId ?? null,
                            agentId: this.agentId,
                            result: result,
                            status: result.completed ? 'completed' : 'incomplete',
                            message: result.feedback?.result || 'Task not completed',
                            blocker: result.feedback?.blocker || '',
                            suggestedFix: result.feedback?.suggestedFix || '',
                            timestamp: Date.now()
                        }
                    };

                    if (result.completed && controller._handleTaskCompleted) {
                        controller._handleTaskCompleted(leaderMessage);
                    } else if (!result.completed && controller._handleTaskFailed) {
                        controller._handleTaskFailed(leaderMessage);
                    }
                }
            }

            return result;

        } catch (error) {
            log(`BaseAgent: Task execution error: ${error.message}`, 'BaseAgent', 'ERROR');

            if (this._hasLeader(controller)) {
                await this.notifyTaskFailure(taskId, 'error', error.message, controller, {
                    blocker: error.message,
                    suggestedFix: 'Replan the task or assign a different agent'
                });
            }

            return {
                completed: false,
                initialized: false,
                feedback: {
                    result: `Execution error: ${error.message}`,
                    keyLocations: [],
                    blocker: error.message,
                    suggestedFix: 'Replan the task or assign a different agent'
                },
                actions: [],
                observations: []
            };
        }
    }

    /**
     * Check task completion status
     * Migrated from AgentController._checkTaskCompletion
     * @param {string} taskId - Task ID
     * @param {Object} task - Task object
     * @param {Object} controller - AgentController instance
     * @returns {Promise<Object>} - Completion status
     */
    async checkTaskCompletion(taskId, task, controller) {
        try {
            log(`BaseAgent: Checking completion for task ${taskId}: ${task.description}`, 'BaseAgent', 'DEBUG');
            
            // CRITICAL: Get task description from memory.bank for accurate completion check
            const taskDescription = this._getRememberedTaskDescription(
                task.description || task.name || 'Complete the assigned task'
            );
            
            // Get bot's current state
            const botPos = this.bot.entity.position;
            const botPosition = `(${Math.floor(botPos.x)}, ${Math.floor(botPos.y)}, ${Math.floor(botPos.z)})`;
            
            // Get ACTUAL execution history from agent.history
            const fullHistory = this.agent.history ? this.agent.history.getHistory() : [];
            const recentHistory = fullHistory.slice(-20); // Last 20 messages/actions
            
            // Format history for LLM (extract commands and their results)
            const executedActions = [];
            for (let i = 0; i < recentHistory.length; i++) {
                const turn = recentHistory[i];
                // Look for commands and their outputs
                if (turn.role === 'assistant' && turn.content) {
                    const commandMatch = turn.content.match(/!([\w]+)\([^)]*\)/g);
                    if (commandMatch) {
                        executedActions.push({
                            command: commandMatch.join(', '),
                            turn: i
                        });
                    }
                }
                if (turn.role === 'system' && turn.content && turn.content.includes('Action output:')) {
                    const output = turn.content.replace('Code output:', '').replace('Action output:', '').trim();
                    if (executedActions.length > 0) {
                        executedActions[executedActions.length - 1].result = output;
                    }
                }
            }
            
            log(`BaseAgent: Found ${executedActions.length} executed actions in history`, 'BaseAgent', 'DEBUG');
            if (executedActions.length > 0) {
                log(`BaseAgent: Sample action: ${JSON.stringify(executedActions[0])}`, 'BaseAgent', 'DEBUG');
            }

            // Build detailed prompt for LLM (taskDescription already retrieved from memory.bank above)
            const historyText = executedActions.length > 0
                ? executedActions.map((a, i) => `${i + 1}. ${a.command}\n   Result: ${a.result || 'pending'}`).join('\n')
                : 'No commands executed yet';

            const prompt = `You are evaluating whether a Minecraft agent has made meaningful progress on their assigned task.

                **Task Assignment:**
                "${taskDescription}"

                **Agent's Recent Actions (last 20 commands):**
                ${historyText}

                **Current Agent Position:**
                ${botPosition}

                **Evaluation Criteria:**
                Your job is to determine if the agent has ACTUALLY COMPLETED THE CORE TASK, not just prepared or started it.

                Mark as COMPLETED only if:
                - The agent performed the MAIN ACTION required by the task (e.g., if task is "plant seeds", agent must have planted seeds, not just collected them)
                - If task says "collect X items", agent must have collected those specific items
                - If task says "clear/flatten area", agent must have broken/placed blocks in that area
                - If task says "till land", agent must have used a hoe or performed tilling actions
                - Preparation steps alone DO NOT count as completion

                Mark as INCOMPLETE if:
                - The agent only prepared for the task but didn't do the main action
                - The agent executed NO commands at all
                - The agent's commands are completely unrelated to the task

                **Examples:**
                - Task "Build fences" → gathering wood/crafting = INCOMPLETE, actually placing fences = COMPLETED
                - Task "Plant seeds" → collecting seeds = INCOMPLETE, planting seeds in farmland = COMPLETED
                - Task "Clear land" → moving to location = INCOMPLETE, breaking blocks to clear = COMPLETED

                **IMPORTANT:** 
                - Be STRICT: only mark complete if the CORE ACTION was performed, not just preparation
                - Focus on "Did the agent DO the main task?" not just "Did they prepare for it?"
                - Keep feedback VERY BRIEF (max 10 words)

                **Response Format (JSON ONLY):**
                {
                "completed": true/false,
                "feedback": {
                    "result": "Brief 5-10 word summary",
                    "keyLocations": [],
                    "blocker": "short reason if incomplete, else empty string",
                    "suggestedFix": "short recovery idea if incomplete, else empty string"
                }
                }

                CRITICAL: Keep "result" under 50 characters. DO NOT include detailed notes or long explanations.
                Return ONLY the JSON, no other text.`;

            try {
                const response = await this.prompter.chat_model.sendRequest([], prompt);
                log(`BaseAgent: Completion check response: ${response.substring(0, 200)}...`, 'BaseAgent', 'DEBUG');
                
                const jsonMatch = response.match(/\{[\s\S]*\}/);
                if (!jsonMatch) {
                    log(`BaseAgent: No JSON found in completion response, marking incomplete`, 'BaseAgent', 'ERROR');

                    return {
                        completed: false,
                        feedback: {
                            result: `No valid response (${executedActions.length} actions)`,
                            keyLocations: [],
                            blocker: 'Completion judge returned no valid JSON',
                            suggestedFix: 'Retry the task with a more specific plan'
                        }
                    };
                }

                // Sanitize common LLM JSON mistakes: replace tuple-style (x, y, z) with [x, y, z]
                let jsonStr = jsonMatch[0];
                jsonStr = jsonStr.replace(/\((-?\d[\d.,\s-]*)\)/g, '[$1]');
                const result = JSON.parse(jsonStr);
                
                // CRITICAL: Force truncate feedback to prevent message overflow
                if (result.feedback && result.feedback.result && typeof result.feedback.result === 'string') {
                    const maxFeedbackLen = 60; // Max 60 chars for safety
                    if (result.feedback.result.length > maxFeedbackLen) {
                        result.feedback.result = result.feedback.result.substring(0, maxFeedbackLen - 3) + '...';
                        log(`BaseAgent: Truncated long feedback to ${maxFeedbackLen} chars`, 'BaseAgent', 'DEBUG');
                    }
                }
                
                // Remove complex keyLocations if present (keep it simple)
                if (result.feedback && result.feedback.keyLocations) {
                    result.feedback.keyLocations = [];
                }

                if (!result.feedback) {
                    result.feedback = {};
                }
                result.feedback.blocker = typeof result.feedback.blocker === 'string' ? result.feedback.blocker : '';
                result.feedback.suggestedFix = typeof result.feedback.suggestedFix === 'string' ? result.feedback.suggestedFix : '';
                
                log(`BaseAgent: Task ${taskId} completion=${result.completed}, feedback: ${result.feedback?.result}`, 'BaseAgent', 'INFO');
                return result;
                
            } catch (error) {
                log(`BaseAgent: Error parsing completion response: ${error.message}`, 'BaseAgent', 'ERROR');
                
                return {
                    completed: false,
                    feedback: {
                        result: executedActions.length > 0
                            ? `Parse error (${executedActions.length} actions)`
                            : 'Error: ' + error.message.substring(0, 30),
                        keyLocations: [],
                        blocker: error.message,
                        suggestedFix: 'Retry the task with a shorter completion check'
                    }
                };
            }
        } catch (error) {
            log(`BaseAgent: Fatal error checking task completion: ${error.message}`, 'BaseAgent', 'ERROR');
            return {
                completed: false,
                feedback: {
                    result: `Error: ${error.message.substring(0, 30)}`,
                    keyLocations: [],
                    blocker: error.message,
                    suggestedFix: 'Retry the task after refreshing agent state'
                }
            };
        }
    }

    /**
     * Send task progress update to leader
     * Migrated from AgentController._sendTaskProgress
     * Fix: Compress message to avoid Minecraft chat length limit
     * @param {string} taskId - Task ID
     * @param {string} statusMessage - Status message
     * @param {Object} controller - AgentController instance
     */
    async sendTaskProgress(taskId, statusMessage, controller) {
        if (!this._hasLeader(controller)) { return; }

        try {
            const truncatedStatus = this._truncateString(statusMessage || '', BaseAgent.TRUNCATE_PROGRESS_PRIMARY);
            const attemptId = controller?.receivedTasks?.get(taskId)?.attemptId ?? null;
            const progressData = {
                t: 'tp', // task progress
                f: this.agentId,
                to: controller.currentLeaderId,
                d: {
                    taskId: taskId,
                    attemptId,
                    status: truncatedStatus,
                    timestamp: Date.now()
                }
            };

            // Send message through MessageProtocol
            if (controller.messageProtocol) {
                return controller.messageProtocol.sendMessage('tp', 'task', progressData);
            } else {
                // Fallback to old method
                const prefix = '[TaskAssignment]';
                return this._sendTaskMessageFallback(prefix, progressData, controller);
            }
        } catch (error) {
            log(`Error sending task progress: ${error.message}`, 'BaseAgent', 'ERROR');
        }
    }

    /**
     * Send task completion message to leader
     * Migrated from AgentController._sendTaskCompletion
     * 
     * Fix: Compress message to avoid Minecraft chat length limit (256 characters)
     * @param {string} taskId - Task ID
     * @param {Object} result - Execution result
     * @param {Object} controller - AgentController instance
     */
    async sendTaskCompletion(taskId, result, controller) {
        log(`[SendCompletion] Attempting to send completion for task ${taskId}, leader=${controller.currentLeaderId}, myState=${controller.electionState}`, 'BaseAgent', 'DEBUG');
        
        if (!this._hasLeader(controller)) {
            log(`[SendCompletion] Skipping send - no leader or I am leader`, 'BaseAgent', 'DEBUG');
            return;
        }

        try {
            // Compress result, only send key information to avoid message truncation
            const attemptId = controller?.receivedTasks?.get(taskId)?.attemptId ?? null;
            const compactResult = {
                completed: result.completed || false,
                steps: result.steps || 0,
                // Compress feedback, limit length
                feedback: result.feedback ? {
                    result: this._truncateString(result.feedback.result || '', BaseAgent.TRUNCATE_COMPLETION_FEEDBACK),
                    keyLocations: (result.feedback.keyLocations || []).slice(0, 2)
                } : { result: 'No feedback', keyLocations: [] }
            };

            const completionData = {
                t: 'tc', // task completed
                f: this.agentId,
                to: controller.currentLeaderId,
                d: {
                    taskId: taskId,
                    attemptId,
                    agentId: this.agentId,
                    result: compactResult,
                    timestamp: Date.now()
                }
            };

            // Send message through MessageProtocol
            if (controller.messageProtocol) {
                controller.messageProtocol.sendMessage('tc', 'task', completionData);
            } else {
                // Fallback to old method
                const prefix = '[TaskAssignment]';
                this._sendTaskMessageFallback(prefix, completionData, controller);
            }

            log(`BaseAgent: Sent task completion message for task ${taskId} to leader ${controller.currentLeaderId}`, 'BaseAgent', 'INFO');

            // Optional: Store full result in StateManager for later query
            if (controller.stateManager && controller.stateManager.setTaskResult) {
                controller.stateManager.setTaskResult(taskId, result);
                log(`BaseAgent: Stored full task result in StateManager for ${taskId}`, 'BaseAgent', 'DEBUG');
            }

        } catch (error) {
            log(`BaseAgent: Failed to send task completion message: ${error.message}`, 'BaseAgent', 'ERROR');
        }
    }

    /**
     * Truncate string to specified length
     * @private
     */
    _truncateString(str, maxLength) {
        if (!str || typeof str !== 'string') return '';
        if (str.length <= maxLength) return str;
        return str.substring(0, maxLength - 3) + '...';
    }

    /**
     * notify leader task failure
     * @param {string} taskId - task ID
     * @param {string} status - failure status
     * @param {string} message - failure message
     * @param {Object} controller - AgentController instance
     */
    async notifyTaskFailure(taskId, status, message, controller, details = null) {
        if (!this._hasLeader(controller)) { return; }

        try {
            // limit length
            const attemptId = controller?.receivedTasks?.get(taskId)?.attemptId ?? null;
            const truncatedMessage = this._truncateString(message || '', BaseAgent.TRUNCATE_FAILURE_PRIMARY);
            const blocker = this._truncateString(details?.blocker || message || '', BaseAgent.TRUNCATE_FAILURE_SECONDARY);
            const suggestedFix = this._truncateString(details?.suggestedFix || '', BaseAgent.TRUNCATE_FAILURE_SECONDARY);

            const failureData = {
                t: 'tf', // task failed
                f: this.agentId,
                to: controller.currentLeaderId,
                d: {
                    taskId: taskId,
                    attemptId,
                    agentId: this.agentId,
                    status: status,
                    message: truncatedMessage,
                    blocker,
                    suggestedFix,
                    timestamp: Date.now()
                }
            };

            // Send message through MessageProtocol
            if (controller.messageProtocol) {
                controller.messageProtocol.sendMessage('tf', 'task', failureData);
            } else {
                // Fallback to old method
                const prefix = '[TaskAssignment]';
                this._sendTaskMessageFallback(prefix, failureData, controller);
            }

            // Optional: Store full error message in StateManager
            if (controller.stateManager && controller.stateManager.setTaskResult) {
                controller.stateManager.setTaskResult(taskId, {
                    completed: false,
                    status: status,
                    error: message,
                    blocker,
                    suggestedFix,
                    timestamp: Date.now()
                });
                log(`BaseAgent: Stored full failure details in StateManager for ${taskId}`, 'BaseAgent', 'DEBUG');
            }

        } catch (error) {
            log(`BaseAgent: Failed to send task failure notification: ${error.message}`, 'BaseAgent', 'ERROR');
        }
    }


    /**
     * Collect execution result (action and observation from agent history)
     * Improved to properly capture actual commands and results
     * @private
     */
    _collectExecutionResult() {
        try {
            // Get recent messages from agent history
            const history = this.agent.history.getHistory();
            
            const recentMessages = history.slice(-30);

            let action = null;
            let observation = null;
            let commandExecuted = null;

            log(`BaseAgent: Searching ${recentMessages.length} recent messages for execution result`, 'BaseAgent', 'DEBUG');

            // Search for the most recent command and its result
            for (let i = recentMessages.length - 1; i >= 0; i--) {
                const msg = recentMessages[i];

                // Look for agent's command response (contains ! commands or chat messages)
                // NOTE: In minecraft-ai history system, agent's own messages have role='assistant'
                if (!action && msg.role === 'assistant' && msg.content) {
                    // Extract command from agent response
                    const commandMatch = msg.content.match(/!(\w+)(\([^)]*\))?/);
                    if (commandMatch) {
                        action = commandMatch[0]; // Full command like "!digDown(1)"
                        commandExecuted = commandMatch[1]; // Command name like "digDown"
                        log(`BaseAgent: Found command in history: ${action} (index ${i})`, 'BaseAgent', 'DEBUG');
                    } else {
                        // Check if this is a chat message (agent talking to other agents/players)
                        const chatPattern = /(?:tell|say|chat|speak|message|inform|notify)/i;
                        if (chatPattern.test(msg.content) || msg.content.length < 200) {
                            // Likely a chat/communication action
                            action = msg.content.substring(0, 100); // Limit length
                            commandExecuted = 'chat';
                            log(`BaseAgent: Found chat action in history: ${action.substring(0, 50)}... (index ${i})`, 'BaseAgent', 'DEBUG');
                        } else {
                            action = msg.content; // Fallback to full content
                            log(`BaseAgent: Using agent response as action: ${action.substring(0, 50)}... (index ${i})`, 'BaseAgent', 'DEBUG');
                        }
                    }
                }

                // Look for system feedback about action execution
                if (!observation && msg.role === 'system' && msg.content) {
                    // Prioritize "Agent executed" messages which contain actual results
                    if (msg.content.includes('Agent executed:') ||
                        msg.content.includes('Action output:') ||
                        msg.content.includes('Code execution') ||
                        msg.content.includes('Error:')) {
                        observation = msg.content;
                        log(`BaseAgent: Found observation in history (index ${i})`, 'BaseAgent', 'DEBUG');
                    }
                }

                if (action && observation) break;
            }

            // If we found a command but no specific observation, look for any recent system message
            if (action && !observation) {
                log(`BaseAgent: Command found but no observation, searching for any system message`, 'BaseAgent', 'DEBUG');
                for (let i = recentMessages.length - 1; i >= 0; i--) {
                    const msg = recentMessages[i];
                    if (msg.role === 'system' && msg.content && msg.content.trim().length > 0) {
                        observation = msg.content;
                        log(`BaseAgent: Using system message as observation (index ${i})`, 'BaseAgent', 'DEBUG');
                        break;
                    }
                }
            }

            // Provide more descriptive defaults
            // Prioritize commandExecuted for cleaner action display
            let finalAction;
            if (commandExecuted) {
                finalAction = `!${commandExecuted}`;
            } else if (action) {
                finalAction = action.substring(0, 100); // Limit length
            } else {
                finalAction = 'No command executed';
                log(`BaseAgent: WARNING - No command found in recent history!`, 'BaseAgent', 'WARN');
                // Log recent message roles to help debug
                log(`BaseAgent: Recent message roles: ${recentMessages.map(m => m.role).join(', ')}`, 'BaseAgent', 'DEBUG');
            }
            
            const finalObservation = observation || 'No execution result recorded';

            log(`BaseAgent: Collected execution result - Command: "${commandExecuted || 'none'}", Action: "${finalAction.substring(0, 50)}...", Observation: "${finalObservation.substring(0, 50)}..."`, 'BaseAgent', 'INFO');

            return {
                action: finalAction,
                observation: finalObservation,
                commandExecuted: commandExecuted
            };
        } catch (error) {
            log(`BaseAgent: Error collecting execution result: ${error.message}`, 'BaseAgent', 'ERROR');
            return {
                action: 'Error collecting action',
                observation: error.message,
                commandExecuted: null
            };
        }
    }

    /**
     * Get predecessor task results (Sselected in VillagerAgent paper)
     * VillagerAgent Section 3.5: Sselected represents states of agents related to predecessor nodes
     * Formula: (Hi,Fj) = Exec(Nj,Hi,Sselected,E)
     * @private
     * @param {Object} task - Task object with dependencies
     * @param {Object} controller - AgentController instance
     * @returns {string} - Formatted predecessor information
     */
    _getPredecessorInfo(task, controller) {
        try {
            // If task has no dependencies, return empty string
            if (!task.dependencies || task.dependencies.length === 0) {
                return '';
            }

            const predecessorInfo = [];

            // Get predecessor task results from StateManager
            for (const depTaskId of task.dependencies) {
                if (controller && controller.stateManager && controller.stateManager.getTaskResult) {
                    const result = controller.stateManager.getTaskResult(depTaskId);
                    if (result && result.feedback) {
                        predecessorInfo.push(`Prerequisite Task ${depTaskId}: ${result.feedback.result}`);
                        if (result.feedback.keyLocations && result.feedback.keyLocations.length > 0) {
                            predecessorInfo.push(`  Key locations: ${result.feedback.keyLocations.join(', ')}`);
                        }
                    }
                }
            }

            return predecessorInfo.length > 0 ? predecessorInfo.join('\n') : '';

        } catch (error) {
            log(`BaseAgent: Error getting predecessor info: ${error.message}`, 'BaseAgent', 'ERROR');
            return '';
        }
    }

    /**
     * Build task prompt
     * @private
     */
    _buildTaskPrompt(task, controller) {
        try {
            // Get task description (should already be in memory.bank)
            const taskText = this._getRememberedTaskDescription(
                task.description || task.name || 'Unknown task'
            );
            
            // Get environment state
            const envState = this._getEnvironmentState();

            // Get agent state
            const agentState = this._getAgentState();

            // Get predecessor task info (Sselected)
            const predecessorInfo = this._getPredecessorInfo(task, controller);

            // Get historical actions (if StateManager has records)
            let history = '';
            if (controller && controller.stateManager && controller.stateManager.getFormattedHistory) {
                history = controller.stateManager.getFormattedHistory(this.agentId, 5);
            }

            // Natural-language, leader-style instruction.
            // Important: avoid "system report" style; keep it direct and actionable.
            // Also avoid "ONE command" restriction; minecraft-ai Agent.handleMessage already supports multi-command loops.
            let prompt = `Hey ${this.agent?.name || 'teammate'}, I need you to handle a subtask for our team.\n\n`;

            prompt += `Your subtask: ${taskText}\n`;
            if (task.assignmentHint) {
                prompt += `Why you were chosen: ${task.assignmentHint}\n`;
            }

            if (task.milestones && task.milestones.length > 0) {
                prompt += `\nWhat "done" means (milestones):\n`;
                prompt += task.milestones.map((m, i) => `- ${m}`).join('\n') + '\n';
            }

            if (predecessorInfo) {
                prompt += `\nContext (what teammates already finished):\n${predecessorInfo}\n`;
            }

            // Put state as helpful context, but keep it compact.
            prompt += `\nQuick status:\n`;
            prompt += `- Position: ${envState.position}\n`;
            prompt += `- Health/Food: ${agentState.health}/20, ${agentState.food}/20\n`;
            prompt += `- Holding: ${agentState.heldItem}\n`;
            prompt += `- Inventory: ${envState.inventory}\n`;
            if (envState.nearby && envState.nearby !== 'nothing') {
                prompt += `- Nearby: ${envState.nearby}\n`;
            }

            if (history) {
                prompt += `\nYour recent actions (for reference):\n${history}\n`;
            }

            prompt += `\nGo ahead.\n`;

            return prompt;
        } catch (error) {
            log(`BaseAgent: Error building task prompt: ${error.message}`, 'BaseAgent', 'ERROR');
            const taskText = task?.description || task?.name || 'Unknown task';
            return `Hey teammate, please do this now: ${taskText}. Use !commands and do whatever prerequisites are needed.`;
        }
    }

    async _waitForExecutionSettled(taskId) {
        const idleTimeout = BaseAgent.EXECUTION_SETTLE_TIMEOUT_MS;
        const pollMs = BaseAgent.EXECUTION_SETTLE_IDLE_POLL_MS;
        const stableWindowMs = BaseAgent.EXECUTION_SETTLE_STABLE_WINDOW_MS;
        const stablePollsTarget = BaseAgent.EXECUTION_SETTLE_STABLE_POLLS;

        const startTime = Date.now();
        let idleSeen = false;

        log(`BaseAgent: Waiting for execution to settle for task ${taskId}`, 'BaseAgent', 'DEBUG');

        while (Date.now() - startTime < idleTimeout) {
            if (this.agent.isIdle()) {
                idleSeen = true;
                break;
            }
            await this._sleep(pollMs);
        }

        if (!idleSeen) {
            log(`BaseAgent: Timed out waiting for agent idle on task ${taskId}; continuing with best-effort completion check`, 'BaseAgent', 'WARN');
            return;
        }

        const stablePollInterval = Math.max(250, Math.floor(stableWindowMs / stablePollsTarget));
        let stablePolls = 0;
        let previousSignature = this._getExecutionStabilitySignature();

        while (Date.now() - startTime < idleTimeout) {
            await this._sleep(stablePollInterval);

            if (!this.agent.isIdle()) {
                stablePolls = 0;
                previousSignature = this._getExecutionStabilitySignature();
                continue;
            }

            const currentSignature = this._getExecutionStabilitySignature();
            if (currentSignature === previousSignature) {
                stablePolls += 1;
                if (stablePolls >= stablePollsTarget) {
                    log(`BaseAgent: Execution settled for task ${taskId}`, 'BaseAgent', 'DEBUG');
                    return;
                }
            } else {
                stablePolls = 0;
                previousSignature = currentSignature;
            }
        }

        log(`BaseAgent: Timed out waiting for stable history/output on task ${taskId}; continuing with best-effort completion check`, 'BaseAgent', 'WARN');
    }

    _getExecutionStabilitySignature() {
        try {
            const history = this.agent?.history?.getHistory?.() || [];
            const recentHistory = history
                .slice(-6)
                .map(turn => `${turn.role}:${turn.content}`)
                .join('|');
            const botOutput = typeof this.bot?.output === 'string' ? this.bot.output : '';
            const actionLabel = this.agent?.actions?.currentActionLabel || '';
            const executing = this.agent?.actions?.executing ? '1' : '0';

            return [
                history.length,
                recentHistory,
                botOutput,
                actionLabel,
                executing
            ].join('::');
        } catch (error) {
            log(`BaseAgent: Error building execution stability signature: ${error.message}`, 'BaseAgent', 'WARN');
            return `error::${Date.now()}`;
        }
    }

    _sleep(ms) {
        return new Promise(resolve => setTimeout(resolve, ms));
    }

    /**
     * Get environment state
     * @private
     */
    _getEnvironmentState() {
        try {
            if (!this.bot || !this.bot.entity) {
                return {
                    position: 'unknown',
                    inventory: 'unknown',
                    nearby: 'unknown'
                };
            }

            const pos = this.bot.entity.position;
            const position = `(${Math.floor(pos.x)}, ${Math.floor(pos.y)}, ${Math.floor(pos.z)})`;

            // Get inventory items
            const items = this.bot.inventory.items();
            const inventory = items.length > 0
                ? items.map(item => `${item.name} x${item.count}`).join(', ')
                : 'empty';

            // Get nearby entities within 16 blocks
            const nearbyEntities = Object.values(this.bot.entities)
                .filter(e => e.position && e.position.distanceTo(this.bot.entity.position) < 16)
                .map(e => e.name || e.displayName)
                .filter(name => name && name !== this.agent.name)
                .slice(0, 10);

            const nearby = nearbyEntities.length > 0 ? nearbyEntities.join(', ') : 'nothing';

            return { position, inventory, nearby };
        } catch (error) {
            log(`BaseAgent: Error getting environment state: ${error.message}`, 'BaseAgent', 'ERROR');
            return {
                position: 'error',
                inventory: 'error',
                nearby: 'error'
            };
        }
    }

    /**
     * Get agent state
     * @private
     */
    _getAgentState() {
        try {
            if (!this.bot) {
                return {
                    health: 0,
                    food: 0,
                    heldItem: 'unknown',
                    isIdle: false
                };
            }

            return {
                health: this.bot.health || 0,
                food: this.bot.food || 0,
                heldItem: this.bot.heldItem?.name || 'nothing',
                isIdle: this.agent.isIdle()
            };
        } catch (error) {
            log(`BaseAgent: Error getting agent state: ${error.message}`, 'BaseAgent', 'ERROR');
            return {
                health: 0,
                food: 0,
                heldItem: 'error',
                isIdle: false
            };
        }
    }

}

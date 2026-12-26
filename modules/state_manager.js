/**
 * State Manager for Colaboration Plugin
 * 
 * Responsible for managing and maintaining agent states and environment states, providing interfaces for state queries and updates
 */


import { log, deepClone } from './utils.js';

export class StateManager {
    constructor(agent) {
        this.agentStates = new Map();
        this.agent = agent;
        this.bot = agent.bot;
        this.localAgentId = String(agent?.count_id ?? agent?.id ?? agent?.name ?? 'local');
        this.memory = agent.history.memory; 
        
        // Environment state cache
        this.environmentState = {
            time: 0,
            weather: 'clear',
            entities: [],
            blocks: {},
            lastUpdated: 0
        };
        
        // Task progress tracking
        this.taskProgress = new Map(); // Map of agentId -> { taskId: progressInfo }
        
        // Task result storage (for complete results that exceed chat message limits)
        this.taskResults = new Map(); // Map of taskId -> complete result object
        this.taskResultExpiry = StateManager.TASK_RESULT_EXPIRY_MS; // Results expire after 5 minutes
        

        // Stores action history per agent: Map of agentId -> Array of { action, observation, timestamp }
        this.actionHistory = new Map();
        this.maxActionHistorySize = 20; // Keep last 20 actions per agent
        
        // Cache validity period (milliseconds)
        this.cacheValidity = 10000;
        
        log('State Manager initialized with action history tracking', 'StateManager', 'INFO');
    }

    static PERIODIC_UPDATE_DEFAULT_MS = 10000;
    static TASK_RESULT_EXPIRY_MS = 300000;

    _getProfileSnapshot() {
        const profile = this.agent?.prompter?.profile;
        if (!profile || typeof profile !== 'object') {
            return null;
        }

        return deepClone({
            name: profile.name || this.agent?.name || null,
            identity: profile.identity || profile.personality || profile.description || '',
            goals: profile.goals || profile.goal || null,
            specialties: profile.specialties || profile.skills || profile.capabilities || null,
            background: profile.background || null
        });
    }

    _getPrivateMemorySnapshot(maxEntries = 8) {
        const memory = this.memory;
        const bank = memory?.bank && typeof memory.bank === 'object' ? memory.bank : {};
        const entries = Object.entries(bank)
            .slice(-Math.max(0, maxEntries))
            .map(([key, value]) => ({
                key,
                value: typeof value?.value === 'string' ? value.value : value?.value ?? value ?? '',
                timestamp: value?.timestamp || null
            }));

        return {
            summary: typeof memory?.summary === 'string' ? memory.summary : '',
            facts: entries
        };
    }

    invalidateAgentState(agentId) {
        if (this.agentStates.has(agentId)) {
            const agentState = this.agentStates.get(agentId);
            agentState.lastUpdated = 0;
            this.agentStates.set(agentId, agentState);
        }
    }

    mergeAgentState(agentId, partialState = {}) {
        try {
            const normalizedAgentId = String(agentId);
            const existingState = this.agentStates.get(normalizedAgentId) || {
                id: normalizedAgentId,
                inventory: [],
                equipment: {},
                taskProgress: {},
                capabilities: [],
                currentGoal: '',
                stateDescription: '',
                actionHistorySize: 0,
                profileSnapshot: null,
                privateMemory: null,
                isRemoteState: normalizedAgentId !== this.localAgentId,
                remoteStateStatus: normalizedAgentId !== this.localAgentId ? 'partial' : undefined,
                lastUpdated: 0
            };

            const mergedState = {
                ...existingState,
                ...deepClone(partialState),
                id: normalizedAgentId,
                taskProgress: partialState.taskProgress || existingState.taskProgress || {},
                inventory: Array.isArray(partialState.inventory) ? partialState.inventory : (existingState.inventory || []),
                equipment: partialState.equipment && typeof partialState.equipment === 'object'
                    ? partialState.equipment
                    : (existingState.equipment || {}),
                capabilities: Array.isArray(partialState.capabilities)
                    ? partialState.capabilities
                    : (existingState.capabilities || []),
                lastUpdated: Date.now()
            };

            this.agentStates.set(normalizedAgentId, mergedState);
            return deepClone(mergedState);
        } catch (error) {
            log(`Error merging agent state: ${error.message}`, 'StateManager', 'ERROR');
            return null;
        }
    }



    /**
     * Initialize state manager
     */
    async init() {
        try {
            log('Initializing State Manager', 'StateManager', 'INFO');
            
            // Initialize environment state
            await this.updateEnvironmentState();
            
            // Initialize agent state
            await this.updateAgentState(this.agent.count_id);
            
            log('State Manager initialization completed', 'StateManager', 'INFO');
        } catch (error) {
            log(`Error initializing State Manager: ${error.message}`, 'StateManager', 'ERROR');
            throw error;
        }
    }

    /**
     * Get environment state
     * @returns {Object} Environment state object
     */
    async getEnvironmentState() {
        // Check if cache has expired
        const now = Date.now();
        if (now - this.environmentState.lastUpdated > this.cacheValidity) {
            await this.updateEnvironmentState();
        }
        
        return deepClone(this.environmentState);
    }

    /**
     * Update environment state
     */
    async updateEnvironmentState() {
        try {
            if (!this.bot) {
                throw new Error('Bot not initialized');
            }
            
            log('Updating environment state', 'StateManager', 'DEBUG');
            
            // Get game time
            const time = this.bot.time.timeOfDay;
            
            // Get weather state
            const weather = this.bot.isRaining ? 'rain' : 'clear';
            
            // Get nearby entities
            const entities = Object.values(this.bot.entities).map(entity => ({
                id: entity.id,
                name: entity.name,
                type: entity.type,
                position: entity.position ? {
                    x: Math.floor(entity.position.x),
                    y: Math.floor(entity.position.y),
                    z: Math.floor(entity.position.z)
                } : null,
                health: entity.health,
                metadata: entity.metadata
            }));
            
            // Get nearby blocks (within view range)
            const blocks = {};
            const viewDistance = 32;
            const botPos = this.bot.entity.position;
            
            // Only get important blocks to avoid performance issues
            const importantBlocks = ['crafting_table', 'furnace', 'chest', 'bed'];
            for (const blockType of importantBlocks) {
                const foundBlocks = this.bot.findBlocks({
                    matching: block => block.name === blockType,
                    maxDistance: viewDistance,
                    count: 10
                });
                
                if (foundBlocks.length > 0) {
                    blocks[blockType] = foundBlocks.map(pos => ({
                        x: pos.x,
                        y: pos.y,
                        z: pos.z,
                        distance: Math.sqrt(
                            Math.pow(pos.x - botPos.x, 2) +
                            Math.pow(pos.y - botPos.y, 2) +
                            Math.pow(pos.z - botPos.z, 2)
                        )
                    }));
                }
            }
            
            // Update environment state
            this.environmentState = {
                time,
                weather,
                entities,
                blocks,
                lastUpdated: Date.now()
            };
            
            log('Environment state updated successfully', 'StateManager', 'DEBUG');
            
        } catch (error) {
            log(`Error updating environment state: ${error.message}`, 'StateManager', 'ERROR');
            // Update timestamp to avoid frequent retries
            this.environmentState.lastUpdated = Date.now();
        }
    }

    /**
     * Get agent state
     * @param {string} agentId - agent ID
     * @returns {Object} Agent state object
     */
    async getAgentState(agentId) {
        const normalizedAgentId = String(agentId);

        if (normalizedAgentId !== this.localAgentId) {
            const cachedRemoteState = this.agentStates.get(normalizedAgentId);
            if (cachedRemoteState) {
                return deepClone(cachedRemoteState);
            }

            return {
                id: normalizedAgentId,
                position: null,
                health: null,
                food: null,
                inventory: [],
                equipment: {},
                experience: null,
                taskProgress: this.getAgentTaskProgress(normalizedAgentId),
                stateDescription: 'Remote agent state unavailable on this local StateManager instance',
                capabilities: [],
                currentGoal: '',
                actionHistorySize: this.getActionHistory(normalizedAgentId).length,
                profileSnapshot: null,
                privateMemory: null,
                lastUpdated: 0,
                isRemoteState: true,
                remoteStateStatus: 'unavailable'
            };
        }

        // Check cache
        const cachedState = this.agentStates.get(normalizedAgentId);
        const now = Date.now();
        
        if (!cachedState || now - cachedState.lastUpdated > this.cacheValidity) {
            await this.updateAgentState(normalizedAgentId);
        }
        
        return deepClone(this.agentStates.get(normalizedAgentId));
    }

    /**
     * Update agent state using LLM-based analysis
     * Implements: Si = LLM(prompta, Si, Hi)
     * @param {string} agentId
     */
    async updateAgentState(agentId) {
        try {
            if (!this.bot) {
                throw new Error('Bot not initialized');
            }

            const normalizedAgentId = String(agentId);
            if (normalizedAgentId !== this.localAgentId) {
                const existingState = this.agentStates.get(normalizedAgentId);
                if (existingState) {
                    this.agentStates.set(normalizedAgentId, {
                        ...existingState,
                        taskProgress: this.getAgentTaskProgress(normalizedAgentId),
                        actionHistorySize: this.getActionHistory(normalizedAgentId).length,
                        lastUpdated: Date.now()
                    });
                }
                return;
            }
            
            log(`Updating agent state for: ${normalizedAgentId}`, 'StateManager', 'DEBUG');
            
            // Get agent position
            const position = this.bot.entity.position ? {
                x: Math.floor(this.bot.entity.position.x),
                y: Math.floor(this.bot.entity.position.y),
                z: Math.floor(this.bot.entity.position.z)
            } : { x: 0, y: 0, z: 0 };
            
            // Get agent health status
            const health = this.bot.health;
            const food = this.bot.food;
            
            // Get agent inventory
            const inventory = this.bot.inventory.items().map(item => ({
                name: item.name,
                count: item.count,
                slot: item.slot
            }));
            
            // Get agent equipment
            const equipment = {};
            const equipmentSlots = ['head', 'torso', 'legs', 'feet', 'hand'];
            for (const slot of equipmentSlots) {
                const item = this.bot.inventory.slots[this.bot.getEquipmentDestSlot(slot)];
                if (item) {
                    equipment[slot] = {
                        name: item.name,
                        count: item.count,
                        durability: item.durabilityUsed
                    };
                }
            }
            
            // Get agent experience
            const experience = {
                level: this.bot.experience.level,
                points: this.bot.experience.points,
                progress: this.bot.experience.progress
            };
            
            // Get agent task progress information
            const agentTaskProgress = this.getAgentTaskProgress(normalizedAgentId);
            const profileSnapshot = this._getProfileSnapshot();
            const privateMemory = this._getPrivateMemorySnapshot();

            // LLM-based State Update - Si = LLM(prompta, Si, Hi)
            // Get action history (Hi)
            const actionHistory = this.getActionHistory(normalizedAgentId, 10); // Last 10 actions
            
            // Get previous state (Si)
            const previousState = this.agentStates.get(normalizedAgentId);
            
            // Use LLM to generate enriched state description
            let stateDescription = '';
            let capabilities = [];
            let currentGoal = '';
            
            if (actionHistory.length > 0 && this.agent.prompter && this.agent.prompter.chat_model) {
                try {
                    const stateUpdatePrompt = this._buildStateUpdatePrompt(
                        normalizedAgentId,
                        { position, health, food, inventory, equipment, experience },
                        actionHistory,
                        previousState
                    );
                    
                    const response = await this.agent.prompter.chat_model.sendRequest([], stateUpdatePrompt);
                    const parsed = this._parseStateUpdateResponse(response);
                    
                    stateDescription = parsed.description || '';
                    capabilities = parsed.capabilities || [];
                    currentGoal = parsed.currentGoal || '';
                    
                    log(`StateManager: LLM-based state update completed for ${normalizedAgentId}`, 'StateManager', 'DEBUG');
                } catch (error) {
                    log(`StateManager: LLM state update failed, using basic state: ${error.message}`, 'StateManager', 'WARN');
                }
            }

            // Update agent state
            this.agentStates.set(normalizedAgentId, {
                id: normalizedAgentId,
                position,
                health,
                food,
                inventory,
                equipment,
                experience,
                taskProgress: agentTaskProgress,
                // **LLM-enhanced fields**
                stateDescription,
                capabilities,
                currentGoal,
                actionHistorySize: actionHistory.length,
                profileSnapshot,
                privateMemory,
                sharedInfo: previousState?.sharedInfo || '',
                leadershipAdvantage: previousState?.leadershipAdvantage || '',
                advantageStatement: previousState?.advantageStatement || '',
                lastElectionSharedInfo: previousState?.lastElectionSharedInfo || '',
                lastElectionLeadershipAdvantage: previousState?.lastElectionLeadershipAdvantage || '',
                lastElectionAdvantageStatement: previousState?.lastElectionAdvantageStatement || '',
                electionCapabilityScore: previousState?.electionCapabilityScore ?? null,
                electionTaskId: previousState?.electionTaskId || null,
                lastElectionTimestamp: previousState?.lastElectionTimestamp || null,
                lastUpdated: Date.now()
            });
            
            log(`Agent state updated successfully for: ${normalizedAgentId}`, 'StateManager', 'DEBUG');
            
        } catch (error) {
            log(`Error updating agent state: ${error.message}`, 'StateManager', 'ERROR');

            // If no existing state, create a basic state
            if (!this.agentStates.has(agentId)) {
                this.agentStates.set(agentId, {
                    id: agentId,
                    position: { x: 0, y: 0, z: 0 },
                    health: 20,
                    food: 20,
                    inventory: [],
                    equipment: {},
                    experience: { level: 0, points: 0, progress: 0 },
                    taskProgress: {},
                    stateDescription: '',
                    capabilities: [],
                    currentGoal: '',
                    actionHistorySize: 0,
                    profileSnapshot: this._getProfileSnapshot(),
                    privateMemory: this._getPrivateMemorySnapshot(),
                    sharedInfo: '',
                    leadershipAdvantage: '',
                    advantageStatement: '',
                    lastElectionSharedInfo: '',
                    lastElectionLeadershipAdvantage: '',
                    lastElectionAdvantageStatement: '',
                    electionCapabilityScore: null,
                    electionTaskId: null,
                    lastElectionTimestamp: null,
                    lastUpdated: Date.now()
                });
            } else {
                // Update timestamp to avoid frequent retries
                const state = this.agentStates.get(agentId);
                state.lastUpdated = Date.now();
                this.agentStates.set(agentId, state);
            }
        }
    }

    /**
     * Build LLM prompt for agent state update
     * Implements prompta for: Si = LLM(prompta, Si, Hi)
     * @private
     */
    _buildStateUpdatePrompt(agentId, currentMetrics, actionHistory, previousState) {
        const historyText = actionHistory.map((entry, idx) => 
            `${idx + 1}. Action: ${entry.action}\n   Observation: ${entry.observation}`
        ).join('\n');
        
        const inventoryText = currentMetrics.inventory.length > 0 
            ? currentMetrics.inventory.map(item => `${item.name} x${item.count}`).join(', ')
            : 'Empty';
        
        const previousGoal = previousState?.currentGoal || 'None';
        
        const prompt = `You are analyzing the state of agent "${agentId}" in Minecraft to provide a comprehensive status summary.

**Current Metrics:**
- Position: (${currentMetrics.position.x}, ${currentMetrics.position.y}, ${currentMetrics.position.z})
- Health: ${currentMetrics.health}/20
- Food: ${currentMetrics.food}/20
- Inventory: ${inventoryText}
- Experience Level: ${currentMetrics.experience.level}

**Recent Action History (Last ${actionHistory.length} actions):**
${historyText || 'No actions recorded yet'}

**Previous Goal:** ${previousGoal}

Based on this information, provide:
1. A concise description of the agent's current state (2-3 sentences)
2. A list of the agent's current capabilities (what the agent can do based on inventory and resources)
3. The agent's apparent current goal or focus (based on recent actions)

Respond ONLY with valid JSON in this exact format:
{
  "description": "Agent status description",
  "capabilities": ["capability1", "capability2", "capability3"],
  "currentGoal": "inferred goal or 'None'"
}`;

        return prompt;
    }
    
    /**
     * Parse LLM response for state update
     * @private
     */
    _parseStateUpdateResponse(response) {
        try {
            const jsonMatch = response.match(/\{[\s\S]*\}/);
            if (!jsonMatch) {
                log('StateManager: No JSON found in state update response', 'StateManager', 'WARN');
                return {
                    description: '',
                    capabilities: [],
                    currentGoal: ''
                };
            }
            
            const parsed = JSON.parse(jsonMatch[0]);
            return {
                description: parsed.description || '',
                capabilities: Array.isArray(parsed.capabilities) ? parsed.capabilities : [],
                currentGoal: parsed.currentGoal || ''
            };
        } catch (error) {
            log(`StateManager: Error parsing state update response: ${error.message}`, 'StateManager', 'ERROR');
            return {
                description: '',
                capabilities: [],
                currentGoal: ''
            };
        }
    }

    /**
     * Get count of specific item in inventory
     * @param {string} itemName - Item name
     * @returns {number} Item count
     */
    getItemCount(itemName) {
        try {
            if (!this.bot || !this.bot.inventory) {
                return 0;
            }
            
            const items = this.bot.inventory.items();
            let count = 0;
            
            for (const item of items) {
                if (item.name === itemName) {
                    count += item.count;
                }
            }
            
            return count;
        } catch (error) {
            log(`Error getting item count: ${error.message}`, 'StateManager', 'ERROR');
            return 0;
        }
    }

    /**
     * Get nearby entities
     * @param {string} entityType - Entity type
     * @param {number} maxDistance - Maximum distance
     * @returns {Array} Entity list
     */
    getNearbyEntities(entityType, maxDistance = 32) {
        try {
            if (!this.bot) {
                return [];
            }
            
            const botPos = this.bot.entity.position;
            const entities = Object.values(this.bot.entities).filter(entity => {
                if (!entity.position || !entity.type) {
                    return false;
                }
                
                if (entityType && entity.type !== entityType) {
                    return false;
                }
                
                const distance = Math.sqrt(
                    Math.pow(entity.position.x - botPos.x, 2) +
                    Math.pow(entity.position.y - botPos.y, 2) +
                    Math.pow(entity.position.z - botPos.z, 2)
                );
                
                return distance <= maxDistance;
            });
            
            return entities.map(entity => ({
                id: entity.id,
                name: entity.name,
                type: entity.type,
                position: {
                    x: Math.floor(entity.position.x),
                    y: Math.floor(entity.position.y),
                    z: Math.floor(entity.position.z)
                },
                distance: Math.sqrt(
                    Math.pow(entity.position.x - botPos.x, 2) +
                    Math.pow(entity.position.y - botPos.y, 2) +
                    Math.pow(entity.position.z - botPos.z, 2)
                )
            }));
        } catch (error) {
            log(`Error getting nearby entities: ${error.message}`, 'StateManager', 'ERROR');
            return [];
        }
    }

    /**
     * Update task progress for a specific agent and task
     * @param {string} agentId - Agent ID
     * @param {string} taskId - Task ID
     * @param {number} progress - Progress percentage (0-100)
     * @param {string} status - Status message
     * @param {number} currentSubtaskIndex - Current subtask index
     * @param {string} currentSubtaskDescription - Current subtask description
     */
    updateTaskProgress(agentId, taskId, progress, status = 'In progress', currentSubtaskIndex = 0, currentSubtaskDescription = '') {
        try {
            if (!this.taskProgress.has(agentId)) {
                this.taskProgress.set(agentId, new Map());
            }
            
            const agentTasks = this.taskProgress.get(agentId);
            agentTasks.set(taskId, {
                progress: Math.max(0, Math.min(100, progress)), // Ensure progress is between 0-100
                status,
                currentSubtaskIndex,
                currentSubtaskDescription,
                lastUpdated: Date.now()
            });
            
            log(`Updated task progress for agent ${agentId}, task ${taskId}: ${progress}% - ${status}`, 'StateManager', 'INFO');
            
            this.invalidateAgentState(agentId);
        } catch (error) {
            log(`Error updating task progress: ${error.message}`, 'StateManager', 'ERROR');
        }
    }
    
    /**
     * Get task progress for a specific agent
     * @param {string} agentId - Agent ID
     * @returns {Object} Task progress map (taskId -> progressInfo)
     */
    getAgentTaskProgress(agentId) {
        try {
            const agentTasks = this.taskProgress.get(agentId);
            if (!agentTasks) {
                return {};
            }
            
            const progressMap = {};
            for (const [taskId, progressInfo] of agentTasks.entries()) {
                progressMap[taskId] = { ...progressInfo };
            }
            
            return progressMap;
        } catch (error) {
            log(`Error getting agent task progress: ${error.message}`, 'StateManager', 'ERROR');
            return {};
        }
    }
    
    /**
     * Store complete task result (for results too large for chat messages)
     * @param {string} taskId - Task ID
     * @param {Object} result - Complete task result object
     */
    setTaskResult(taskId, result) {
        try {
            this.taskResults.set(taskId, {
                result: result,
                timestamp: Date.now(),
                agentId: result.agentId || this.agent.count_id
            });
            log(`StateManager: Stored complete result for task ${taskId}`, 'StateManager', 'DEBUG');
            
            // Clean up expired results
            this._cleanupExpiredResults();
        } catch (error) {
            log(`Error storing task result: ${error.message}`, 'StateManager', 'ERROR');
        }
    }
    
    /**
     * Retrieve complete task result
     * @param {string} taskId - Task ID
     * @returns {Object|null} Complete task result or null if not found/expired
     */
    getTaskResult(taskId) {
        try {
            const stored = this.taskResults.get(taskId);
            if (!stored) {
                return null;
            }
            
            // Check if expired
            if (Date.now() - stored.timestamp > this.taskResultExpiry) {
                this.taskResults.delete(taskId);
                log(`StateManager: Task result for ${taskId} expired and removed`, 'StateManager', 'DEBUG');
                return null;
            }
            
            return stored.result;
        } catch (error) {
            log(`Error retrieving task result: ${error.message}`, 'StateManager', 'ERROR');
            return null;
        }
    }
    
    /**
     * Clean up expired task results
     * @private
     */
    _cleanupExpiredResults() {
        try {
            const now = Date.now();
            const expiredTasks = [];
            
            for (const [taskId, stored] of this.taskResults.entries()) {
                if (now - stored.timestamp > this.taskResultExpiry) {
                    expiredTasks.push(taskId);
                }
            }
            
            expiredTasks.forEach(taskId => {
                this.taskResults.delete(taskId);
                log(`StateManager: Removed expired result for task ${taskId}`, 'StateManager', 'DEBUG');
            });
            
            if (expiredTasks.length > 0) {
                log(`StateManager: Cleaned up ${expiredTasks.length} expired task results`, 'StateManager', 'INFO');
            }
        } catch (error) {
            log(`Error cleaning up expired results: ${error.message}`, 'StateManager', 'ERROR');
        }
    }
    
    /**
     * Clean up State Manager resources
     */
    async cleanup() {
        log('Cleaning up State Manager resources', 'StateManager', 'INFO');

        // Clear agent states
        this.environmentState = {
            time: 0,
            weather: 'clear',
            entities: [],
            blocks: {},
            lastUpdated: 0
        };

        // Clear task progress
        this.taskProgress.clear();

        // Clear task results
        if (this.taskResults) {
            this.taskResults.clear();
            log('StateManager: Cleared all stored task results', 'StateManager', 'DEBUG');
        }

        if (this.actionHistory) {
            this.actionHistory.clear();
            log('StateManager: Cleared all action history', 'StateManager', 'DEBUG');
        }

        // Clear framework memory related to plugins
        for (const key of Object.keys(this.memory?.bank || {})) {
            if (key.startsWith('villager_')) {
                delete this.memory.bank[key];
            }
        }
        
        log('State Manager cleanup completed', 'StateManager', 'INFO');
    }

    /**
     * Record action to history (Hi)
     * Called by BaseAgent after each action execution
     * @param {string} agentId - Agent ID
     * @param {string} action - Action description
     * @param {string} observation - Observation/result of the action
     */
    recordAction(agentId, action, observation) {
        try {
            if (!this.actionHistory.has(agentId)) {
                this.actionHistory.set(agentId, []);
            }
            
            const history = this.actionHistory.get(agentId);
            history.push({
                action: action || 'No action',
                observation: observation || 'No observation',
                timestamp: Date.now()
            });
            
            // Maintain history size limit
            if (history.length > this.maxActionHistorySize) {
                history.shift(); // Remove oldest entry
            }
            
            log(`StateManager: Recorded action for ${agentId} (history size: ${history.length})`, 'StateManager', 'DEBUG');
            
            // Invalidate agent state cache to trigger LLM-based update on next query
            this.invalidateAgentState(agentId);
        } catch (error) {
            log(`Error recording action: ${error.message}`, 'StateManager', 'ERROR');
        }
    }
    
    /**
     * Get action history for an agent (Hi)
     * @param {string} agentId - Agent ID
     * @param {number} lastN - Get last N actions (default: all)
     * @returns {Array} Action history array
     */
    getActionHistory(agentId, lastN = null) {
        try {
            const history = this.actionHistory.get(agentId);
            if (!history || history.length === 0) {
                return [];
            }
            
            if (lastN && lastN > 0) {
                return history.slice(-lastN);
            }
            
            return [...history]; // Return copy
        } catch (error) {
            log(`Error getting action history: ${error.message}`, 'StateManager', 'ERROR');
            return [];
        }
    }

    getFormattedHistory(agentId, lastN = 5) {
        const history = this.getActionHistory(agentId, lastN);
        if (history.length === 0) {
            return '';
        }

        return history
            .map((entry, index) => `${index + 1}. ${entry.action} -> ${entry.observation}`)
            .join('\n');
    }
    
    /**
     * Clear action history for an agent
     * @param {string} agentId - Agent ID
     */
    clearActionHistory(agentId) {
        try {
            if (this.actionHistory.has(agentId)) {
                this.actionHistory.delete(agentId);
                log(`StateManager: Cleared action history for ${agentId}`, 'StateManager', 'INFO');
            }
        } catch (error) {
            log(`Error clearing action history: ${error.message}`, 'StateManager', 'ERROR');
        }
    }

    /**
     * Get filtered environment state using LLM
     * Implements: E = LLM(prompte, Tg, I)
     * @param {Object} targetGoal - The target goal/task (Tg)
     * @param {Object} rawEnvironment - Raw environment state (I) - optional, will fetch if not provided
     * @returns {Object} Filtered environment state relevant to the goal
     */
    async getFilteredEnvironmentState(targetGoal, rawEnvironment = null) {
        try {
            // Get raw environment state if not provided
            const rawEnv = rawEnvironment || await this.getEnvironmentState();
            
            // If no LLM available or no target goal, return raw environment
            if (!this.agent.prompter || !this.agent.prompter.chat_model || !targetGoal) {
                log('StateManager: No LLM or target goal available, returning raw environment', 'StateManager', 'DEBUG');
                return rawEnv;
            }
            
            // Build LLM prompt for environment filtering
            const filterPrompt = this._buildEnvironmentFilterPrompt(targetGoal, rawEnv);
            
            // Get LLM response
            const response = await this.agent.prompter.chat_model.sendRequest([], filterPrompt);
            
            // Parse response
            const filteredEnv = this._parseEnvironmentFilterResponse(response, rawEnv);
            
            log(`StateManager: LLM-based environment filtering completed for goal: ${targetGoal.name || targetGoal.description || 'unknown'}`, 'StateManager', 'INFO');
            
            return filteredEnv;
            
        } catch (error) {
            log(`StateManager: Error in environment filtering, falling back to raw environment: ${error.message}`, 'StateManager', 'ERROR');
            // Fallback to raw environment on error
            return rawEnvironment || await this.getEnvironmentState();
        }
    }
    
    /**
     * Build LLM prompt for environment filtering
     * Implements prompte for: E = LLM(prompte, Tg, I)
     * @private
     */
    _buildEnvironmentFilterPrompt(targetGoal, rawEnvironment) {
        const goalDescription = targetGoal.description || targetGoal.name || String(targetGoal);
        
        // Serialize environment state
        const entitiesSummary = rawEnvironment.entities && rawEnvironment.entities.length > 0
            ? `${rawEnvironment.entities.length} entities detected: ${rawEnvironment.entities.slice(0, 10).map(e => e.type || e.name).join(', ')}${rawEnvironment.entities.length > 10 ? '...' : ''}`
            : 'No entities nearby';
        
        const blocksSummary = rawEnvironment.blocks && Object.keys(rawEnvironment.blocks).length > 0
            ? Object.entries(rawEnvironment.blocks)
                .map(([type, positions]) => `${positions.length}x ${type}`)
                .join(', ')
            : 'No important blocks nearby';
        
        const prompt = `You are analyzing the Minecraft environment to extract information relevant to a specific task goal.

**Target Goal:**
${goalDescription}

**Raw Environment State:**
- Time of day: ${rawEnvironment.time} (${this._getTimeDescription(rawEnvironment.time)})
- Weather: ${rawEnvironment.weather}
- Entities: ${entitiesSummary}
- Blocks: ${blocksSummary}

**Task:**
Filter the environment state to include ONLY information relevant to achieving the target goal. Consider:
1. Which entities are relevant to this goal?
2. Which blocks/resources are needed for this goal?
3. What environmental conditions (time, weather) matter for this goal?
4. What spatial information (distances, positions) is important?

Respond ONLY with valid JSON in this exact format:
{
  "relevantEntities": ["entity1", "entity2"],
  "relevantBlocks": ["block_type1", "block_type2"],
  "environmentalFactors": ["factor1", "factor2"],
  "spatialConsiderations": "brief description of spatial constraints",
  "priorityResources": ["resource1", "resource2"],
  "recommendations": "brief recommendation for task execution based on environment"
}`;

        return prompt;
    }
    
    /**
     * Parse LLM response for environment filtering
     * @private
     */
    _parseEnvironmentFilterResponse(response, rawEnvironment) {
        try {
            const jsonMatch = response.match(/\{[\s\S]*\}/);
            if (!jsonMatch) {
                log('StateManager: No JSON found in environment filter response, using raw environment', 'StateManager', 'WARN');
                return rawEnvironment;
            }
            
            const parsed = JSON.parse(jsonMatch[0]);
            
            // Build filtered environment based on LLM analysis
            const filtered = {
                ...rawEnvironment,
                // Add LLM-filtered metadata
                filtered: true,
                filterMetadata: {
                    relevantEntities: parsed.relevantEntities || [],
                    relevantBlocks: parsed.relevantBlocks || [],
                    environmentalFactors: parsed.environmentalFactors || [],
                    spatialConsiderations: parsed.spatialConsiderations || '',
                    priorityResources: parsed.priorityResources || [],
                    recommendations: parsed.recommendations || ''
                },
                // Filter entities based on LLM analysis
                filteredEntities: this._filterEntitiesByRelevance(
                    rawEnvironment.entities,
                    parsed.relevantEntities || []
                ),
                // Filter blocks based on LLM analysis
                filteredBlocks: this._filterBlocksByRelevance(
                    rawEnvironment.blocks,
                    parsed.relevantBlocks || []
                )
            };
            
            log(`StateManager: Successfully filtered environment - ${filtered.filteredEntities.length} relevant entities, ${Object.keys(filtered.filteredBlocks).length} relevant block types`, 'StateManager', 'DEBUG');
            
            return filtered;
            
        } catch (error) {
            log(`StateManager: Error parsing environment filter response: ${error.message}`, 'StateManager', 'ERROR');
            return rawEnvironment;
        }
    }
    
    /**
     * Filter entities by relevance
     * @private
     */
    _filterEntitiesByRelevance(entities, relevantTypes) {
        if (!entities || !Array.isArray(entities) || relevantTypes.length === 0) {
            return entities || [];
        }
        
        return entities.filter(entity => {
            const entityType = (entity.type || entity.name || '').toLowerCase();
            return relevantTypes.some(relevant => 
                entityType.includes(relevant.toLowerCase()) || 
                relevant.toLowerCase().includes(entityType)
            );
        });
    }
    
    /**
     * Filter blocks by relevance
     * @private
     */
    _filterBlocksByRelevance(blocks, relevantTypes) {
        if (!blocks || typeof blocks !== 'object' || relevantTypes.length === 0) {
            return blocks || {};
        }
        
        const filtered = {};
        for (const [blockType, positions] of Object.entries(blocks)) {
            if (relevantTypes.some(relevant => 
                blockType.toLowerCase().includes(relevant.toLowerCase()) || 
                relevant.toLowerCase().includes(blockType.toLowerCase())
            )) {
                filtered[blockType] = positions;
            }
        }
        
        return filtered;
    }
    
    /**
     * Get time description from Minecraft time value
     * @private
     */
    _getTimeDescription(timeValue) {
        if (timeValue >= 0 && timeValue < 6000) return 'morning';
        if (timeValue >= 6000 && timeValue < 12000) return 'noon';
        if (timeValue >= 12000 && timeValue < 18000) return 'evening';
        return 'night';
    }
    
    /**
     * Schedule periodic state updates for agents and environment
     * Called by AgentController during task execution
     * @param {Array} agentIds - List of agent IDs to update
     * @param {number} intervalMs - Update interval in milliseconds (default: 10000)
     * @returns {number} Interval ID for cleanup
     */
    schedulePeriodicStateUpdates(agentIds, intervalMs = StateManager.PERIODIC_UPDATE_DEFAULT_MS) {
        try {
            log(`StateManager: Scheduling periodic state updates every ${intervalMs}ms for ${agentIds.length} agents`, 'StateManager', 'INFO');
            
            const intervalId = setInterval(async () => {
                try {
                    // Update environment state
                    await this.updateEnvironmentState();
                    
                    // Update agent states
                    for (const agentId of agentIds) {
                        await this.updateAgentState(agentId);
                    }
                    
                    log(`StateManager: Periodic state update completed for ${agentIds.length} agents`, 'StateManager', 'DEBUG');
                } catch (error) {
                    log(`StateManager: Error in periodic state update: ${error.message}`, 'StateManager', 'ERROR');
                }
            }, intervalMs);
            
            return intervalId;
        } catch (error) {
            log(`StateManager: Error scheduling periodic updates: ${error.message}`, 'StateManager', 'ERROR');
            return null;
        }
    }
    
    /**
     * Cancel periodic state updates
     * @param {number} intervalId - The interval ID returned by schedulePeriodicStateUpdates
     */
    cancelPeriodicStateUpdates(intervalId) {
        try {
            if (intervalId) {
                clearInterval(intervalId);
                log('StateManager: Cancelled periodic state updates', 'StateManager', 'INFO');
            }
        } catch (error) {
            log(`StateManager: Error cancelling periodic updates: ${error.message}`, 'StateManager', 'ERROR');
        }
    }
}

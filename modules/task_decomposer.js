/**
 * Task Decomposer for Collaboration Plugin
 * 
 * Responsible for decomposing complex tasks into subtasks and managing task dependencies
 */

import { log, generateId } from './utils.js';
import { splitContentAndJSON } from '../../../utils/generation.js';
import https from 'https';

/**
 * Simple fetch wrapper using https module for better compatibility
 * @param {string} url 
 * @returns {Promise<Response>}
 */
async function safeFetch(url) {
    // Try to use native fetch first (Node 18+)
    if (typeof fetch !== 'undefined') {
        return await fetch(url);
    }

    // Fallback to https module
    return new Promise((resolve, reject) => {
        https.get(url, (res) => {
            let data = '';
            res.on('data', chunk => data += chunk);
            res.on('end', () => {
                resolve({
                    ok: res.statusCode >= 200 && res.statusCode < 300,
                    status: res.statusCode,
                    statusText: res.statusMessage,
                    json: async () => JSON.parse(data),
                    text: async () => data
                });
            });
        }).on('error', reject);
    });
}


export class TaskDecomposer {
    /**
     * Create task decomposer instance
     * @param {Prompter} prompter
     */
    constructor(prompter) {
        if (prompter && prompter.chat_model) {
            if (prompter.chat_model.model && prompter.chat_model.model.includes('mistral') && !prompter.chat_model.api) {
                log('Applying fix for prompter.chat_model.api setting', 'TaskDecomposer', 'WARN');
                prompter.chat_model.api = 'mistral';
            }

            const originalSendRequest = prompter.chat_model.sendRequest;
            if (originalSendRequest) {
                prompter.chat_model.sendRequest = async (turns, systemMessage) => {
                    try {
                        // ensure turns is an array and not empty
                        const safeTurns = Array.isArray(turns) && turns.length > 0 ? turns : [{ role: 'user', content: systemMessage || 'Please process the task' }];
                        // ensure systemMessage has content
                        const safeSystemMessage = systemMessage || 'You are a Minecraft task decomposition expert';

                        log('Sending safe request to LLM', 'TaskDecomposer', 'DEBUG');
                        const response = await originalSendRequest.call(prompter.chat_model, safeTurns, safeSystemMessage);

                        // Check if response is a generic greeting
                        if (response && typeof response === 'string' &&
                            (response.includes("You haven't provided any specific message") ||
                                response.includes("Could you please clarify") ||
                                response.includes("I'm here to help"))) {
                            log('Received generic greeting response from LLM, using fallback', 'TaskDecomposer', 'WARN');
                            // Return a valid default JSON response
                            return '```[{"id": "task_1", "name": "Default_Task", "description": "Complete the assigned task", "dependencies": []}]```';
                        }

                        return response;
                    } catch (error) {
                        log(`Error in wrapped sendRequest: ${error.message}`, 'TaskDecomposer', 'ERROR');
                        // Return default JSON response
                        return '```[{"id": "task_1", "name": "Error_Recovery_Task", "description": "Recover from LLM communication error", "dependencies": []}]```';
                    }
                };
            }
        }

        this.prompter = prompter;

        // Map from taskID to task object for quick lookup
        this.taskIdMap = new Map();

        // Task dependency graph
        this.dependencyGraph = new Map();

        // Completed tasks tracking
        this.completedTasks = new Set();

        // Benchmark advancement catalog (inline)
        this.advancementBaseUrl = 'https://minecraft-ai-embodied-benchmark.megrez.plus/api';
        this.advancementCacheTtlMs = 10 * 60 * 1000; // 10 minutes
        /** @type {Map<string, { data: any, expiresAt: number }>} */
        this._advancementCache = new Map();

        log('Task Decomposer initialized', 'TaskDecomposer', 'INFO');
    }

    _advCacheGet(key) {
        const entry = this._advancementCache.get(key);
        if (!entry) return null;
        if (entry.expiresAt < Date.now()) {
            this._advancementCache.delete(key);
            return null;
        }
        return entry.data;
    }

    _advCacheSet(key, data) {
        this._advancementCache.set(key, { data, expiresAt: Date.now() + this.advancementCacheTtlMs });
    }

    /**
     * Fetch a single advancement definition by slug.
     * @param {string} slug e.g. "story/mine_stone"
     */
    async getAdvancement(slug) {
        const cacheKey = `adv:${slug}`;
        const cached = this._advCacheGet(cacheKey);
        if (cached) return cached;

        const url = `${this.advancementBaseUrl}/advancement/${slug}`;
        const res = await safeFetch(url);
        if (!res.ok) {
            throw new Error(`Advancement API returned ${res.status} for ${slug}`);
        }
        const data = await res.json();
        this._advCacheSet(cacheKey, data);
        return data;
    }

    /**
     * Given a list of slugs, fetch all definitions (best-effort).
     * @param {string[]} slugs
     * @returns {Promise<Array<{slug: string, ok: boolean, data?: any, error?: string}>>}
     */
    async getAdvancements(slugs) {
        const unique = Array.from(new Set((slugs || []).filter(Boolean)));
        const results = [];
        for (const slug of unique) {
            try {
                const data = await this.getAdvancement(slug);
                results.push({ slug, ok: true, data });
            } catch (e) {
                results.push({ slug, ok: false, error: e?.message || String(e) });
            }
        }
        return results;
    }

    /**
     * Fetch all available advancements from API (cached)
     */
    async getAllAdvancements() {
        const cacheKey = 'all_advancements';
        const cached = this._advCacheGet(cacheKey);
        if (cached) return cached;

        try {
            const url = `${this.advancementBaseUrl}/advancements`;
            log(`Fetching all advancements from: ${url}`, 'TaskDecomposer', 'DEBUG');
            const res = await safeFetch(url);
            if (!res.ok) {
                throw new Error(`Advancements API returned ${res.status}`);
            }
            const data = await res.json();
            const advancements = data.advancements || [];
            log(`Successfully fetched ${advancements.length} advancements from API`, 'TaskDecomposer', 'INFO');
            this._advCacheSet(cacheKey, advancements);
            return advancements;
        } catch (e) {
            log(`Failed to fetch all advancements: ${e?.message || String(e)}`, 'TaskDecomposer', 'ERROR');
            log(`Error stack: ${e?.stack}`, 'TaskDecomposer', 'DEBUG');
            return [];
        }
    }

    /**
     * Use LLM to infer relevant advancement slugs based on task description
     */
    async inferAdvancementSlugs(globalTask, maxSuggestions = 5) {
        try {
            const allAdvancements = await this.getAllAdvancements();
            if (!allAdvancements || allAdvancements.length === 0) {
                log('No advancements available for inference', 'TaskDecomposer', 'WARN');
                return [];
            }

            // Create a simplified list for the LLM (only essential info)
            const advList = allAdvancements.map(adv => ({
                slug: adv.slug,
                name: adv.name,
                actual: adv.actual,
                level: adv.level
            }));

            const prompt = `You are a Minecraft advancement expert. Given a task, identify the MOST relevant advancements that would be achieved while completing this task.

## Task
Name: ${globalTask.name}
Requirement: ${globalTask.requirement || globalTask.description || 'Complete the task'}

## Available Advancements (${advList.length} total)
${JSON.stringify(advList.slice(0, 100))} ${advList.length > 100 ? `... and ${advList.length - 100} more` : ''}

### Instructions
- Select UP TO ${maxSuggestions} most relevant advancements that directly relate to completing this task
- Return ONLY a JSON array of advancement slugs inside triple backticks
- If no advancements are relevant, return an empty array: \`\`\`[]\`\`\`
- Do NOT include unrelated advancements

### Example Output Format
\`\`\`["story/mine_stone", "story/upgrade_tools", "story/smelt_iron"]\`\`\`

Return your answer now:`;

            const response = await this.prompter.chat_model.sendRequest([], prompt);

            // Parse response
            const backtickMatch = /```([\s\S]*?)```/.exec(response || '');
            if (!backtickMatch) {
                log('LLM advancement inference: no triple-backtick JSON found', 'TaskDecomposer', 'WARN');
                return [];
            }

            let jsonContent = backtickMatch[1].trim();
            if (jsonContent.toLowerCase().startsWith('json')) {
                jsonContent = jsonContent.substring(4).trim();
            }

            const slugs = JSON.parse(jsonContent);
            if (!Array.isArray(slugs)) {
                log('LLM advancement inference: response is not an array', 'TaskDecomposer', 'WARN');
                return [];
            }

            // Validate slugs exist in the advancement list
            const validSlugs = slugs.filter(slug =>
                advList.some(adv => adv.slug === slug)
            );

            log(`Inferred ${validSlugs.length} relevant advancement slugs: ${validSlugs.join(', ')}`, 'TaskDecomposer', 'INFO');
            return validSlugs;

        } catch (error) {
            log(`Error inferring advancement slugs: ${error.message}`, 'TaskDecomposer', 'ERROR');
            return [];
        }
    }

    /**
     * Candidate advancements for a task.
     *
     * Strategy:
     * 1. If globalTask.advancementSlugs/globalTask.advancements/globalTask.advancement is provided -> use it.
     * 2. Otherwise, use LLM to infer relevant advancements from task description
     */
    async getAdvancementCandidatesForTask(globalTask) {
        const slugs =
            (Array.isArray(globalTask?.advancementSlugs) && globalTask.advancementSlugs) ||
            (Array.isArray(globalTask?.advancements) && globalTask.advancements) ||
            (typeof globalTask?.advancement === 'string' ? [globalTask.advancement] : []);

        // If no explicit slugs provided, try to infer them
        let finalSlugs = slugs;
        if (!slugs || slugs.length === 0) {
            log('No explicit advancement slugs provided, attempting to infer from task description...', 'TaskDecomposer', 'INFO');
            finalSlugs = await this.inferAdvancementSlugs(globalTask);
        }

        if (!finalSlugs || finalSlugs.length === 0) {
            log('No advancement candidates found or inferred for this task', 'TaskDecomposer', 'INFO');
            return [];
        }

        const fetched = await this.getAdvancements(finalSlugs);
        const ok = fetched.filter(r => r.ok).map(r => ({ slug: r.slug, ...r.data }));
        const failed = fetched.filter(r => !r.ok);
        if (failed.length > 0) {
            log(
                `Some advancements could not be fetched: ${failed.map(f => `${f.slug} (${f.error})`).join(', ')}`,
                'TaskDecomposer',
                'WARN'
            );
        }
        return ok;
    }

    _mapDependencyByDescription(dep, descriptionToIdMap) {
        const depStr = dep.toString().trim().toLowerCase();
        if (descriptionToIdMap.has(depStr)) {
            const matchedId = descriptionToIdMap.get(depStr);
            log(`Mapped dependency description "${dep}" to task ID ${matchedId}`, 'TaskDecomposer', 'DEBUG');
            return matchedId;
        }
        return dep;
    }

    /**
     * Mark a task as completed
     * @param {string} taskId - Task ID
     */
    markTaskCompleted(taskId) {
        if (this.completedTasks.has(taskId)) {
            log(`Task ${taskId} already marked as completed`, 'TaskDecomposer', 'DEBUG');
            return;
        }
        this.completedTasks.add(taskId);
        this.updateTaskStatus(taskId, 'completed');
        log(`Marked task as completed: ${taskId}`, 'TaskDecomposer', 'INFO');
    }

    _normalizeAgentStateInput(agentState) {
        if (agentState instanceof Map) {
            return Array.from(agentState.entries()).map(([agentId, state]) => ({
                agentId: String(agentId),
                ...(state && typeof state === 'object' ? state : { rawState: state })
            }));
        }

        if (Array.isArray(agentState)) {
            return agentState.map((state, index) => ({
                agentId: String(state?.agentId ?? state?.id ?? index),
                ...(state && typeof state === 'object' ? state : { rawState: state })
            }));
        }

        if (agentState && typeof agentState === 'object') {
            return Object.entries(agentState).map(([agentId, state]) => ({
                agentId: String(agentId),
                ...(state && typeof state === 'object' ? state : { rawState: state })
            }));
        }

        return [];
    }

    _summarizeInventory(inventory, limit = 8) {
        if (!Array.isArray(inventory)) {
            return [];
        }

        return inventory
            .slice(0, limit)
            .map(item => ({
                name: item?.name || item?.displayName || item?.type || 'unknown',
                count: Number(item?.count ?? item?.quantity ?? 0)
            }))
            .filter(item => item.name && item.count >= 0);
    }

    _summarizeAgentForPlanning(agentState) {
        const inventory = this._summarizeInventory(agentState?.inventory);
        const equipment = agentState?.equipment && typeof agentState.equipment === 'object'
            ? agentState.equipment
            : {};

        return {
            agentId: String(agentState?.agentId ?? agentState?.id ?? 'unknown'),
            name: agentState?.name || agentState?.agentName || null,
            position: agentState?.position || null,
            health: agentState?.health ?? null,
            food: agentState?.food ?? null,
            inventory,
            equipment,
            capabilities: Array.isArray(agentState?.capabilities) ? agentState.capabilities : [],
            currentGoal: agentState?.currentGoal || null,
            taskProgress: agentState?.taskProgress || null,
            stateDescription: agentState?.stateDescription || null,
            profileSnapshot: agentState?.profileSnapshot || null,
            privateMemory: agentState?.privateMemory || null,
            recentActions: Array.isArray(agentState?.actionHistory)
                ? agentState.actionHistory.slice(-5)
                : [],
            sharedInfo: agentState?.sharedInfo || null,
            leadershipAdvantage: agentState?.leadershipAdvantage || null,
            advantageStatement: agentState?.advantageStatement || null
        };
    }

    _buildTeamPlanningSnapshot(agentState) {
        const normalizedAgents = this._normalizeAgentStateInput(agentState);
        return normalizedAgents.map(state => this._summarizeAgentForPlanning(state));
    }

    _buildTeamResourceSnapshot(teamState) {
        const totals = new Map();
        for (const agent of teamState || []) {
            for (const item of agent?.inventory || []) {
                const itemName = item?.name || 'unknown';
                totals.set(itemName, (totals.get(itemName) || 0) + Number(item?.count ?? 0));
            }
        }

        return Array.from(totals.entries())
            .map(([name, count]) => ({ name, count }))
            .sort((left, right) => right.count - left.count || left.name.localeCompare(right.name))
            .slice(0, 20);
    }

    _normalizePreferredAgentId(preferredAgentId) {
        if (preferredAgentId == null) {
            return null;
        }
        const normalized = String(preferredAgentId).trim();
        return normalized !== '' ? normalized : null;
    }

    _normalizeAssignmentHint(assignmentHint) {
        if (typeof assignmentHint !== 'string') {
            return '';
        }
        return assignmentHint.trim().slice(0, 240);
    }

    _coerceParsedTasks(parsedJson, rawText = '') {
        const isTaskLike = (task) => !!task &&
            typeof task === 'object' &&
            !Array.isArray(task) &&
            [
                task.id,
                task.name,
                task.description,
                task.task,
                task.dependencies,
                task.preferredAgentId,
                task.assignmentHint
            ].some(value => value !== undefined);

        if (Array.isArray(parsedJson)) {
            return parsedJson.filter(isTaskLike);
        }

        if (isTaskLike(parsedJson)) {
            return [parsedJson];
        }

        const nestedTasks = parsedJson && typeof parsedJson === 'object'
            ? (parsedJson.subtasks || parsedJson.tasks)
            : null;
        if (Array.isArray(nestedTasks)) {
            return nestedTasks.filter(isTaskLike);
        }

        const recoveredTasks = [];
        for (const objectText of (typeof rawText === 'string' ? rawText.match(/\{[\s\S]*?\}/g) : null) || []) {
            try {
                const parsed = JSON.parse(objectText);
                if (isTaskLike(parsed)) {
                    recoveredTasks.push(parsed);
                }
            } catch {
                // Ignore malformed fragments and continue recovering other candidates.
            }
        }

        return recoveredTasks;
    }

    _extractFirstJsonArrayBlock(text) {
        if (typeof text !== 'string') {
            return null;
        }

        const start = text.indexOf('[');
        if (start === -1) {
            return null;
        }

        let depth = 0;
        let inString = false;
        let escaped = false;

        for (let index = start; index < text.length; index++) {
            const char = text[index];

            if (inString) {
                if (escaped) {
                    escaped = false;
                    continue;
                }
                if (char === '\\') {
                    escaped = true;
                    continue;
                }
                if (char === '"') {
                    inString = false;
                }
                continue;
            }

            if (char === '"') {
                inString = true;
                continue;
            }
            if (char === '[') {
                depth += 1;
                continue;
            }
            if (char === ']') {
                depth -= 1;
                if (depth === 0) {
                    return text.slice(start, index + 1);
                }
            }
        }

        return null;
    }

    /**
     * Decompose global task into subtasks
     * @param {Object} globalTask 
     * @param {Object} environmentState 
     * @param {Object} agentState 
     * @returns {Array} 
     */
    async decomposeTask(globalTask, environmentState, agentState, options = {}) {
        try {
            // Check if globalTask is valid
            if (!globalTask || typeof globalTask !== 'object') {
                throw new Error('Invalid globalTask provided');
            }

            log(`Decomposing task: ${globalTask.name || 'Unnamed_Task'}`, 'TaskDecomposer', 'INFO');
            const teamState = this._buildTeamPlanningSnapshot(agentState);
            const teamResources = this._buildTeamResourceSnapshot(teamState);
            const phaseContext = options.phaseContext || globalTask.currentPhaseContext || globalTask.phaseContext || null;
            const phaseProgress = options.phaseProgress || globalTask.phaseProgress || null;
            const scopeGoal = phaseContext
                ? (phaseContext.goal || phaseContext.description || phaseContext.name || globalTask.requirement || globalTask.description || globalTask.name)
                : (globalTask.requirement || globalTask.description || globalTask.name);
            const phaseSection = phaseContext ? `
            ## Dynamic Phase Scope
            This is DYNAMIC mode with phase-based leadership.
            Decompose ONLY the elected current phase, not the whole global task.
            ${JSON.stringify({
                phase: phaseContext,
                progress: phaseProgress
            })}
            ` : '';
            const phaseConstraints = phaseContext ? `
            ### DYNAMIC PHASE CONSTRAINTS
            - This DAG must cover ONLY the elected phase goal: ${scopeGoal}
            - Stop at the phase exit condition; do NOT include later phases unless they are explicitly part of this phase.
            - Validate prerequisites before acting on the phase vote. If the phase vote skips a required tool/material/preparation step, include the prerequisite work needed for this phase before the later action.
            - Use completed phase history, team inventories, and current progress to avoid repeating work.
            - If the global task is not complete after this phase, a new election will choose the next phase leader.
            - Resource coordinates and inventory facts are shared context for assigning executors; they do not mean the coordinate holder must perform or lead every subtask.
            ` : '';

            // Generate subtasks
            const prompt = `You are a precise Minecraft task decomposition expert who creates valid JSON subtask lists with meaningful dependencies.

            # CRITICAL GOAL
            Produce subtasks that are DIRECTLY EXECUTABLE by this minecraft-ai framework via EXACTLY ONE Agent.handleMessage iteration.
            ${phaseContext ? 'For this request, produce a DAG for ONLY the elected current phase.' : 'For this request, produce a DAG for the full global task.'}

            ## IMPORTANT EXECUTION MODEL (READ CAREFULLY)
            - Each subtask will be given to an agent.
            - The agent will run handleMessage() for ONLY ONE iteration.
            - In one iteration, the agent can execute at most ONE !command.
            - Therefore EACH subtask MUST be solvable by executing ONE single command once.
            - If anything would require multiple steps (move first, search first, craft first, equip first, then act), you MUST split those into separate subtasks with dependencies.

            ## Available Commands / Actions (MUST USE)
            Below is the exact list of commands supported by the framework, including required parameters and types.
            You MUST plan using ONLY these commands when you need the agent to act.
            When a subtask requires an in-game action, include a concrete command call with ALL required arguments.

            $COMMAND_DOCS

            ## Global Task
            ${JSON.stringify(globalTask)}
            ${phaseSection}
            ## Environment State
            ${JSON.stringify(environmentState)}
            ## Team Agent States
            ${JSON.stringify(teamState)}
            ## Team Resource Totals
            ${JSON.stringify(teamResources)}
            ## Existing Tasks
            ${JSON.stringify(Array.from(this.taskIdMap.values()) || [])}

            ### ABSOLUTE FORMAT REQUIREMENTS (RESPONSES NOT FOLLOWING THESE WILL BE REJECTED)
            1. The result MUST include a JSON array enclosed in triple backticks (\`\`\`) with NO language label
            2. ONLY the JSON array between backticks will be processed
            3. Each subtask object MUST contain: "id", "name", "description", and "dependencies"
            4. Each subtask MAY additionally include: "preferredAgentId" and "assignmentHint"
            5. Use strict double quotes for all properties and string values
            5.1 If a command inside "description" needs string arguments, you MUST escape inner quotes like \\"torch\\" so the JSON stays valid
            6. Ensure valid JSON syntax with no trailing commas
            7. NO JavaScript code, variables, comments, or explanations

            ### SUBTASK EXECUTABILITY REQUIREMENTS (MOST IMPORTANT)
            - Each subtask description MUST end with EXACTLY ONE explicit single command invocation the agent can run, e.g.:
              - "Collect 10 dirt blocks nearby. !collectBlocks(\\"dirt\\", 10)"
              - "Search for oak_log within 64 blocks and approach it. !searchForBlock(\\"oak_log\\", 64)"
            - The subtask must be COMPLETABLE by running that ONE command ONCE.
            - If a task would require repeating the same command multiple times, split into multiple subtasks (e.g., collect 10 -> two collect 5 tasks).
            - DO NOT include multiple commands.
            - DO NOT include multi-step instructions like "then", "after", "before" unless they are expressed via dependencies and separate subtasks.
            - DO NOT omit required command arguments. If a command requires a parameter, ALWAYS provide it.
            - Dependencies must reflect command preconditions (e.g., craft depends on collecting).
            - Never plan a mining/crafting/smelting command before its required tool, material, station, or fuel prerequisite is satisfied by inventory/progress or by an earlier dependency.

            ### DECOMPOSITION QUALITY REQUIREMENTS
            - Prefer SMALL atomic subtasks (more tasks is OK)
            - Make dependencies explicit and form a valid DAG (Directed Acyclic Graph) with no cycles
            - Plan for the WHOLE TEAM, not only one agent
            - Before creating any collection or crafting subtask, first check Team Resource Totals and per-agent inventory
            - Use each agent's sharedInfo for known coordinates, nearby resources, and reusable task facts
            - Reuse items, equipment, progress, and knowledge already held by any agent before creating new collection subtasks
            - If some agent already has enough required materials, do NOT add redundant gathering subtasks for those materials
            - If an existing resource can already satisfy the need, prefer a direct-use subtask over gather-first subtasks
            - Do NOT create duplicate collection subtasks for the same material unless current team resources are clearly insufficient
            - For plain team resource collection goals, success means the TEAM collectively has enough items; do NOT add consolidation, delivery, give, or transfer subtasks unless the global task explicitly asks to deliver items to a specific agent/place.
            - Use !givePlayer only when item delivery is explicitly required by the task. Do NOT invent unsupported commands such as !transferItems.
            - Prefer giving a subtask to the agent who already has the materials, position, tools, or context needed to do it cheaply
            - Do not assign all subtasks to a single agent; choose executors from sharedInfo, inventory, position, and task fit
            - Set "preferredAgentId" when one agent is clearly the best fit; otherwise omit it or set it to null
            - If you set "preferredAgentId", include a short factual "assignmentHint" explaining why this agent is preferred
            - Keep "assignmentHint" under 20 words and base it only on provided team state
            - Never invent resources or capabilities that are not present in the provided state
            ${phaseConstraints}

            ### CORRECT EXAMPLE (ONE COMMAND PER TASK)
            \`\`\`[
              {"id": "task_1", "name": "GetDirt", "description": "Collect 10 dirt blocks nearby. !collectBlocks(\\"dirt\\", 10)", "dependencies": [], "preferredAgentId": "1", "assignmentHint": "Agent 1 is already beside dirt"},
              {"id": "task_2", "name": "FindOak", "description": "Search for oak_log within 64 blocks and approach it. !searchForBlock(\\"oak_log\\", 64)", "dependencies": ["task_1"]}
            ]\`\`\`

            Return your answer now:`;

            const response = await this.prompter.chat_model.sendRequest([], prompt);

            // Print the complete raw LLM response to help debug task decomposition issues
            log(`LLM raw response: ${response}`, 'TaskDecomposer', 'DEBUG');

            let cleanedResponse = response || '';
            let subtasks = [];

            try {
                // First, try to extract JSON from triple backticks
                let parsedJson = [];

                // Extract content between triple backticks
                const backtickRegex = /```([\s\S]*?)```/;
                const match = backtickRegex.exec(cleanedResponse);

                if (match && match[1]) {
                    let jsonContent = match[1].trim();
                    log(`Extracted JSON content from backticks: ${jsonContent.substring(0, 100)}...`, 'TaskDecomposer', 'DEBUG');

                    if (jsonContent.toLowerCase().startsWith('json')) {
                        log('Found "json" prefix in content, removing it', 'TaskDecomposer', 'INFO');
                        jsonContent = jsonContent.substring(4).trim();
                    }

                    try {
                        // Try to parse directly
                        parsedJson = JSON.parse(jsonContent);
                    } catch (e) {
                        log(`Direct JSON parse failed: ${e.message}`, 'TaskDecomposer', 'WARN');
                        // If direct parse fails, try to find and extract JSON array
                        const arrayContent = this._extractFirstJsonArrayBlock(jsonContent);
                        if (arrayContent) {
                            try {
                                parsedJson = JSON.parse(arrayContent);
                                log('Successfully parsed JSON array from content', 'TaskDecomposer', 'INFO');
                            } catch (innerError) {
                                log(`Array JSON parse failed: ${innerError.message}`, 'TaskDecomposer', 'ERROR');
                                // Improvement: Try a more robust parsing method instead of directly calling splitContentAndJSON
                                try {
                                    // Try to remove all non-JSON characters
                                    const cleanedArrayContent = arrayContent.replace(/[^\{\}\[\],"':\.\-\+\d\s\w]/g, '');
                                    parsedJson = JSON.parse(cleanedArrayContent);
                                    log('Successfully parsed cleaned JSON array', 'TaskDecomposer', 'INFO');
                                } catch (cleanError) {
                                    log(`Cleaned array parse failed: ${cleanError.message}`, 'TaskDecomposer', 'ERROR');
                                    // Finally fall back to splitContentAndJSON
                                    const [content, data] = splitContentAndJSON(cleanedResponse);
                                    if (data && typeof data === 'object') {
                                        parsedJson = data;
                                    }
                                }
                            }
                        } else {
                            try {
                                // Try to clean content and parse directly
                                let cleanedContent = cleanedResponse.replace(/^[^\{\[]*/, '').replace(/[^\}\]]*$/, '');

                                if (cleanedContent.toLowerCase().startsWith('json')) {
                                    log('Found "json" prefix in cleaned content, removing it', 'TaskDecomposer', 'INFO');
                                    cleanedContent = cleanedContent.substring(4).trim();
                                }

                                parsedJson = JSON.parse(cleanedContent);
                                log('Successfully parsed cleaned response directly', 'TaskDecomposer', 'INFO');
                            } catch (directError) {
                                log(`Direct cleaned parse failed: ${directError.message}`, 'TaskDecomposer', 'ERROR');
                                // Finally fall back to splitContentAndJSON
                                const [content, data] = splitContentAndJSON(cleanedResponse);
                                if (data && typeof data === 'object') {
                                    parsedJson = data;
                                }
                            }
                        }
                    }
                } else {
                    log('No triple backticks found, trying alternative parsing methods', 'TaskDecomposer', 'INFO');
                    try {
                        // Try to find and extract JSON array
                        const extractedArray = this._extractFirstJsonArrayBlock(cleanedResponse);
                        if (extractedArray) {
                            let arrayContent = extractedArray;

                            // Handle case where "json" string is at the beginning
                            if (arrayContent.toLowerCase().includes('json\n')) {
                                log('Found "json" prefix in array content, removing it', 'TaskDecomposer', 'INFO');
                                arrayContent = arrayContent.replace(/json\n/i, '').trim();
                            }

                            try {
                                parsedJson = JSON.parse(arrayContent);
                                log('Successfully parsed JSON array from full response', 'TaskDecomposer', 'INFO');
                            } catch (arrayError) {
                                log(`Array parse failed: ${arrayError.message}`, 'TaskDecomposer', 'WARN');
                                // Try a more aggressive cleaning method
                                let cleanedArrayContent = extractedArray;
                                log(`Raw array content before cleanup: ${cleanedArrayContent.substring(0, 200)}...`, 'TaskDecomposer', 'DEBUG');

                                // Remove all non-JSON characters, but keep necessary symbols
                                cleanedArrayContent = cleanedArrayContent.replace(/[^\{\}\[\],"':\.\-\+\d\s\w]/g, '');
                                log(`After removing non-JSON chars: ${cleanedArrayContent.substring(0, 200)}...`, 'TaskDecomposer', 'DEBUG');

                                // Remove extra whitespace, but keep necessary separators
                                cleanedArrayContent = cleanedArrayContent.replace(/\s+/g, ' ').trim();
                                log(`After whitespace cleanup: ${cleanedArrayContent.substring(0, 200)}...`, 'TaskDecomposer', 'DEBUG');

                                // Ensure correct usage of commas and colons
                                cleanedArrayContent = cleanedArrayContent.replace(/"\s*:/g, '":');
                                cleanedArrayContent = cleanedArrayContent.replace(/:\s*"/g, ':"');
                                cleanedArrayContent = cleanedArrayContent.replace(/,\s*"/g, ',"');
                                log(`After punctuation cleanup: ${cleanedArrayContent.substring(0, 200)}...`, 'TaskDecomposer', 'DEBUG');

                                // Try to parse again
                                try {
                                    parsedJson = JSON.parse(cleanedArrayContent);
                                    log('Successfully parsed aggressively cleaned JSON array from full response', 'TaskDecomposer', 'INFO');
                                } catch (cleanError) {
                                    log(`Cleaned array parse failed: ${cleanError.message}`, 'TaskDecomposer', 'ERROR');
                                    // Try to parse each task object step by step
                                    try {
                                        // Extract all task objects
                                        const taskObjects = cleanedArrayContent.match(/\{[^\}]*\}/g) || [];
                                        log(`Found ${taskObjects.length} potential task objects`, 'TaskDecomposer', 'DEBUG');
                                        if (taskObjects.length > 0) {
                                            // Try to parse each task object
                                            const validTasks = [];
                                            for (const taskStr of taskObjects) {
                                                try {
                                                    const taskObj = JSON.parse(taskStr);
                                                    validTasks.push(taskObj);
                                                    log(`Successfully parsed task: ${taskObj.id || 'unnamed'}`, 'TaskDecomposer', 'DEBUG');
                                                } catch (taskError) {
                                                    // Ignore individual task parse errors and continue with the next
                                                    log(`Failed to parse individual task: ${taskError.message}`, 'TaskDecomposer', 'DEBUG');
                                                }
                                            }
                                            if (validTasks.length > 0) {
                                                parsedJson = validTasks;
                                                log(`Successfully parsed ${validTasks.length} tasks individually`, 'TaskDecomposer', 'INFO');
                                            }
                                        }
                                    } catch (stepError) {
                                        log(`Step-by-step parsing failed: ${stepError.message}`, 'TaskDecomposer', 'ERROR');
                                    }
                                }
                            }
                        } else {
                            try {
                                parsedJson = JSON.parse(cleanedResponse);
                                log('Successfully parsed full response directly', 'TaskDecomposer', 'INFO');
                            } catch (directError) {
                                log(`Direct parse failed: ${directError.message}`, 'TaskDecomposer', 'WARN');
                                const cleanedContent = cleanedResponse.replace(/^[^{\[]*/, '').replace(/[^}\]]*$/, '');
                                try {
                                    parsedJson = JSON.parse(cleanedContent);
                                    log('Successfully parsed cleaned full response', 'TaskDecomposer', 'INFO');
                                } catch (cleanDirectError) {
                                    log(`Cleaned direct parse failed: ${cleanDirectError.message}`, 'TaskDecomposer', 'ERROR');
                                }
                            }
                        }
                    } catch (error) {
                        log(`All alternative parsing methods failed: ${error.message}`, 'TaskDecomposer', 'ERROR');
                        log(`Raw response content: ${cleanedResponse.substring(0, 300)}...`, 'TaskDecomposer', 'DEBUG');
                        // Finally fall back to splitContentAndJSON
                        try {
                            const [content, data] = splitContentAndJSON(cleanedResponse);
                            if (data && typeof data === 'object') {
                                parsedJson = data;
                                log('Successfully parsed using splitContentAndJSON fallback', 'TaskDecomposer', 'INFO');
                            }
                        } catch (splitError) {
                            log(`splitContentAndJSON fallback failed: ${splitError.message}`, 'TaskDecomposer', 'ERROR');
                        }
                    }
                }

                const parsedTasks = this._coerceParsedTasks(parsedJson, cleanedResponse);
                const parsedWasTaskArray = Array.isArray(parsedJson);
                if (parsedTasks.length > 0) {
                    if (!parsedWasTaskArray) {
                        log(`Recovered ${parsedTasks.length} task-like objects from malformed LLM output`, 'TaskDecomposer', 'WARN');
                    }
                    parsedJson = parsedTasks;
                } else {
                    throw new Error('LLM response did not contain any valid task objects');
                }

                log(`Successfully parsed ${parsedJson.length} subtasks from LLM response`, 'TaskDecomposer', 'DEBUG');

                subtasks = parsedJson.map(task => {
                    // Handle empty objects or invalid structures
                    if (!task || typeof task !== 'object') {
                        log('Received invalid task structure, creating default task', 'TaskDecomposer', 'WARN');
                        return {
                            id: generateId('task_'),
                            name: 'Default_Task',
                            description: 'Default task created due to invalid structure',
                            dependencies: [],
                            isDefaultTask: true
                        };
                    }

                    // Provide default values for missing fields
                    return {
                        id: task.id && typeof task.id === 'string' && task.id.trim() !== '' ? task.id : generateId('task_'),
                        name: task.name && typeof task.name === 'string' && task.name.trim() !== '' ? task.name : `Recovered_Task_${task.id || generateId('task_')}`,
                        // Support both 'task' and 'description' fields for task description
                        description: (task.description && typeof task.description === 'string' && task.description.trim() !== '' ? task.description :
                            task.task && typeof task.task === 'string' && task.task.trim() !== '' ? task.task :
                            scopeGoal && typeof scopeGoal === 'string' && scopeGoal.trim() !== '' ? scopeGoal :
                            globalTask?.requirement && typeof globalTask.requirement === 'string' && globalTask.requirement.trim() !== '' ? globalTask.requirement :
                            globalTask?.description && typeof globalTask.description === 'string' && globalTask.description.trim() !== '' ? globalTask.description :
                            `Execute task related to ${globalTask?.name || 'the global objective'}`),
                        dependencies: Array.isArray(task.dependencies) ? task.dependencies : [],
                        preferredAgentId: this._normalizePreferredAgentId(task.preferredAgentId),
                        assignmentHint: this._normalizeAssignmentHint(task.assignmentHint),
                        isLLMGenerated: true
                    };
                }).filter(task => {
                    // Final validation to ensure all required fields are present
                    const idValid = task && typeof task.id === 'string' && task.id.trim() !== '';
                    const nameValid = typeof task.name === 'string' && task.name.trim() !== '';
                    const descriptionValid = typeof task.description === 'string' && task.description.trim() !== '';
                    const dependenciesValid = Array.isArray(task.dependencies);

                    const isValid = task && typeof task === 'object' && idValid && nameValid && descriptionValid && dependenciesValid;

                    if (!isValid) {
                        const reasons = [];
                        if (!task || typeof task !== 'object') reasons.push('not an object');
                        if (!idValid) reasons.push('invalid id');
                        if (!nameValid) reasons.push('invalid name');
                        if (!descriptionValid) reasons.push('invalid description');
                        if (!dependenciesValid) reasons.push('invalid dependencies');

                        log(`Invalid subtask filtered out (reasons: ${reasons.join(', ')}): ${JSON.stringify(task)}`, 'TaskDecomposer', 'ERROR');
                    } else if (task.isLLMGenerated) {
                        // Add detailed log for successfully parsed LLM-generated task
                        log(`Successfully validated LLM-generated task: ${task.id} (${task.name}) with ${task.dependencies.length} dependencies`, 'TaskDecomposer', 'DEBUG');
                    }
                    return isValid;
                });

                // Check if all tasks have empty dependencies and create automatic dependency chain if needed
                const allDependenciesEmpty = subtasks.every(task => task.dependencies.length === 0);
                if (subtasks.length > 1 && allDependenciesEmpty) {
                    log('All tasks have empty dependencies, creating automatic sequential dependency chain', 'TaskDecomposer', 'WARN');
                    // Create sequential dependency chain
                    subtasks.forEach((task, index) => {
                        if (index > 0) {
                            task.dependencies = [subtasks[index - 1].id];
                        }
                    });
                } else if (subtasks.length === 1 && subtasks[0].dependencies.length === 0 && !subtasks[0].isLLMGenerated && !subtasks[0].isDefaultTask) {
                    log('Single task detected with no dependencies and not LLM-generated, checking if needs dependency chain expansion', 'TaskDecomposer', 'WARN');
                    const baseTask = subtasks[0];

                    // Only expand for build tasks if explicitly needed
                    if (baseTask.name.toLowerCase().includes('build') || baseTask.description.toLowerCase().includes('build') || baseTask.description.toLowerCase().includes('construct')) {
                        log('Building task detected, expanding to dependency chain', 'TaskDecomposer', 'INFO');
                        // Create tasks first
                        const collectTask = {
                            id: generateId('task_'),
                            name: 'CollectMaterials',
                            description: 'Gather necessary materials for building',
                            dependencies: [],
                            isLLMGenerated: false
                        };

                        const prepareTask = {
                            id: generateId('task_'),
                            name: 'PrepareFoundation',
                            description: 'Prepare the foundation for construction',
                            dependencies: [collectTask.id],
                            isLLMGenerated: false
                        };

                        const buildTask = {
                            id: generateId('task_'),
                            name: baseTask.name,
                            description: baseTask.description,
                            dependencies: [prepareTask.id],
                            isLLMGenerated: false
                        };

                        subtasks = [collectTask, prepareTask, buildTask];
                    }
                }

                if (subtasks.length === 0 && parsedJson.length > 0) {
                    log(`Filtered out all ${parsedJson.length} subtasks due to invalid structure`, 'TaskDecomposer', 'WARN');
                    // Create a default task if all were filtered out
                    subtasks = [{
                        id: generateId('task_'),
                        name: 'Default_Recovery_Task',
                        description: 'Default task created after filtering out all subtasks',
                        dependencies: [],
                        isDefaultTask: true
                    }];
                }
            } catch (error) {
                log(`Error during JSON parsing: ${error.message}`, 'TaskDecomposer', 'ERROR');
                log(`Raw response content: ${cleanedResponse.substring(0, 200)}...`, 'TaskDecomposer', 'DEBUG');
                // Fallback to default behavior in case of any parsing error
                if (globalTask && globalTask.name && globalTask.name.toLowerCase().includes('build')) {
                    // For building tasks, create a detailed dependency chain
                    const collectTask = {
                        id: generateId('task_'),
                        name: 'CollectMaterials',
                        description: 'Gather necessary materials for building',
                        dependencies: [],
                        isLLMGenerated: false
                    };

                    const prepareTask = {
                        id: generateId('task_'),
                        name: 'PrepareFoundation',
                        description: 'Prepare the foundation for construction',
                        dependencies: [collectTask.id],
                        isLLMGenerated: false
                    };

                    const buildTask = {
                        id: generateId('task_'),
                        name: globalTask.name,
                        description: globalTask.description || 'Build the structure',
                        dependencies: [prepareTask.id],
                        isLLMGenerated: false
                    };

                    subtasks = [collectTask, prepareTask, buildTask];
                } else {
                    // For other tasks, create a single default task
                    subtasks = [{
                        id: generateId('task_'),
                        name: globalTask?.name || 'Error_Recovery_Task',
                        description: scopeGoal || globalTask?.requirement || globalTask?.description || 'Retry the global task after decomposition parsing failed',
                        dependencies: [],
                        isDefaultTask: true
                    }];
                }
            }

            // Process generated subtasks
            let processedTasks = this._processSubtasks(subtasks, globalTask.id, phaseContext);

            // Add tasks to ID map
            log(`Processing ${processedTasks.length} tasks to add to taskIdMap`, 'TaskDecomposer', 'DEBUG');
            processedTasks.forEach(task => {
                if (!this.taskIdMap.has(task.id)) {
                    this.taskIdMap.set(task.id, task);
                    log(`Added task to taskIdMap: ${task.id} (name: ${task.name})`, 'TaskDecomposer', 'DEBUG');
                } else {
                    log(`Task already in taskIdMap: ${task.id}`, 'TaskDecomposer', 'DEBUG');
                }
            });
            // Debug: log taskIdMap size and full content
            log(`taskIdMap size after update: ${this.taskIdMap.size}`, 'TaskDecomposer', 'DEBUG');
            const allTaskIds = Array.from(this.taskIdMap.keys()).join(', ');
            log(`All task IDs in taskIdMap: ${allTaskIds}`, 'TaskDecomposer', 'DEBUG');

            // Update dependency graph with mapped dependencies
            this._updateDependencyGraph(processedTasks);

            log(`Task decomposition completed: ${processedTasks.length} subtasks generated`, 'TaskDecomposer', 'INFO');
            // Debug: log all generated tasks
            processedTasks.forEach(task => {
                log(`Generated task: ${task.id}, status: ${task.status}, dependencies: ${task.dependencies.join(', ')}`, 'TaskDecomposer', 'DEBUG');
            });

            return processedTasks;

        } catch (error) {
            log(`Error decomposing task: ${error.message}`, 'TaskDecomposer', 'ERROR');
            // Return default tasks with meaningful dependencies if possible
            let defaultTask = [];
            let processedTasks = [];
            if (globalTask && globalTask.name && globalTask.name.toLowerCase().includes('build')) {
                // For building tasks, create a simple dependency chain
                const collectTask = {
                    id: generateId('task_'),
                    name: 'CollectMaterials',
                    description: 'Gather necessary materials for building',
                    dependencies: [],
                    status: 'pending'
                };

                const prepareTask = {
                    id: generateId('task_'),
                    name: 'PrepareFoundation',
                    description: 'Prepare the foundation for construction',
                    dependencies: [collectTask.id],
                    status: 'pending'
                };

                const buildTask = {
                    id: generateId('task_'),
                    name: 'BuildStructure',
                    description: 'Build the main structure',
                    dependencies: [prepareTask.id],
                    status: 'pending'
                };

                defaultTask = [collectTask, prepareTask, buildTask];
            } else {
                // For other tasks, create a single default task
                defaultTask = [{
                    id: generateId('task_'),
                    name: globalTask?.name || 'Error_Recovery_Task',
                    description: globalTask?.requirement || globalTask?.description || `Retry the global task after decomposition error: ${error.message}`,
                    dependencies: [],
                    status: 'pending'
                }];
            }

            // Only process if processedTasks exists
            if (processedTasks && processedTasks.length) {
                processedTasks.forEach(task => {
                    if (this.taskIdMap.has(task.id)) {
                        this.taskIdMap.delete(task.id);
                        log(`Removed partially added task from taskIdMap: ${task.id}`, 'TaskDecomposer', 'DEBUG');
                    }
                });
            }

            // Add default tasks to ID map
            defaultTask.forEach(task => {
                this.taskIdMap.set(task.id, task);
                log(`Added default task to taskIdMap: ${task.id} (name: ${task.name})`, 'TaskDecomposer', 'DEBUG');
            });

            this._updateDependencyGraph(defaultTask);
            return defaultTask;
        }
    }


    /**
     * Process subtask list
     * @private
     * @param {Array} subtasks - original subtask list
     * @param {string} parentId - parent task ID
     * @param {Object|null} phaseContext - dynamic phase metadata
     * @returns {Array} processed subtask list
     */
    _processSubtasks(subtasks, parentId, phaseContext = null) {
        // First pass: generate all tasks with IDs and map original IDs
        const idMap = new Map();
        const descriptionToIdMap = new Map();
        const processedTasks = subtasks.map(task => {
            // Ensure task is a valid object
            if (!task || typeof task !== 'object') {
                const newId = generateId('task_');
                log(`Invalid task object detected, generating new ID: ${newId}`, 'TaskDecomposer', 'WARN');
                return {
                    id: newId,
                    parentId: parentId,
                    name: `Invalid_Task_${newId}`,
                    description: 'Task created from invalid task object',
                    dependencies: [],
                    status: 'pending',
                    priority: 0,
                    estimatedDuration: 0,
                    phaseId: phaseContext?.phaseId || null,
                    phaseName: phaseContext?.name || null,
                    phaseIndex: phaseContext?.phaseIndex ?? null,
                    created: Date.now()
                };
            }

            const newId = task.id && typeof task.id === 'string' && task.id.trim() !== '' ? task.id : generateId('task_');
            idMap.set(task.id, newId);

            // Get the actual task description (supporting both 'description' and 'task' fields)
            const taskDescription = task.description || task.task || '';

            // If task has a description, map it to the task ID for dependency resolution
            if (taskDescription && typeof taskDescription === 'string' && taskDescription.trim() !== '') {
                descriptionToIdMap.set(taskDescription.trim().toLowerCase(), newId);
            }

            return {
                id: newId,
                parentId: parentId,
                name: task.name || `Unnamed_Task_${newId}`, // Ensure name exists
                // Use a more meaningful default description, incorporating task name
                description: taskDescription ||
                    (task.name ? `Execute ${task.name} task` : 'Complete assigned task'), // Ensure meaningful description exists
                dependencies: task.dependencies || [],
                preferredAgentId: this._normalizePreferredAgentId(task.preferredAgentId),
                assignmentHint: this._normalizeAssignmentHint(task.assignmentHint),
                status: 'pending',
                priority: this._calculateTaskPriority(task),
                estimatedDuration: this._estimateTaskDuration(task),
                phaseId: phaseContext?.phaseId || task.phaseId || null,
                phaseName: phaseContext?.name || task.phaseName || null,
                phaseIndex: phaseContext?.phaseIndex ?? task.phaseIndex ?? null,
                created: Date.now()
            };
        });

        // Second pass: update dependencies with mapped IDs or description matching
        const processedTasksWithMappedDeps = processedTasks.map(task => ({
            ...task,
            dependencies: task.dependencies.map(dep => {
                if (idMap.has(dep)) {
                    return idMap.get(dep);
                }
                return this._mapDependencyByDescription(dep, descriptionToIdMap);
            }).filter(depId => depId !== parentId)
        }));

        // Collect all valid task IDs
        const validTaskIds = new Set(processedTasksWithMappedDeps.map(t => t.id));

        // Final pass: filter invalid dependencies and ensure correct structure
        const finalTasks = processedTasksWithMappedDeps.map(task => {
            const validDependencies = task.dependencies.filter(depId => {
                const isValid = validTaskIds.has(depId);
                if (!isValid) {
                    log(`Invalid dependency ${depId} for task ${task.id}`, 'TaskDecomposer', 'WARN');
                }
                return isValid;
            });

            return {
                ...task,
                dependencies: validDependencies
            };
        });

        // Ensure there's at least one task with no dependencies to prevent deadlock
        const hasIndependentTask = finalTasks.some(task => task.dependencies.length === 0);
        if (!hasIndependentTask && finalTasks.length > 0) {
            // Check if we have a dependency chain that forms a cycle
            const cycle = this.hasCircularDependencies(finalTasks);
            if (cycle) {
                log(`Circular dependency detected: ${cycle.join(' -> ')}`, 'TaskDecomposer', 'ERROR');
                // Try to break the cycle by making the first task in the cycle independent
                const firstTaskInCycle = finalTasks.find(task => task.id === cycle[0]);
                if (firstTaskInCycle) {
                    firstTaskInCycle.dependencies = [];
                    log(`Broke circular dependency by making task ${firstTaskInCycle.id} independent`, 'TaskDecomposer', 'WARN');
                }
            } else {
                // No cycle detected, but no independent tasks either - this should not happen in a valid DAG
                // Make the first task independent to prevent deadlock
                finalTasks[0] = { ...finalTasks[0], dependencies: [] };
                log('No independent tasks detected in valid DAG - modified first task to have no dependencies', 'TaskDecomposer', 'WARN');
                // Log all task dependencies for debugging
                finalTasks.forEach(task => {
                    log(`Task ${task.id} dependencies: ${JSON.stringify(task.dependencies)}`, 'TaskDecomposer', 'DEBUG');
                });
            }
        }

        // For debugging: log final tasks with dependencies
        finalTasks.forEach(task => {
            log(`Final task: ${task.id}, status: ${task.status}, preferredAgentId: ${task.preferredAgentId || 'none'}, assignmentHint: ${task.assignmentHint || 'none'}, description: ${task.description}, dependencies: ${JSON.stringify(task.dependencies)}`, 'TaskDecomposer', 'DEBUG');
        });

        return finalTasks;
    }


    /**
     * Get executable tasks based on completed status
     * @returns {Array} Tasks with all dependencies met
     */
    getExecutableTasksByStatus() {
        return Array.from(this.dependencyGraph.entries())
            .filter(([taskId, dependencies]) => {
                // Check if all dependencies are completed
                const allDependenciesCompleted = dependencies.every(depId =>
                    this.completedTasks.has(depId)
                );
                // Task itself should not be completed
                return allDependenciesCompleted && !this.completedTasks.has(taskId);
            })
            .map(([taskId]) => taskId);
    }

    /**
     * Update task dependency graph
     * @private
     * @param {Array} tasks - task list
     */
    _updateDependencyGraph(processedTasksWithMappedDeps) {
        processedTasksWithMappedDeps.forEach(task => {
            const dependencies = new Set(task.dependencies);
            this.dependencyGraph.set(task.id, dependencies);
        });
    }

    /**
     * Get executable tasks
     * @param {Array} tasks - task list
     * @returns {Array} executable task list
     */
    getExecutableTasks(tasks) {
        // For debugging: log tasks being checked
        const tasksToCheck = tasks || [];
        log(`Checking executable tasks for ${tasksToCheck.length} tasks`, 'TaskDecomposer', 'DEBUG');
        log(`[GetExecutable] taskIdMap size: ${this.taskIdMap.size}, completedTasks size: ${this.completedTasks.size}`, 'TaskDecomposer', 'DEBUG');

        // If no tasks provided, use all tasks from taskIdMap
        const tasksToProcess = tasksToCheck.length > 0 ? tasksToCheck : Array.from(this.taskIdMap.values());
        const currentTasks = tasksToProcess.map(task => this.taskIdMap.get(task.id) || task);

        log(`Actually processing ${currentTasks.length} tasks`, 'TaskDecomposer', 'DEBUG');

        const executableTasks = currentTasks.filter(task => {
            // Check task status
            if (task.status !== 'pending') {
                log(`Task ${task.id} not executable: status is ${task.status}`, 'TaskDecomposer', 'DEBUG');
                return false;
            }

            // Get dependencies from the graph
            const dependencies = this.dependencyGraph.get(task.id) || new Set();
            log(`Task ${task.id} dependencies: ${Array.from(dependencies).join(', ')}`, 'TaskDecomposer', 'DEBUG');

            if (dependencies.size === 0) {
                log(`Task ${task.id} is executable: no dependencies`, 'TaskDecomposer', 'DEBUG');
                return true;
            }

            const allDependenciesCompleted = Array.from(dependencies).every(depId => {
                // Look for dependency in taskIdMap
                const depTask = this.taskIdMap.get(depId);

                const isCompleted = depTask && depTask.status === 'completed';
                const isFailed = depTask && depTask.status === 'failed';

                if (isFailed) {
                    log(`Task ${task.id} not executable: dependency ${depId} has failed`, 'TaskDecomposer', 'DEBUG');
                    return false;
                }

                if (!isCompleted) {
                    log(`Task ${task.id} not executable: dependency ${depId} is not completed (status: ${depTask ? depTask.status : 'not found'})`, 'TaskDecomposer', 'DEBUG');
                }
                return isCompleted;
            });

            if (allDependenciesCompleted) {
                log(`Task ${task.id} is executable: all dependencies completed`, 'TaskDecomposer', 'DEBUG');
            }

            return allDependenciesCompleted;
        });

        if (executableTasks.length === 0 && currentTasks.length > 0) {
            log(`No executable tasks found. Checking for potential dependency issues...`, 'TaskDecomposer', 'DEBUG');
            // Check if any task has no dependencies but is not marked as pending or in_progress
            // Exclude tasks that are completed or have been marked as failed
            const stuckTasks = currentTasks.filter(task => {
                const deps = this.dependencyGraph.get(task.id) || new Set();
                // Only reset status for tasks that are not pending, in_progress, failed, or completed
                return deps.size === 0 &&
                    task.status !== 'pending' &&
                    task.status !== 'in_progress' &&
                    task.status !== 'failed' &&
                    task.status !== 'completed';
            });
            if (stuckTasks.length > 0) {
                log(`Found ${stuckTasks.length} tasks with no dependencies but not in active state: ${stuckTasks.map(t => t.id).join(', ')}`, 'TaskDecomposer', 'WARN');
                // Try to fix by setting them to pending only if they haven't been processed as failed
                stuckTasks.forEach(task => {
                    this.updateTaskStatus(task.id, 'pending');
                    log(`Updated task ${task.id} status to pending`, 'TaskDecomposer', 'INFO');
                });
                // Recalculate executable tasks
                return this.getExecutableTasks();
            }
            // Additional check: print all task statuses
            currentTasks.forEach(task => {
                const deps = this.dependencyGraph.get(task.id) || new Set();
                log(`Task ${task.id}: status=${task.status}, dependencies=${Array.from(deps).join(', ')}`, 'TaskDecomposer', 'DEBUG');
            });
        } else if (executableTasks.length === 0 && currentTasks.length === 0) {
            log(`No executable tasks found: no tasks available`, 'TaskDecomposer', 'WARN');
        }

        log(`Returning ${executableTasks.length} executable tasks`, 'TaskDecomposer', 'DEBUG');
        return executableTasks;
    }

    /**
     * Calculate task priority
     * @private
     * @param {Object} task - task object
     * @returns {number} priority score
     */
    _calculateTaskPriority(task) {
        let priority = 1;

        // Adjust priority based on number of dependencies
        if (task.dependencies) {
            priority += task.dependencies.length * 0.1;
        }

        // Adjust priority based on keywords in task name
        const urgentKeywords = ['urgent', 'critical', 'immediate', 'emergency'];
        const normalKeywords = ['normal', 'regular', 'standard'];
        const lowKeywords = ['optional', 'later', 'when-possible'];

        const taskNameLower = (task.name || '').toLowerCase();

        if (urgentKeywords.some(keyword => taskNameLower.includes(keyword))) {
            priority += 2;
        } else if (normalKeywords.some(keyword => taskNameLower.includes(keyword))) {
            priority += 1;
        } else if (lowKeywords.some(keyword => taskNameLower.includes(keyword))) {
            priority += 0.5;
        }

        return Math.min(Math.max(priority, 0), 5);
    }

    /**
     * Estimate task duration
     * @private
     * @param {Object} task - task object
     * @returns {number} estimated duration (milliseconds)
     */
    _estimateTaskDuration(task) {
        // Base time: 30 seconds
        let duration = 30000;

        // Adjust time based on task description
        const description = (task.description || '').toLowerCase();

        // Complex task keywords
        const complexKeywords = ['build', 'craft', 'mine', 'collect'];
        // Simple task keywords
        const simpleKeywords = ['move', 'check', 'observe'];

        // Adjust time based on keywords
        if (complexKeywords.some(keyword => description.includes(keyword))) {
            duration *= 2;
        } else if (simpleKeywords.some(keyword => description.includes(keyword))) {
            duration *= 0.5;
        }

        // Consider number of dependencies
        if (task.dependencies) {
            duration += task.dependencies.length * 5000;
        }

        return duration;
    }

    /**
     * Update task status
     * @param {string} taskId - taskID
     * @param {string} status - new status
     * @param {Object} result - task result
     */
    updateTaskStatus(taskId, status, result = null) {
        // Update task in taskIdMap
        if (this.taskIdMap.has(taskId)) {
            const task = this.taskIdMap.get(taskId);
            this.taskIdMap.set(taskId, {
                ...task,
                status,
                result,
                completedAt: status === 'completed' ? Date.now() : null
            });
            log(`Task ${taskId} status updated to ${status}`, 'TaskDecomposer', 'DEBUG');
        } else {
            log(`Task ${taskId} not found in taskIdMap, cannot update status`, 'TaskDecomposer', 'WARN');
        }
    }

    /**
     * Get all dependencies of a task
     * @param {string} taskId - taskID
     * @returns {Set} Set of dependent task IDs
     */
    getTaskDependencies(taskId) {
        const dependencies = new Set();
        const queue = [taskId];

        while (queue.length > 0) {
            const currentId = queue.shift();
            const currentDeps = this.dependencyGraph.get(currentId);

            if (currentDeps) {
                for (const depId of currentDeps) {
                    if (!dependencies.has(depId)) {
                        dependencies.add(depId);
                        queue.push(depId);
                    }
                }
            }
        }
        return dependencies;
    }

    /**
     * Check for circular dependencies
     * @param {Array} tasks - task list
     * @returns {boolean} whether circular dependencies exist
     */
    hasCircularDependencies(tasks) {
        const visited = new Set();
        const recursionStack = new Set();
        const cyclePath = [];

        const hasCycle = (taskId) => {
            if (!this.dependencyGraph.has(taskId)) {
                return null;
            }

            if (recursionStack.has(taskId)) {
                // Found cycle, return the path
                const index = cyclePath.indexOf(taskId);
                return index !== -1 ? cyclePath.slice(index) : [taskId];
            }

            if (visited.has(taskId)) {
                return null;
            }

            visited.add(taskId);
            recursionStack.add(taskId);
            cyclePath.push(taskId);

            const dependencies = this.dependencyGraph.get(taskId);
            for (const depId of dependencies) {
                const cycle = hasCycle(depId);
                if (cycle) return cycle;
            }

            recursionStack.delete(taskId);
            cyclePath.pop();
            return null;
        };

        for (const task of tasks) {
            const cycle = hasCycle(task.id);
            if (cycle) return cycle;
        }

        return null;
    }

    /**
     * Build task dependency graph
     * @param {Array} tasks - task list
     * @returns {Map} - task dependency graph
     */
    async buildDAG(tasks) {
        try {
            log(`Building dependency graph for ${tasks.length} tasks`, 'TaskDecomposer', 'INFO');

            // Clear existing dependency graph
            this.dependencyGraph.clear();

            // Create task mapping for easy lookup
            const taskMap = new Map();
            for (const task of tasks) {
                taskMap.set(task.id, task);
            }

            // Build dependency graph
            for (const task of tasks) {
                // Filter out non-existent task dependencies
                const validDependencies = (task.dependencies || []).filter(depId => taskMap.has(depId));
                const invalidDependencies = (task.dependencies || []).filter(depId => !taskMap.has(depId));

                if (invalidDependencies.length > 0) {
                    log(`Removed invalid dependencies for task ${task.id}: ${invalidDependencies.join(', ')}`, 'TaskDecomposer', 'WARN');
                }

                const dependencies = new Set(validDependencies);
                this.dependencyGraph.set(task.id, dependencies);
            }

            // Check for circular dependencies
            const cyclePath = this.hasCircularDependencies(tasks);
            if (cyclePath) {
                log(`Circular dependency detected: ${cyclePath.join(' -> ')}`, 'TaskDecomposer', 'WARNING');

                // Attempt to fix by removing the last dependency in the cycle
                if (cyclePath.length >= 2) {
                    const [prevTaskId, lastTaskId] = [cyclePath[cyclePath.length - 2], cyclePath[cyclePath.length - 1]];
                    const dependencies = this.dependencyGraph.get(prevTaskId);

                    if (dependencies && dependencies.has(lastTaskId)) {
                        dependencies.delete(lastTaskId);
                        log(`Removed dependency ${lastTaskId} from ${prevTaskId} to break cycle`, 'TaskDecomposer', 'WARNING');

                        // Verify fix
                        if (!this.hasCircularDependencies(tasks)) {
                            log('Successfully resolved circular dependency', 'TaskDecomposer', 'INFO');
                        } else {
                            log('Failed to resolve circular dependency after fix attempt', 'TaskDecomposer', 'ERROR');
                            // As a last resort, attempt to make the first task in the cycle an independent task
                            const firstTaskId = cyclePath[0];
                            this.dependencyGraph.set(firstTaskId, new Set());
                            log(`Set task ${firstTaskId} as independent to break cycle`, 'TaskDecomposer', 'WARNING');
                        }
                    }
                } else {
                    log('Cannot resolve circular dependency with single node cycle', 'TaskDecomposer', 'ERROR');
                    return null;
                }
            }

            // Ensure at least one independent task exists
            const hasIndependentTask = Array.from(this.dependencyGraph.entries()).some(([taskId, deps]) => deps.size === 0);
            if (!hasIndependentTask && tasks.length > 0) {
                // Make the first task independent
                const firstTaskId = tasks[0].id;
                this.dependencyGraph.set(firstTaskId, new Set());
                log(`No independent tasks detected - modified task ${firstTaskId} to have no dependencies`, 'TaskDecomposer', 'WARN');
            }

            log('Dependency graph built successfully', 'TaskDecomposer', 'INFO');
            return this.dependencyGraph;
        } catch (error) {
            log(`Error building DAG: ${error.message}`, 'TaskDecomposer', 'ERROR');
            return null;
        }
    }

    /**
     * Get the predecessor tasks of a given task
     * @param {string} taskId - taskID
     * @returns {Array} predecessor task ID list
     */
    getPredecessors(taskId) {
        if (!this.dependencyGraph.has(taskId)) {
            return [];
        }
        // return predecessor
        return Array.from(this.dependencyGraph.get(taskId));
    }

    /**
     * clean up the Task Decomposer resources
     * @returns {void}
     */
    cleanup() {
        log('Cleaning up Task Decomposer resources', 'TaskDecomposer', 'INFO');
        this._advancementCache.clear();
        this.dependencyGraph.clear();
        log('Task Decomposer cleanup completed', 'TaskDecomposer', 'INFO');
    }


    /**
     * Decompose a global task using a list of benchmark advancements as preferred subgoals.
     *
     * If advancements are provided, the LLM will try to (1) map the task into 1..N advancements,
     * then (2) generate executable subtasks, each linked to an advancement when applicable.
     *
     * If no advancements are provided, this falls back to {@link decomposeTask}.
     *
     * @param {Object} globalTask
     * @param {Object} environmentState
     * @param {Object} agentState
     * @param {Array<Object>} advancements - fetched advancement definitions from API
     * @returns {Array}
     */
    async decomposeTaskWithAdvancements(globalTask, environmentState, agentState, advancements = [], options = {}) {
        if (!advancements || advancements.length === 0) {
            return await this.decomposeTask(globalTask, environmentState, agentState, options);
        }

        try {
            log(
                `Decomposing task with advancement guidance: ${globalTask?.name || 'Unnamed_Task'} (candidates=${advancements.length})`,
                'TaskDecomposer',
                'INFO'
            );
            const teamState = this._buildTeamPlanningSnapshot(agentState);
            const teamResources = this._buildTeamResourceSnapshot(teamState);
            const phaseContext = options.phaseContext || globalTask.currentPhaseContext || globalTask.phaseContext || null;
            const phaseProgress = options.phaseProgress || globalTask.phaseProgress || null;
            const phaseSection = phaseContext ? `
                ## Dynamic Phase Scope
                This is DYNAMIC mode with phase-based leadership.
                Decompose ONLY the elected current phase, not the whole global task.
                ${JSON.stringify({
                    phase: phaseContext,
                    progress: phaseProgress
                })}
            ` : '';
            const phaseConstraints = phaseContext ? `
                - This DAG must stop at the phase exit condition and must not include later phases.
                - Validate prerequisites before acting on the phase vote. If the vote skips a required tool/material/preparation step, include the prerequisite work needed for this phase before the later action.
                - Use completed phase history, team inventories, and current progress to avoid repeated work.
                - A new election will handle later phases if the global task remains incomplete.
                - Resource coordinates and inventory facts are shared context for assigning executors; they do not mean the coordinate holder must perform or lead every subtask.
                - For iron-equipment tasks: iron_ore needs an appropriate pickaxe, raw_iron must be smelted into iron_ingot with fuel in a furnace, and final armor crafting belongs in a later phase unless this is the final elected phase.
            ` : '';

            const prompt = `You are a Minecraft multi-agent leader.

                # CRITICAL GOAL
                Produce subtasks that are DIRECTLY EXECUTABLE by this minecraft-ai framework.

                ## Available Commands / Actions (MUST USE)
                Below is the exact list of commands supported by the framework, including required parameters and types.
                You MUST plan using ONLY these commands when you need the agent to act.
                When a subtask requires an in-game action, include a concrete command call with ALL required arguments.

                $COMMAND_DOCS

                ## Goal
                Decompose the Global Task into an executable subtask plan.
                Prefer mapping to the provided Benchmark Advancements as measurable milestones.
                If an advancement does not fit, you may set advancement=null.

                ## Global Task
                ${JSON.stringify(globalTask)}
                ${phaseSection}

                ## Environment State
                ${JSON.stringify(environmentState)}

                ## Team Agent States
                ${JSON.stringify(teamState)}

                ## Team Resource Totals
                ${JSON.stringify(teamResources)}

                ## Benchmark Advancements (candidates)
                Each item includes {"slug","name","actual","level"...}
                ${JSON.stringify(advancements)}

                ### STRICT OUTPUT FORMAT
                Return ONLY a JSON array inside triple backticks (no language label).
                Each element MUST be an object with fields:
                - "id": string
                - "name": string
                - "description": string
                - "dependencies": string[]
                - "advancement": string|null
                - "difficultyLevel": string
                - optional "preferredAgentId": string|null
                - optional "assignmentHint": string

                ### SUBTASK EXECUTABILITY REQUIREMENTS (MOST IMPORTANT)
                - Each subtask description MUST end with an explicit single command invocation the agent can run.
                - If the command inside "description" contains string arguments, escape them as \\"stone\\" so the JSON remains valid.
                - Use ONLY ONE command per subtask.
                - DO NOT omit required command arguments.

                ### CONSTRAINTS
                - Create 3-8+ subtasks depending on complexity.
                - advancement must be either null or one of the provided advancement slugs.
                - difficultyLevel must be one of: "L1","L2","L3","L4","L5","L6"
                - Prefer the difficulty level of the linked advancement when advancement is not null.
                - If advancement is null, estimate the closest approximate difficulty level for the subtask.
                - dependencies must form a DAG.
                - Before creating any collection or crafting subtask, first check Team Resource Totals and per-agent inventory.
                - Use each agent's sharedInfo for known coordinates, nearby resources, and reusable task facts.
                - Reuse resources already held by any agent before creating new collection tasks.
                - Do NOT create duplicate gathering subtasks for materials already sufficiently available in the team.
                - For plain team resource collection goals, success means the TEAM collectively has enough items; do NOT add consolidation, delivery, give, or transfer subtasks unless the global task explicitly asks to deliver items to a specific agent/place.
                - Use !givePlayer only when item delivery is explicitly required by the task. Do NOT invent unsupported commands such as !transferItems.
                - If one agent is clearly the best fit, set "preferredAgentId" and include a short factual "assignmentHint".
                - Keep "assignmentHint" under 20 words.
                - Do not assign all subtasks to the leader by default; choose executors from sharedInfo, inventory, position, and task fit.
                - Never plan a mining/crafting/smelting command before its required tool, material, station, or fuel prerequisite is satisfied by inventory/progress or by an earlier dependency.
                ${phaseConstraints}

                ### EXAMPLE
                \`\`\`[
                {"id":"task_1","name":"MineStone","description":"Mine 10 stone blocks nearby to obtain cobblestone. !collectBlocks(\\"stone\\", 10)","dependencies":[],"advancement":"story/mine_stone","difficultyLevel":"L1","preferredAgentId":"2","assignmentHint":"Agent 2 already holds the pickaxe"},
                {"id":"task_2","name":"FindCoal","description":"Search for coal_ore within 64 blocks and approach it. !searchForBlock(\\"coal_ore\\", 64)","dependencies":["task_1"],"advancement":null,"difficultyLevel":"L2"}
                ]\`\`\`

                Return your answer now:`;

            const response = await this.prompter.chat_model.sendRequest([], prompt);
            log(`LLM raw response (adv-guided): ${response}`, 'TaskDecomposer', 'DEBUG');

            // Parse JSON array from triple backticks
            const backtickRegex = /```([\s\S]*?)```/;
            const match = backtickRegex.exec(response || '');
            let jsonContent = match?.[1]?.trim();
            if (!jsonContent) {
                log('Adv-guided decomposition: missing triple-backtick JSON, falling back to normal decomposition', 'TaskDecomposer', 'WARN');
                return await this.decomposeTask(globalTask, environmentState, agentState, options);
            }
            if (jsonContent.toLowerCase().startsWith('json')) {
                jsonContent = jsonContent.substring(4).trim();
            }

            let parsed;
            try {
                parsed = JSON.parse(jsonContent);
            } catch (e) {
                log(`Adv-guided decomposition JSON parse failed: ${e.message}, falling back`, 'TaskDecomposer', 'WARN');
                return await this.decomposeTask(globalTask, environmentState, agentState, options);
            }

            if (!Array.isArray(parsed) || parsed.length === 0) {
                log('Adv-guided decomposition returned empty/non-array, falling back', 'TaskDecomposer', 'WARN');
                return await this.decomposeTask(globalTask, environmentState, agentState, options);
            }

            const allowed = new Set(advancements.map(a => a?.slug).filter(Boolean));
            const advancementLevels = new Map(
                advancements
                    .filter(a => a?.slug)
                    .map(a => [a.slug, String(a.level || '').toUpperCase()])
            );

            const subtasks = parsed.map((t, idx) => {
                const id = t?.id && typeof t.id === 'string' && t.id.trim() !== '' ? t.id : generateId('task_');
                const advancement = Object.prototype.hasOwnProperty.call(t || {}, 'advancement') ? t.advancement : null;
                const normalizedAdvancement =
                    advancement === null
                        ? null
                        : typeof advancement === 'string' && allowed.has(advancement)
                            ? advancement
                            : null;
                const requestedDifficulty = typeof t?.difficultyLevel === 'string' ? t.difficultyLevel.trim().toUpperCase() : '';
                const inferredDifficulty = normalizedAdvancement && advancementLevels.has(normalizedAdvancement)
                    ? advancementLevels.get(normalizedAdvancement)
                    : null;
                const difficultyLevel = ['L1', 'L2', 'L3', 'L4', 'L5', 'L6'].includes(requestedDifficulty)
                    ? requestedDifficulty
                    : ['L1', 'L2', 'L3', 'L4', 'L5', 'L6'].includes(inferredDifficulty)
                        ? inferredDifficulty
                        : 'L2';

                return {
                    id,
                    name: t?.name && typeof t.name === 'string' && t.name.trim() !== '' ? t.name : `Subtask_${idx + 1}`,
                    description: t?.description && typeof t.description === 'string' && t.description.trim() !== '' ? t.description : 'Complete assigned task',
                    dependencies: Array.isArray(t?.dependencies) ? t.dependencies : [],
                    status: 'pending',
                    advancement: normalizedAdvancement,
                    difficultyLevel,
                    preferredAgentId: this._normalizePreferredAgentId(t?.preferredAgentId),
                    assignmentHint: this._normalizeAssignmentHint(t?.assignmentHint),
                    phaseId: phaseContext?.phaseId || null,
                    phaseName: phaseContext?.name || null,
                    phaseIndex: phaseContext?.phaseIndex ?? null
                };
            });

            // Register tasks and dependency graph
            for (const task of subtasks) {
                this.taskIdMap.set(task.id, task);
            }
            this._updateDependencyGraph(subtasks);

            return subtasks;
        } catch (error) {
            log(`Error in decomposeTaskWithAdvancements: ${error.message}. Falling back to normal decomposition`, 'TaskDecomposer', 'ERROR');
            return await this.decomposeTask(globalTask, environmentState, agentState, options);
        }
    }
}

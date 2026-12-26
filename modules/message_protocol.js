/**
 * Flexible Message Protocol for Collaboration
 *
 * Supports:
 * - Message fragmentation for long messages
 * - Configurable protocol definitions
 * - Compression for efficiency
 * - Reliable message routing
 */

import { log } from './utils.js';
import fs from 'fs/promises';
import { readFileSync } from 'fs';

export class MessageProtocol {
    constructor(stateManager, configPath = 'src/plugins/Collaboration/protocol_config.json') {
        this.stateManager = stateManager;
        this.config = null;
        this.messageFragments = new Map(); // Map<messageId, fragments>
        this.agentId = null;
        this.agentName = null;
        this.configPath = configPath;
        // Load config synchronously so runtime starts with protocol_config.json as the source of truth.
        this.loadConfigSync(configPath);
    }

    /**
     * Load protocol configuration synchronously
     */
    loadConfigSync(configPath = this.configPath) {
        try {
            const configData = readFileSync(configPath, 'utf8');
            this.config = this._mergeWithDefaultConfig(JSON.parse(configData));
            log(`Message protocol configuration loaded from ${configPath}`, 'MessageProtocol', 'INFO');
        } catch (error) {
            log(`Failed to load config from ${configPath}, using defaults: ${error.message}`, 'MessageProtocol', 'WARN');
            this.config = this.getDefaultConfig();
        }
    }

    /**
     * Load protocol configuration
     */
    async loadConfig(configPath = this.configPath) {
        try {
            const configData = await fs.readFile(configPath, 'utf8');
            this.config = this._mergeWithDefaultConfig(JSON.parse(configData));
            log(`Message protocol configuration loaded from ${configPath}`, 'MessageProtocol', 'INFO');
        } catch (error) {
            log(`Failed to load config from ${configPath}, using defaults: ${error.message}`, 'MessageProtocol', 'WARN');
            this.config = this.getDefaultConfig();
        }
    }

    /**
     * Get default configuration
     */
    getDefaultConfig() {
        return {
            version: '1.0',
            maxMessageLength: 256,
            messageTypes: {
                election: {
                    prefix: '[ElectionBroadcast]',
                    types: ['ec', 'es', 'er', 'lh', 'sq', 'sr', 'c', 'vote_cast', 'state_request', 'state_response', 'leader_step_down'],
                    priority: 'high',
                    compression: true
                },
                task: {
                    prefix: '[TaskAssignment]',
                    types: ['ta', 'tc', 'tf', 'tp', 'tr', 'tsh', 'td', 'pp'],
                    priority: 'high',
                    compression: true,
                    fragmentation: true
                },
                baseline: {
                    prefix: '[BaselineTask]',
                    types: ['bs', 'bc', 'bf', 'bp'],
                    priority: 'high',
                    compression: true,
                    fragmentation: true
                }
            },
            compression: {
                enabled: true,
                threshold: 128
            },
            fragmentation: {
                enabled: true,
                maxFragments: 20,
                fragmentSize: 140,
                reassemblyTimeout: 30000
            }
        };
    }

    _mergeWithDefaultConfig(config = {}) {
        const defaults = this.getDefaultConfig();
        return {
            ...defaults,
            ...config,
            messageTypes: {
                ...defaults.messageTypes,
                ...(config.messageTypes || {})
            },
            compression: {
                ...defaults.compression,
                ...(config.compression || {})
            },
            fragmentation: {
                ...defaults.fragmentation,
                ...(config.fragmentation || {})
            }
        };
    }

    /**
     * Send a message with automatic handling of fragmentation and compression
     */
    sendMessage(type, category, data, target = null) {
        try {
            const messageCategory = this.config.messageTypes[category];
            log(`Looking for category ${category}, found: ${JSON.stringify(messageCategory)}`, 'MessageProtocol', 'DEBUG');
            if (!messageCategory) {
                throw new Error(`Unknown message category: ${category}`);
            }

            const message = {
                t: type,
                v: this.config.version,
                ts: Date.now()
            };

            // Add target if specified
            if (target) {
                message.to = target;
            }

            // Add sender information if available
            if (this.agentId) {
                message.f = this.agentId;
                if (this.agentName) {
                    message.fn = this.agentName;
                }
                log(`Message signed with agentId: ${this.agentId}`, 'MessageProtocol', 'DEBUG');
            } else {
                log('Warning: No agentId set for message', 'MessageProtocol', 'WARN');
            }

            // Add data
            message.d = data;

            // Convert to JSON string and evaluate the full outgoing message length,
            // including the category prefix that Minecraft chat will actually carry.
            const jsonString = JSON.stringify(message, null, 0);
            const finalMessage = messageCategory.prefix + jsonString;

            // Log the message before broadcasting
            log(`Sending message: ${jsonString.substring(0, 100)}...`, 'MessageProtocol', 'DEBUG');

            // Base64 is not real compression here, so use fragmentation whenever the
            // actual outgoing message would exceed the chat safety limit.
            if (finalMessage.length > this.config.maxMessageLength) {
                log(`Message too long (${finalMessage.length} chars with prefix), fragmenting`, 'MessageProtocol', 'DEBUG');
                return this.sendFragmentedMessage(message, category);
            }

            if (this.dataLogger?.isActive) {
                this.dataLogger.logMessageSend({
                    category,
                    type,
                    from: this.agentId || null,
                    to: target,
                    size: finalMessage.length,
                    fragmented: false
                });
            }
            this.broadcastMessage(finalMessage, category);

            return finalMessage;
        } catch (error) {
            log(`Error sending message: ${error.message}`, 'MessageProtocol', 'ERROR');
            throw error;
        }
    }

    /**
     * Send a fragmented message
     */
    sendFragmentedMessage(message, category) {
        const messageCategory = this.config.messageTypes[category];
        const jsonString = JSON.stringify(message, null, 0);
        const encodedPayload = this.compress(jsonString);
        const fragmentSize = this.config.fragmentation.fragmentSize;
        const totalFragments = Math.ceil(encodedPayload.length / fragmentSize);
        const messageId = this.generateMessageId();

        log(`Sending fragmented message: ${totalFragments} fragments`, 'MessageProtocol', 'INFO');

        // Store fragment metadata
        this.messageFragments.set(messageId, {
            totalFragments,
            receivedFragments: new Set(),
            fragments: new Map(),
            category,
            timestamp: Date.now()
        });

        // Send fragments
        for (let i = 0; i < totalFragments; i++) {
            const fragment = {
                f: messageId, // fragment ID
                fi: i, // fragment index
                ft: totalFragments, // total fragments
                d: encodedPayload.substr(i * fragmentSize, fragmentSize),
                c: true,
                ts: Date.now()
            };

            const fragmentJson = JSON.stringify(fragment, null, 0);
            const fragmentMessage = messageCategory.prefix + fragmentJson;
            if (this.dataLogger?.isActive) {
                this.dataLogger.logMessageSend({
                    category,
                    type: message.t,
                    from: this.agentId || null,
                    to: message.to || null,
                    size: fragmentMessage.length,
                    fragmented: true,
                    fragmentIndex: i,
                    fragmentCount: totalFragments,
                    messageId
                });
            }
            this.broadcastMessage(fragmentMessage, category);
        }

        return messageId; // Return ID for tracking
    }

    /**
     * Receive and process a message
     */
    async receiveMessage(rawMessage, username) {
        try {
            // Ensure rawMessage is a string
            if (typeof rawMessage !== 'string') {
                log(`Message is not a string: ${typeof rawMessage}`, 'MessageProtocol', 'WARN');
                return null; // Not a protocol message
            }

            log(`MessageProtocol.receiveMessage called with username: ${username}`, 'MessageProtocol', 'DEBUG');

            // Extract category from prefix
            const category = this.extractCategory(rawMessage);
            if (!category) {
                // This is not a protocol message, ignore it
                log(`Not a protocol message: ${rawMessage.substring(0, 50)}...`, 'MessageProtocol', 'DEBUG');
                return null;
            }

            const messageCategory = this.config.messageTypes[category];
            const content = rawMessage.replace(messageCategory.prefix, '');

            // Parse the message
            let parsed;
            try {
                parsed = JSON.parse(content);
            } catch (error) {
                // Incomplete/truncated protocol messages can appear in chat; drop them quietly after one warning.
                log(`Failed to parse protocol message: ${error.message}`, 'MessageProtocol', 'WARN');
                if (this.dataLogger?.isActive) {
                    this.dataLogger.logMessageReceive({
                        category,
                        type: 'parse_error',
                        from: username,
                        parseSuccess: false,
                        isNoise: false,
                        size: rawMessage.length
                    });
                }
                return null;
            }

            // Handle fragmented messages
            if (parsed.f && parsed.fi !== undefined) {
                return this.handleFragment(parsed, category);
            }

            // Handle regular messages
            const result = {
                category,
                type: parsed.t,
                data: parsed.d,
                from: parsed.f,
                to: parsed.to,
                timestamp: parsed.ts,
                compressed: parsed.c,
                version: parsed.v
            };
            if (this.dataLogger?.isActive) {
                this.dataLogger.logMessageReceive({
                    category,
                    type: parsed.t,
                    from: parsed.f || username,
                    to: parsed.to || null,
                    parseSuccess: true,
                    isNoise: false,
                    fragmented: false,
                    size: rawMessage.length
                });
            }
            log(`MessageProtocol returning result: ${JSON.stringify(result)}`, 'MessageProtocol', 'DEBUG');
            return result;

        } catch (error) {
            log(`Error processing message: ${error.message}`, 'MessageProtocol', 'ERROR');
            throw error;
        }
    }

    /**
     * Handle a message fragment
     */
    handleFragment(fragment, category) {
        const { f: messageId, fi: fragmentIndex, ft: totalFragments } = fragment;

        // Create or get fragment tracking
        if (!this.messageFragments.has(messageId)) {
            this.messageFragments.set(messageId, {
                totalFragments,
                receivedFragments: new Set(),
                fragments: new Map(),
                category,
                timestamp: Date.now()
            });
        }

        const fragmentInfo = this.messageFragments.get(messageId);
        fragmentInfo.receivedFragments.add(fragmentIndex);
        fragmentInfo.fragments.set(fragmentIndex, fragment.d);
        fragmentInfo.timestamp = Date.now();

        // Check if we have all fragments
        if (fragmentInfo.receivedFragments.size === totalFragments) {
            log(`All fragments received for message ${messageId}`, 'MessageProtocol', 'INFO');

            // Reassemble the message
            const reassembled = this.reassembleMessage(messageId);
            if (reassembled && this.dataLogger?.isActive) {
                this.dataLogger.logMessageReceive({
                    category,
                    type: reassembled.type,
                    from: reassembled.from || null,
                    to: reassembled.to || null,
                    parseSuccess: true,
                    isNoise: false,
                    fragmented: true,
                    fragmentCount: totalFragments,
                    size: Array.from(fragmentInfo.fragments.values()).join('').length
                });
            }

            // Clean up
            this.messageFragments.delete(messageId);

            return reassembled;
        }

        return null; // Still waiting for more fragments
    }

    /**
     * Reassemble a fragmented message
     */
    reassembleMessage(messageId) {
        const fragmentInfo = this.messageFragments.get(messageId);
        if (!fragmentInfo) return null;

        // Sort fragments by index
        const sortedFragments = Array.from(fragmentInfo.receivedFragments)
            .sort((a, b) => a - b);

        // Reconstruct the JSON string
        let jsonString = '';
        for (const index of sortedFragments) {
            jsonString += fragmentInfo.fragments.get(index) || '';
        }

        if (sortedFragments.length !== fragmentInfo.totalFragments) {
            return null;
        }

        if (/^[A-Za-z0-9+/=]+$/.test(jsonString)) {
            jsonString = this.decompress(jsonString);
        }

        // Parse the reassembled message
        const originalMessage = JSON.parse(jsonString);

        return {
            category: fragmentInfo.category,
            type: originalMessage.t,
            data: originalMessage.d,
            from: originalMessage.f,
            to: originalMessage.to,
            timestamp: originalMessage.ts,
            fragmented: true,
            messageId
        };
    }

    /**
     * Extract message category from raw message
     */
    extractCategory(rawMessage) {
        for (const [category, config] of Object.entries(this.config.messageTypes)) {
            if (rawMessage.startsWith(config.prefix)) {
                return category;
            }
        }
        return null;
    }

    /**
     * Broadcast a message via game chat
     */
    broadcastMessage(message, category) {
        try {
            // Get the bot from state manager if available
            if (this.stateManager && this.stateManager.bot) {
                const bot = this.stateManager.bot;

                // Ensure message is a string
                const messageStr = typeof message === 'string' ? message : JSON.stringify(message);

                // Send the message in game chat
                bot.chat(messageStr);
                const messageLabel = category === 'election' && message?.t === 'lh'
                    ? 'leader heartbeat'
                    : `${category} message`;
                log(`Broadcasted ${messageLabel}: ${messageStr.substring(0, 50)}...`, 'MessageProtocol', 'INFO');

                return messageStr;
            } else {
                log(`Cannot broadcast ${category} message: No bot available`, 'MessageProtocol', 'WARN');
                return null;
            }
        } catch (error) {
            log(`Error broadcasting message: ${error.message}`, 'MessageProtocol', 'ERROR');
            throw error;
        }
    }

    /**
     * Set agent ID and name for message signing
     */
    setAgentInfo(agentId, agentName) {
        this.agentId = agentId;
        this.agentName = agentName;
        log(`Agent info set: ID=${agentId}, Name=${agentName}`, 'MessageProtocol', 'INFO');

        // If agentId is not available, use a fallback
        if (!this.agentId) {
            this.agentId = 'unknown_' + Date.now();
            log(`Warning: No agentId provided, using fallback: ${this.agentId}`, 'MessageProtocol', 'WARN');
        } else {
            // Ensure agentId is a string
            this.agentId = String(this.agentId);
        }
    }

    /**
     * Generate unique message ID
     */
    generateMessageId() {
        return 'msg_' + Date.now() + '_' + Math.random().toString(36).substr(2, 9);
    }

    /**
     * Compress message data
     */
    compress(data) {
        // Simple compression simulation - in reality, you'd use a proper library
        // For now, just base64 encode
        return Buffer.from(data).toString('base64');
    }

    /**
     * Decompress message data
     */
    decompress(compressed) {
        // Simple decompression - base64 decode
        return Buffer.from(compressed, 'base64').toString();
    }

    /**
     * Clean up old fragments
     */
    cleanup() {
        const now = Date.now();
        const timeout = this.config.fragmentation.reassemblyTimeout;

        // Clean up old fragments
        for (const [messageId, fragmentInfo] of this.messageFragments.entries()) {
            if (now - fragmentInfo.timestamp > timeout) {
                log(`Cleaning up expired fragments for ${messageId}`, 'MessageProtocol', 'DEBUG');
                this.messageFragments.delete(messageId);
            }
        }
    }
}

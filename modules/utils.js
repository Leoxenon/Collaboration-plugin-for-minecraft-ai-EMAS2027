/**
 * Utility functions for Collaboration Plugin
 */

// Log level definitions
const LogLevels = {
    DEBUG: 'DEBUG',
    INFO: 'INFO',
    WARN: 'WARN',
    ERROR: 'ERROR'
};

// Global log level setting - default to INFO to reduce log noise
let globalLogLevel = LogLevels.INFO;

/**
 * Set global log level
 * @param {string} level - Log level (DEBUG/INFO/WARN/ERROR)
 */
export function setLogLevel(level) {
    if (LogLevels[level]) {
        globalLogLevel = level;
        console.log(`[Collaboration] Log level set to ${level}`);
    } else {
        console.warn(`[Collaboration] Invalid log level: ${level}. Using current level: ${globalLogLevel}`);
    }
}

/**
 * Get current log level
 * @returns {string} Current log level
 */
export function getLogLevel() {
    return globalLogLevel;
}

/**
 * Check if message should be logged based on current log level
 * @param {string} messageLevel - Log level of the message
 * @returns {boolean} Whether message should be logged
 */
function shouldLog(messageLevel) {
    const logLevelPriority = {
        [LogLevels.DEBUG]: 0,
        [LogLevels.INFO]: 1,
        [LogLevels.WARN]: 2,
        [LogLevels.ERROR]: 3
    };
    
    return logLevelPriority[messageLevel] >= logLevelPriority[globalLogLevel];
}

/**
 * Unified logging function
 * @param {string} message - Log message
 * @param {string} component - Component name
 * @param {string} level - Log level (DEBUG/INFO/WARN/ERROR)
 */
export function log(message, component = 'Collaboration', level = 'INFO') {
    // Filter logs based on global log level
    if (!shouldLog(level)) {
        return;
    }
    
    const timestamp = new Date().toISOString();
    const prefix = `[${timestamp}] [${component}] [${level}]`;
    
    // Use different output methods based on log level
    switch (level) {
        case LogLevels.ERROR:
            console.error(`${prefix} ${message}`);
            break;
        case LogLevels.WARN:
            console.warn(`${prefix} ${message}`);
            break;
        case LogLevels.DEBUG:
            console.debug(`${prefix} ${message}`);
            break;
        default:
            console.log(`${prefix} ${message}`);
    }
}

/**
 * Generate unique ID
 * @param {string} prefix - ID prefix
 * @returns {string} Unique ID
 */
export function generateId(prefix = '') {
    return `${prefix}${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
}

/**
 * Sleep for specified milliseconds
 * @param {number} ms - Milliseconds to sleep
 * @returns {Promise<void>}
 */
export async function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

/**
 * Deep clone object
 * @param {Object} obj - Object to clone
 * @returns {Object} Cloned object
 */
export function deepClone(obj) {
    if (obj === null || typeof obj !== 'object') {
        return obj;
    }

    if (Array.isArray(obj)) {
        return obj.map(item => deepClone(item));
    }

    const cloned = {};
    for (const key in obj) {
        if (Object.prototype.hasOwnProperty.call(obj, key)) {
            cloned[key] = deepClone(obj[key]);
        }
    }
    return cloned;
}


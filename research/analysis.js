import { readFileSync } from 'node:fs';

export const episodes = JSON.parse(readFileSync(new URL('./episodes.json', import.meta.url), 'utf8'));

export function totals(rows) {
    const counts = {};
    for (const {mode, success, calls} of rows) {
        const entry = counts[mode] ??= {runs: 0, goals: 0, calls: 0};
        entry.runs++;
        entry.goals += success;
        entry.calls += calls;
    }
    return counts;
}

export function transitions(rows) {
    const stats = {elections: 0, changes: 0, runsWithChange: 0, timeouts: 0, timeoutChanges: 0};
    for (const {terms = []} of rows) {
        let changed = false;
        for (let i = 1; i < terms.length; i++) {
            const prev = terms[i - 1];
            const next = terms[i];
            if (next.term !== prev.term + 1) continue;
            const timeout = next.reason === 'heartbeat_timeout';
            stats.elections++;
            if (timeout) stats.timeouts++;
            if (prev.name !== next.name) {
                changed = true;
                stats.changes++;
                if (timeout) stats.timeoutChanges++;
            }
        }
        if (changed) stats.runsWithChange++;
    }
    return stats;
}

import test from 'node:test';
import assert from 'node:assert/strict';
import { episodes, totals, transitions } from '../research/analysis.js';

const suite = episodes.filter(row => row.study === 'task_suite');
const traces = episodes.filter(row => row.study === 'leadership');

test('the two evaluations have ten runs per task and mode', () => {
    assert.equal(episodes.length, 370);
    for (const rows of [suite, traces]) {
        const cells = Object.groupBy(rows, row => row.task + '/' + row.mode);
        for (const cell of Object.values(cells)) assert.equal(cell.length, 10);
        for (const row of rows) {
            assert.ok([0, 1].includes(row.success));
            assert.ok(Number.isInteger(row.calls) && row.calls >= 0);
        }
    }
});

test('all calls count, including failed episodes', () => {
    assert.deepEqual(totals(suite), {
        BASELINE: {runs: 110, goals: 39, calls: 2675},
        STATIC: {runs: 110, goals: 72, calls: 6619},
        DYNAMIC: {runs: 110, goals: 73, calls: 14811}
    });
    const d = totals(suite.filter(row => row.group === 'D'));
    assert.equal(d.DYNAMIC.goals, 9);
    assert.equal(d.STATIC.goals, 1);
    assert.equal(d.DYNAMIC.calls - d.STATIC.calls, 2035);
});

test('a re-election can return the incumbent', () => {
    assert.deepEqual(totals(traces), {
        STATIC: {runs: 20, goals: 0, calls: 3364},
        DYNAMIC: {runs: 20, goals: 4, calls: 4344}
    });
    const recorded = traces.filter(row => row.terms);
    assert.equal(new Set(recorded.map(row => row.label)).size, 20);
    assert.ok(recorded.every(row => row.mode === 'DYNAMIC' && row.terms[0].term === 1));
    assert.deepEqual(transitions(recorded), {
        elections: 24, changes: 9, runsWithChange: 8, timeouts: 5, timeoutChanges: 0
    });
});

test('a gap in recorded terms cannot establish a transition', () => {
    const result = transitions([{terms: [{term: 1, name: 'Lucy'}, {term: 3, name: 'Max'}]}]);
    assert.equal(result.elections, 0);
});

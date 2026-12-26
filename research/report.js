import { episodes, totals, transitions } from './analysis.js';

for (const study of ['task_suite', 'leadership']) {
    const rows = episodes.filter(row => row.study === study);
    console.log('\n' + study + ' (' + rows.length + ' episodes)');
    const tasks = Object.groupBy(rows, row => row.task);
    const table = [];
    for (const [task, runs] of Object.entries(tasks)) {
        const result = {task};
        for (const [mode, {goals, calls, runs: n}] of Object.entries(totals(runs))) {
            result[mode] = goals + '/' + n + ' | ' + (calls / n).toFixed(1);
        }
        table.push(result);
    }
    console.log('Goals reached / episodes | mean logged calls');
    console.table(table);
    console.log('Totals including failed episodes');
    console.table(totals(rows));
    if (study === 'task_suite') {
        console.log('Class D only');
        console.table(totals(rows.filter(row => row.group === 'D')));
    } else {
        console.log('Dynamic re-elections between consecutive terms');
        console.table([transitions(rows)]);
    }
}

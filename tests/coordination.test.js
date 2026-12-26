import test from 'node:test';
import assert from 'node:assert/strict';
import { ElectionManager } from '../modules/election/election_manager.js';
import { MessageProtocol } from '../modules/message_protocol.js';
import { DataLogger } from '../data_logger.js';
import { setLogLevel } from '../modules/utils.js';

setLogLevel('ERROR');

async function elect(ballots, locked = null) {
    const election = new ElectionManager({}, '0', null, null);
    election.setForcedWinnerId(locked);
    election.currentVoteId = 'round';
    election.votes.set('round', new Map(ballots.map((voteTo, i) => [String(i), {voteTo}])));
    for (const [id, score] of [['0', 10], ['1', 12], ['2', 12]]) {
        election.electionCandidates.set(id, {capabilityScore: score});
    }
    const winners = [];
    election._announceWinner = async id => winners.push(id);
    await election._tallyVotes();
    await election._tallyVotes();
    assert.equal(winners.length, 1);
    return winners[0];
}

test('a locked planner survives a later majority for a different agent', async () => {
    assert.equal(await elect(['2', '2', '0']), '2');
    assert.equal(await elect(['2', '2', '0'], '0'), '0');
});

test('ties use capability first and then the smaller ID', async () => {
    assert.equal(await elect(['2', '0', '1']), '1');
});

test('out-of-order handoff fragments preserve graph data and the target', async () => {
    const chat = [];
    const sender = new MessageProtocol({bot: {chat: message => chat.push(message)}}, 'protocol_config.json');
    const receiver = new MessageProtocol({}, 'protocol_config.json');
    sender.setAgentInfo('1', 'Max');
    const graph = {term: 3, nodes: Array.from({length: 12}, (_, id) => ({id, task: 'Gather logs'}))};
    sender.sendMessage('tsh', 'task', graph, '2');
    assert.ok(chat.length > 1 && chat.every(line => line.length <= 256));
    const received = [];
    for (const part of chat.reverse()) {
        const message = await receiver.receiveMessage(part, 'Max');
        if (message) received.push(message);
    }
    assert.equal(received.length, 1);
    assert.equal(received[0].to, '2');
    assert.equal(received[0].from, '1');
    assert.equal(received[0].type, 'tsh');
    assert.deepEqual(received[0].data, graph);
    assert.equal(receiver.messageFragments.size, 0);
    assert.equal(await receiver.receiveMessage('I have eight logs', 'Lucy'), null);
});

test('duplicate observations of the same election yield one logged term', () => {
    const logger = new DataLogger({autoCreateDir: false});
    const event = {type: 'election_end', data: {winnerId: '2', winnerName: 'Emily', term: 1, reason: 'initial'}};
    const trace = logger.formatLeaderTrace([event, event]);
    assert.equal(trace.length, 1);
    assert.match(trace[0].value, /Emily.*term: 1/);
});

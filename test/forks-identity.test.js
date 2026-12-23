import assert from 'node:assert/strict';
import test from 'node:test';
import { Forks } from '../src/forks.js';

test('primary uses worker zero without forks and no worker identity when children are configured', () => {
    for (const [count, expected] of [[0, 0], [1, null], [2, null]]) {
        const server = {};
        const forks = new Forks(server);
        forks.configureWorkers(count);
        assert.equal(forks.workerId, expected, `configured workers: ${count}`);
        assert.equal(server.workerId, expected, `server worker id: ${count}`);
        assert.equal(server.isWorker, count === 0);
    }
});

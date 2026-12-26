import assert from 'node:assert/strict';
import test from 'node:test';
import { Forks } from '../src/forks.js';

test('primary retains worker zero independently of dedicated worker count', () => {
    for (const count of [0, 1, 2]) {
        const server = {};
        const forks = new Forks(server);
        forks.configureWorkers(count);
        assert.equal(forks.workerId, 0, `configured workers: ${count}`);
        assert.equal(server.workerId, 0, `server worker id: ${count}`);
        assert.equal(server.isPrimary, true);
        assert.equal(server.isWorker, count === 0);
    }
});

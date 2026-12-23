import assert from 'node:assert/strict';
import cluster from 'node:cluster';
import { EventEmitter } from 'node:events';
import test from 'node:test';
import { Forks } from '../src/forks.js';

function configFixture() {
    const values = new Map([['workerIds', [99]], ['totalWorkers', 99]]);
    return {
        values,
        set(key, value) { values.set(key, value); }
    };
}

test('primary overwrites runtime membership on startup, including zero-fork identity', () => {
    const config = configFixture();
    const zeroForks = new Forks({ config });
    zeroForks.configureWorkers(0);
    assert.deepEqual(config.values.get('workerIds'), [0]);
    assert.equal(config.values.get('totalWorkers'), 1);

    const workerConfig = configFixture();
    const forks = new Forks({ config: workerConfig });
    forks.configureWorkers(3);
    assert.deepEqual(workerConfig.values.get('workerIds'), []);
    assert.equal(workerConfig.values.get('totalWorkers'), 0);
});

test('primary publishes Map membership through fork, add, exit, and respawn', async t => {
    const config = configFixture();
    const server = { config };
    const children = [];
    let pid = 1000;
    t.mock.method(cluster, 'fork', () => {
        const child = new EventEmitter();
        child.process = { pid: pid++ };
        child.kill = () => cluster.emit('exit', child, 0, null);
        children.push(child);
        return child;
    });
    const forks = new Forks(server);
    forks.configureWorkers(2);
    await forks.fork();
    assert.deepEqual(config.values.get('workerIds'), [1, 2]);
    assert.equal(config.values.get('totalWorkers'), 2);

    forks.add();
    assert.deepEqual(config.values.get('workerIds'), [1, 2, 3]);
    assert.equal(config.values.get('totalWorkers'), 3);

    cluster.emit('exit', children[1], 0, null);
    await new Promise(resolve => setTimeout(resolve, 2100));
    assert.deepEqual(config.values.get('workerIds'), [1, 3, 2]);
    assert.equal(config.values.get('totalWorkers'), 3);

    forks.delete(2);
    assert.deepEqual(config.values.get('workerIds'), [1, 3]);
    assert.equal(config.values.get('totalWorkers'), 2);
});

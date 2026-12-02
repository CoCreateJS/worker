import test from "node:test";
import assert from "node:assert/strict";
import worker from "../src/server.js";

test("server worker executes values, async scripts, and undefined results", async () => {
    worker.init({});
    assert.equal(await worker.execute({ script: "return data.a + data.b", data: { a: 10, b: 20 } }), 30);
    assert.deepEqual(await worker.execute({ script: "return { value: data[0], list: [1, 2] }", data: ["ok"] }), { value: "ok", list: [1, 2] });
    assert.equal(await worker.execute({ script: "await Promise.resolve(); return await Promise.resolve(data.value)", data: { value: 7 } }), 7);
    assert.equal(await worker.execute({ script: "const x = data.value" , data: { value: 1 } }), undefined);
});

test("server worker propagates compilation, runtime, and promise errors", async () => {
    await assert.rejects(worker.execute({ script: "return (" }), /Unexpected|missing|token/i);
    await assert.rejects(worker.execute({ script: "throw new TypeError('runtime failure')" }), (error) => error.name === "TypeError" && /runtime failure/.test(error.message));
    await assert.rejects(worker.execute({ script: "return Promise.reject(new Error('rejected'))" }), /rejected/);
});

test("host proxy resolves nested calls, preserves method context, and handles concurrency", async () => {
    const calls = [];
    const host = {
        prefix: "host",
        identity() { return this === host; },
        nested: {
            async join(value) { calls.push(this === host.nested); await Promise.resolve(); return `${host.prefix}:${value}`; }
        },
        async double(value) { await Promise.resolve(); return value * 2; }
    };
    worker.init(host);
    const results = await worker.execute({ script: `
        const values = await Promise.all([
            server.nested.join(data.value),
            server.double(data.value),
            server.double(data.value + 1)
        ]);
        return { values, isHost: await server.identity() };
    `, data: { value: 4 } }).catch((error) => { throw error; });
    assert.deepEqual(results.values, ["host:4", 8, 10]);
    assert.equal(calls[0], true);
    assert.equal(host, worker.host);
    assert.equal(results.isHost, true);
});

test("host errors cross the bridge with their meaningful details", async () => {
    worker.init({ api: { fail() { const error = new RangeError("host failure"); throw error; } } });
    await assert.rejects(worker.execute({ script: "return await server.api.fail()" }), (error) => error.name === "RangeError" && /host failure/.test(error.message));
});

test("separate executions run concurrently and clean up after success or failure", async () => {
    worker.init({});
    const values = await Promise.all(Array.from({ length: 4 }, (_, value) => worker.execute({ script: "await new Promise(resolve => setTimeout(resolve, data.delay)); return data.value", data: { value, delay: 10 } })));
    assert.deepEqual(values, [0, 1, 2, 3]);
    await assert.rejects(worker.execute({ script: "throw Error('isolated')" }));
    assert.equal(worker.active.length, 0);
    assert.equal(await worker.execute({ script: "return 5" }), 5);
});

test("long executions remain active until their asynchronous host operation settles", async () => {
    let release;
    let started;
    const startedSignal = new Promise((resolve) => { started = resolve; });
    const gate = new Promise((resolve) => { release = resolve; });
    worker.init({ wait: async () => { started(); await gate; return "done"; } });
    const execution = worker.execute({ script: "return await server.wait()" });
    await startedSignal;
    assert.equal(worker.active.length, 1);
    release();
    assert.equal(await execution, "done");
    assert.equal(worker.active.length, 0);
});

test("uncloneable input and results reject and leave no active worker", async () => {
    worker.init({});
    await assert.rejects(worker.execute({ script: "return 1", data: { fn() {} } }));
    await assert.rejects(worker.execute({ script: "return () => 1" }));
    assert.equal(worker.active.length, 0);
});

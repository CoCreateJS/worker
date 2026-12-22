import test from "node:test";
import assert from "node:assert/strict";
import { ServerWorker as Worker } from "../src/server.js";

function deferred() {
    let resolve;
    const promise = new Promise((done) => { resolve = done; });
    return { promise, resolve };
}

test("constructor initializes an independent Map registry for each context", () => {
    const first = new Worker({ id: "server-a" });
    const second = new Worker({ id: "server-b" });
    assert.ok(first instanceof Map);
    assert.notEqual(first, second);
    first.set("manual", { worker: null, config: {} });
    assert.equal(first.get("manual").config.id, undefined);
    assert.equal(first.has("manual"), true);
    assert.deepEqual([...first.keys()], ["manual"]);
    assert.deepEqual([...first.values()], [first.get("manual")]);
    assert.deepEqual([...first.entries()], [["manual", first.get("manual")]]);
    assert.equal(second.size, 0);
    first.delete("manual");
    assert.equal(first.size, 0);
});

test("server execution returns values, preserves execution options", async () => {
    const context = { id: "context-server", clientId: "context-client" };
    const worker = new Worker(context);
    const config = {
        custom: { keep: true },
        id: "execution-a", script: "return data.a * data.b", data: { a: 10, b: 20 }, created: { on: 99 }
    };
    const result = await worker.execute(config);
    assert.equal(result, 200);
    assert.equal(worker.size, 0);
    assert.equal(config.id, "execution-a");

    assert.deepEqual(config.custom, { keep: true });
});

test("server executes object results, async scripts, promises, and undefined", async () => {
    const worker = new Worker({ id: "server" });
    assert.deepEqual(await worker.execute({ script: "return { value: data[0], list: [1, 2] }", data: ["ok"] }), { value: "ok", list: [1, 2] });
    assert.equal(await worker.execute({ script: "await Promise.resolve(); return await Promise.resolve(data.value)", data: { value: 7 } }), 7);
    assert.equal(await worker.execute({ script: "const x = data.value", data: { value: 1 } }), undefined);
    await assert.rejects(worker.execute({ script: "return (" }), (error) => error.name === "SyntaxError");
    await assert.rejects(worker.execute({ script: "throw new TypeError('runtime failure')" }), (error) => error.name === "TypeError" && /runtime failure/.test(error.message));
    await assert.rejects(worker.execute({ script: "return Promise.reject(new Error('rejected'))" }), /rejected/);
});

test("independent executions run concurrently and retain their own IDs", async () => {
    const worker = new Worker({ id: "server" });
    const results = await Promise.all(Array.from({ length: 4 }, (_, value) => worker.execute({
        id: `parallel-${value}`, script: "await new Promise(resolve => setTimeout(resolve, 10)); return data.value", data: { value }
    })));
    assert.deepEqual(results, [0, 1, 2, 3]);
    assert.equal(worker.size, 0);
});

test("supplied active IDs reject duplicates and generated IDs use the CoCreate eight-character UID", async () => {
    const started = deferred();
    const release = deferred();
    const worker = new Worker({ wait: async () => { started.resolve(); await release.promise; return true; } });
    const config = { id: "duplicate", script: "await server.wait()" };
    const pending = worker.execute(config);
    await started.promise;
    assert.equal(worker.has("duplicate"), true);
    await assert.rejects(worker.execute({ id: "duplicate", script: "return 1" }), /already active/);
    release.resolve();
    await pending;
    const result = worker.execute({ script: "return 1" });
    const [id] = worker.keys();
    assert.match(id, /^[a-f0-9]{8}$/);
    await result;
    assert.equal(worker.size, 0);
});

test("active Map records contain only the native worker and complete config", async () => {
    const started = deferred();
    const release = deferred();
    const context = { id: "server-id", hold: async () => { started.resolve(); await release.promise; } };
    const worker = new Worker(context);
    const config = { extra: 42, id: "held", script: "await server.hold()", data: { ok: true }, limits: { memory: 48, stack: 2 } };
    const pending = worker.execute(config);
    await started.promise;
    const entry = worker.get("held");
    assert.deepEqual(Object.keys(entry), ["worker", "config"]);
    assert.equal(entry.config, config);
    assert.equal(entry.config.script, "await server.hold()");
    assert.equal(entry.config.data.ok, true);

    assert.equal(entry.worker.resourceLimits.maxOldGenerationSizeMb, 48);
    assert.equal(entry.worker.resourceLimits.stackSizeMb, 2);
    assert.deepEqual([...worker].map(([id, value]) => [id, value.config]), [["held", config]]);
    release.resolve();
    await pending;
    assert.equal(worker.has("held"), false);
});

test("host operations resolve nested paths, preserve their receiver, and run concurrently", async () => {
    const calls = [];
    const host = {
        label: "host",
        nested: {
            async join(value) { calls.push(this === host.nested); await Promise.resolve(); return `${host.label}:${value}`; }
        },
        async double(value) { await Promise.resolve(); return value * 2; }
    };
    const worker = new Worker(host);
    const result = await worker.execute({ script: `
        return Promise.all([
            server.nested.join(data.value),
            server.double(data.value),
            server.double(data.value + 1)
        ]);
    `, data: { value: 4 } });
    assert.deepEqual(result, ["host:4", 8, 10]);
    assert.deepEqual(calls, [true]);
});

test("host operation failures and host result serialization errors reject execution", async () => {
    const worker = new Worker({
        nested: { fail() { throw new RangeError("host operation failed"); } },
        uncloneable() { return () => "not cloneable"; }
    });
    await assert.rejects(worker.execute({ script: "return await server.nested.fail()" }), (error) => error.name === "RangeError" && /host operation failed/.test(error.message));
    await assert.rejects(worker.execute({ script: "return await server.uncloneable()" }), /clone|transfer|DataClone/i);
});

test("native transfers take precedence and detach transferred buffers", async () => {
    const worker = new Worker({ id: "server" });
    const buffer = new ArrayBuffer(8);
    const result = await worker.execute({ script: "return data.byteLength", data: buffer, transfer: [buffer] });
    assert.equal(result, 8);
    assert.equal(buffer.byteLength, 0);

    const retained = new ArrayBuffer(4);
    const transferWins = await worker.execute({ script: "return data.byteLength", data: retained, transfer: [], transferList: [retained] });
    assert.equal(transferWins, 4);
    assert.equal(retained.byteLength, 4);
});

test("server enforces time, memory and stack limits and rejects CPU limits", async () => {
    const worker = new Worker({ wait: () => new Promise(() => {}) });
    await assert.rejects(worker.execute({ script: "await server.wait()", limits: { time: 25 } }), /time limit/);
    await assert.rejects(worker.execute({ script: "return 1", limits: { cpu: 80 } }), /cpu worker limit is not supported/);
    await assert.rejects(worker.execute({ script: "return 1", limits: { memory: 0 } }), /positive number/);
    assert.equal(worker.size, 0);
});

test("external terminate settles the promise and removes the registry entry", async () => {
    const started = deferred();
    const worker = new Worker({ wait: async () => { started.resolve(); return new Promise(() => {}); } });
    const pending = worker.execute({ id: "terminated", script: "await server.wait()" });
    await started.promise;
    const native = worker.get("terminated").worker;
    await native.terminate();
    await assert.rejects(pending, /terminated|exited unexpectedly/i);
    assert.equal(worker.has("terminated"), false);
});

test("unexpected native worker exit rejects and removes its execution", async () => {
    const worker = new Worker({ id: "server" });
    const pending = worker.execute({ id: "native-exit", script: "process.exit(1)" });
    await assert.rejects(pending, /exited unexpectedly/);
    assert.equal(worker.has("native-exit"), false);
});

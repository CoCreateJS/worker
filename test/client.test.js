import test from "node:test";
import assert from "node:assert/strict";

const sharedServices = new Map();

class FakeEndpoint {
    constructor({ shared = false, service } = {}) {
        this.shared = shared;
        this.service = service;
        this.listeners = new Map();
        this.hostCalls = new Map();
        this.terminated = false;
        this.closed = false;
    }
    addEventListener(type, callback) {
        if (!this.listeners.has(type)) this.listeners.set(type, new Set());
        this.listeners.get(type).add(callback);
    }
    start() {}
    emit(type, data) {
        for (const callback of this.listeners.get(type) || []) callback(type === "message" ? { data } : data);
    }
    postMessage(message, transfer = []) {
        if (this.failPost) { this.failPost = false; throw new Error("synthetic postMessage failure"); }
        if (message?.type === "host-result") {
            const call = this.hostCalls.get(message.id);
            if (!call) return;
            this.hostCalls.delete(message.id);
            message.error ? call.reject(Object.assign(new Error(message.error.message), { name: message.error.name })) : call.resolve(message.result);
            return;
        }
        let payload;
        try { payload = structuredClone(message, transfer.length ? { transfer } : undefined); }
        catch (error) { throw error; }
        if (payload?.type === "disconnect") {
            this.service?.clients.delete(payload.clientId);
            return;
        }
        if (payload?.type === "execute") queueMicrotask(() => this.execute(payload));
    }
    async execute(message) {
        try {
            if (this.shared) this.service.clients.set(message.clientId, this);
            const workerClients = this.shared ? {
                ids: () => [...this.service.clients.keys()],
                broadcast: (value, clientId) => this.service.clients.forEach((endpoint) => endpoint.emit("message", { type: "broadcast", value, clientId })),
                post: (targetId, value, clientId) => {
                    const endpoint = this.service.clients.get(targetId);
                    if (!endpoint) throw new RangeError(`Unknown worker client ${targetId}`);
                    endpoint.emit("message", { type: "broadcast", value, clientId });
                }
            } : undefined;
            const client = makeProxy((path, args) => new Promise((resolve, reject) => {
                const id = `rpc:${Math.random()}`;
                this.hostCalls.set(id, { resolve, reject });
                this.emit("message", { type: "host-call", id, executionId: message.executionId, clientId: message.clientId, path, args });
            }), workerClients);
            if (this.shared && message.initialize && !this.service.initialized) {
                this.service.initialized = true;
                this.service.initCalls++;
                const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
                const init = new AsyncFunction("data", "client", message.initialize)(message.initializeData, client);
                Promise.resolve(init).catch((error) => { this.service.initError = error; });
            }
            const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
            const result = await new AsyncFunction("data", "client", message.script)(message.data, client);
            this.emit("message", { type: "result", executionId: message.executionId, result: structuredClone(result) });
        } catch (error) {
            this.emit("message", { type: "error", executionId: message.executionId, error: { name: error.name, message: error.message, stack: error.stack } });
        }
    }
    terminate() { this.terminated = true; }
    close() { this.closed = true; }
}

function makeProxy(send, workerClients, path = []) {
    const callable = (...args) => send(path, args);
    return new Proxy(callable, {
        get(_target, key) {
            if (key === "then") return undefined;
            if (key === "workerClients" && path.length === 0) return workerClients;
            return makeProxy(send, workerClients, [...path, String(key)]);
        },
        apply(_target, _thisArg, args) { return send(path, args); }
    });
}

class FakeWorker extends FakeEndpoint {
    constructor(url, options) {
        super();
        if (FakeWorker.failConstruct) { FakeWorker.failConstruct = false; throw new Error("synthetic worker startup failure"); }
        this.failPost = FakeWorker.failNextPost;
        FakeWorker.failNextPost = false;
        this.url = String(url);
        this.options = options;
        FakeWorker.instances.push(this);
    }
    static instances = [];
    static failConstruct = false;
    static failNextPost = false;
}
class FakeSharedWorker {
    constructor(url, options) {
        this.url = String(url);
        this.options = options;
        const key = `${this.url}:${options.name}`;
        if (!sharedServices.has(key)) sharedServices.set(key, { initialized: false, initCalls: 0, clients: new Map() });
        this.port = new FakeEndpoint({ shared: true, service: sharedServices.get(key) });
        FakeSharedWorker.instances.push(this);
    }
    static instances = [];
}

globalThis.Worker = FakeWorker;
globalThis.SharedWorker = FakeSharedWorker;
globalThis.location = { origin: "https://example.test" };
const { default: Worker } = await import("../src/client.js?client-core-tests");

test("client workers extend Map and keep execution registries per host context", () => {
    const first = new Worker({ clientId: "tab-1" });
    const second = new Worker({ clientId: "tab-2" });
    assert.ok(first instanceof Map);
    first.set("manual", { worker: null, config: {} });
    assert.equal(first.get("manual").config.worker, undefined);
    assert.equal(first.has("manual"), true);
    assert.equal(second.size, 0);
    first.clear();
    assert.equal(first.size, 0);
});

test("dedicated browser executions handle host RPC, metadata and cleanup", async () => {
    const context = { clientId: "tab-1", api: { prefix: "client", async value(x) { await Promise.resolve(); return `${this.prefix}:${x}`; } } };
    const worker = new Worker(context);
    const config = { execute: "worker.execute", timestamp: 10, userId: "u1", serverId: "s1", other: true, worker: { id: "client-exec", name: "calc", script: "return await client.api.value(data.x)", data: { x: 4 }, created: { by: "existing" } } };
    assert.equal(await worker.execute(config), "client:4");
    assert.equal(config.worker.created.on, 10);
    assert.equal(config.worker.created.by, "existing");
    assert.equal(config.worker.id, "client-exec");
    assert.equal(worker.size, 0);
    assert.equal(FakeWorker.instances.at(-1).terminated, true);
    assert.equal(FakeWorker.instances.at(-1).options.name, "calc");
});

test("client transfer and transferList use transfer precedence", async () => {
    const worker = new Worker({ clientId: "tab" });
    const buffer = new ArrayBuffer(6);
    assert.equal(await worker.execute({ worker: { script: "return data.byteLength", data: buffer, transferList: [buffer] } }), 6);
    assert.equal(buffer.byteLength, 0);
    const preserved = new ArrayBuffer(3);
    assert.equal(await worker.execute({ worker: { script: "return data.byteLength", data: preserved, transfer: [], transferList: [preserved] } }), 3);
    assert.equal(preserved.byteLength, 3);
});

test("client uses eight-character IDs, creator priority and duplicate checks", async () => {
    const entered = deferred();
    const release = deferred();
    const worker = new Worker({ clientId: "context-client" });
    const config = { serverId: "server", clientId: "payload-client", worker: { script: "await client.wait()" } };
    worker.context.wait = async () => { entered.resolve(); await release.promise; };
    const pending = worker.execute(config);
    await entered.promise;
    const [id] = worker.keys();
    assert.match(id, /^[a-f0-9]{8}$/);
    assert.equal(config.worker.created.by, "payload-client");
    await assert.rejects(worker.execute({ worker: { id, script: "return 1" } }), /already active/);
    release.resolve();
    await pending;
    assert.equal(worker.size, 0);
});

test("direct client executions use the initialized client identity", async () => {
    const started = deferred();
    const release = deferred();
    const worker = new Worker({ id: "context-id", clientId: "context-client", wait: async () => { started.resolve(); await release.promise; } });
    const pending = worker.execute({ worker: { script: "await client.wait()" } });
    await started.promise;
    const [id] = worker.keys();
    assert.equal(worker.get(id).config.worker.created.by, "context-client");
    release.resolve();
    await pending;
});

test("SharedWorkers connect by stable URL and name, initialize once, and run independently", async () => {
    const first = new Worker({ clientId: "first-tab" });
    const second = new Worker({ clientId: "second-tab" });
    const initScript = `globalThis.__workerTestSharedInit = (globalThis.__workerTestSharedInit || 0) + 1; return new Promise(() => {});`;
    assert.equal(await first.execute({ worker: { shared: true, name: "socket-core-test", extendedLifetime: true, initialize: initScript, initializeData: {}, script: "return data.value", data: { value: 1 } } }), 1);
    assert.equal(await second.execute({ worker: { shared: true, name: "socket-core-test", initialize: initScript, script: "return data.value", data: { value: 2 } } }), 2);
    const instances = FakeSharedWorker.instances.filter((entry) => entry.options.name === "socket-core-test");
    assert.equal(instances.length, 2);
    assert.equal(instances[0].url, instances[1].url);
    assert.equal(instances[0].options.extendedLifetime, true);
    assert.equal(instances[0].port.service.initCalls, 1);
    assert.equal(first.size, 0);
    assert.equal(second.size, 0);
    assert.equal(instances[0].port.closed, false);
    assert.equal(instances[0].port.service, instances[1].port.service);
});

test("separately named SharedWorkers receive independent native environments", async () => {
    const worker = new Worker({ clientId: "names" });
    const sharedValue = await worker.execute({ worker: { shared: true, name: "named-a-test", script: "return data.value", data: { value: "a" } } });
    const databaseValue = await worker.execute({ worker: { shared: true, name: "named-b-test", script: "return data.value", data: { value: "b" } } });
    assert.equal(sharedValue, "a");
    assert.equal(databaseValue, "b");
    const a = FakeSharedWorker.instances.find((entry) => entry.options.name === "named-a-test");
    const b = FakeSharedWorker.instances.find((entry) => entry.options.name === "named-b-test");
    assert.notEqual(a.port.service, b.port.service);
});

test("shared client messaging supports targeting and broadcasts", async () => {
    const first = new Worker({ clientId: "message-tab-a" });
    const secondWait = deferred();
    const releaseSecond = deferred();
    const second = new Worker({ clientId: "message-tab-b", wait: async () => { secondWait.resolve(); await releaseSecond.promise; } });
    const received = [];
    second.onMessage((value, sender) => received.push([value, sender]));
    const secondPending = second.execute({ worker: { shared: true, name: "messages-core-test", script: "await client.wait()" } });
    await secondWait.promise;
    await first.execute({ worker: { shared: true, name: "messages-core-test", script: "return client.workerClients.post('message-tab-b', data.value)", data: { value: "targeted" } } });
    assert.ok(received.some(([value]) => value === "targeted"));
    await first.execute({ worker: { shared: true, name: "messages-core-test", script: "return client.workerClients.broadcast(data.value)", data: { value: "broadcast" } } });
    releaseSecond.resolve();
    await secondPending;
    assert.ok(received.some(([value]) => value === "broadcast"));
});

test("external termination and shared port closure settle and clean up only their executions", async () => {
    const waiting = deferred();
    const release = deferred();
    const dedicated = new Worker({ wait: async () => { waiting.resolve(); await release.promise; } });
    const pending = dedicated.execute({ worker: { id: "client-terminate", script: "await client.wait()" } });
    await waiting.promise;
    dedicated.get("client-terminate").worker.terminate();
    await assert.rejects(pending, /terminated/);
    assert.equal(dedicated.size, 0);

    const shared = new Worker({ clientId: "closer" });
    const sharedStarted = deferred();
    const never = new Promise(() => {});
    shared.context.wait = async () => { sharedStarted.resolve(); await never; };
    const sharedPending = shared.execute({ worker: { id: "shared-close", shared: true, name: "close-core-test", script: "await client.wait()" } });
    await sharedStarted.promise;
    shared.get("shared-close").worker.port.close();
    await assert.rejects(sharedPending, /terminated/);
    assert.equal(shared.size, 0);
});

test("closing one SharedWorker port leaves other connected clients active", async () => {
    const waitA = deferred();
    const releaseA = deferred();
    const first = new Worker({ clientId: "remaining-tab-a", wait: async () => { waitA.resolve(); await releaseA.promise; } });
    const second = new Worker({ clientId: "remaining-tab-b" });
    const pending = first.execute({ worker: { id: "disconnect-a", shared: true, name: "independent-close-test", script: "await client.wait()" } });
    await waitA.promise;
    const survivingResult = await second.execute({ worker: { id: "survive-b", shared: true, name: "independent-close-test", script: "return data.value", data: { value: 99 } } });
    assert.equal(survivingResult, 99);
    first.get("disconnect-a").worker.port.close();
    await assert.rejects(pending, /terminated/);
    assert.equal(second.size, 0);
    assert.equal(first.size, 0);
    releaseA.resolve();
});

test("worker startup, postMessage failure, and time limits settle and clean up", async () => {
    const worker = new Worker({ wait: () => new Promise(() => {}) });
    FakeWorker.failConstruct = true;
    await assert.rejects(worker.execute({ worker: { script: "return 1" } }), /startup failure/);
    FakeWorker.failNextPost = true;
    await assert.rejects(worker.execute({ worker: { script: "return 1" } }), /postMessage failure/);
    await assert.rejects(worker.execute({ worker: { script: "await client.wait()", limits: { time: 20 } } }), /time limit/);
    assert.equal(worker.size, 0);
});

test("unsupported client limits and missing SharedWorker reject clearly", async () => {
    const worker = new Worker({});
    await assert.rejects(worker.execute({ worker: { script: "return 1", limits: { cpu: 80 } } }), /cpu worker limit is not supported/);
    await assert.rejects(worker.execute({ worker: { script: "return 1", limits: { memory: 64 } } }), /memory worker limit is not supported/);
    const original = globalThis.SharedWorker;
    try {
        globalThis.SharedWorker = undefined;
        await assert.rejects(worker.execute({ worker: { shared: true, script: "return 1" } }), /SharedWorker is not supported/);
    } finally { globalThis.SharedWorker = original; }
    assert.equal(worker.size, 0);
});

function deferred() {
    let resolve;
    const promise = new Promise((done) => { resolve = done; });
    return { promise, resolve };
}

import test from "node:test";
import assert from "node:assert/strict";

class FakePort {
    constructor(shared = false) {
        this.listeners = new Set();
        this.pendingHost = new Map();
        this.shared = shared;
        this.initialized = false;
        this.terminated = false;
    }
    addEventListener(type, callback) { if (type === "message") this.listeners.add(callback); }
    emit(data) { for (const callback of this.listeners) callback({ data }); }
    start() {}
    terminate() { this.terminated = true; }
    close() { this.terminated = true; }
    postMessage(message) {
        if (message?.type === "host-result") {
            const pending = this.pendingHost.get(message.id);
            if (pending) {
                this.pendingHost.delete(message.id);
                message.error ? pending.reject(Object.assign(new Error(message.error.message), { name: message.error.name })) : pending.resolve(message.result);
            }
            return;
        }
        if (message?.type !== "execute") return;
        queueMicrotask(async () => {
            try {
                if (this.shared && message.initialize && !this.initialized) {
                    this.initialized = true;
                    this.initializationData = message.initializeData;
                }
                const client = makeProxy((path, args) => new Promise((resolve, reject) => {
                    const id = `rpc:${this.pendingHost.size}:${Math.random()}`;
                    this.pendingHost.set(id, { resolve, reject });
                    this.emit({ type: "host-call", id, clientId: message.clientId, path, args });
                }));
                const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
                const result = await new AsyncFunction("data", "client", message.script)(message.data, client);
                this.emit({ type: "result", executionId: message.executionId, result: structuredClone(result) });
            } catch (error) {
                this.emit({ type: "error", executionId: message.executionId, error: { name: error.name, message: error.message, stack: error.stack } });
            }
        });
    }
}
function makeProxy(send, path = []) {
    const callable = (...args) => send(path, args);
    return new Proxy(callable, {
        get(_target, key) { if (key === "then") return undefined; return makeProxy(send, [...path, String(key)]); },
        apply(_target, _thisArg, args) { return send(path, args); }
    });
}

const sharedRegistry = new Map();
class FakeWorker extends FakePort {
    constructor(url, options) { super(false); this.url = String(url); this.options = options; FakeWorker.instances.push(this); }
}
FakeWorker.instances = [];
class FakeSharedWorker {
    constructor(url, options) {
        this.url = String(url);
        this.options = options;
        const key = `${this.url}:${options.name}`;
        if (!sharedRegistry.has(key)) sharedRegistry.set(key, new FakePort(true));
        this.port = sharedRegistry.get(key);
        FakeSharedWorker.instances.push(this);
    }
}
FakeSharedWorker.instances = [];

globalThis.Worker = FakeWorker;
globalThis.SharedWorker = FakeSharedWorker;
globalThis.location = { origin: "https://example.test" };
const { default: browserWorker } = await import("../src/client.js?client-tests");

test("browser default import executes in a dedicated worker and cleans it up", async () => {
    browserWorker.init({});
    const value = await browserWorker.execute({ script: "return data.value * 2", data: { value: 21 } });
    assert.equal(value, 42);
    assert.equal(FakeWorker.instances.at(-1).terminated, true);
});

test("browser bridge invokes nested host operations and preserves the receiver", async () => {
    const host = { label: "client", api: { async value(input) { await Promise.resolve(); return `${this === host.api}:${input}`; } } };
    browserWorker.init(host);
    const value = await browserWorker.execute({ script: "return await client.api.value(data.value)", data: { value: "ok" } });
    assert.equal(value, "true:ok");
});

test("SharedWorker connections are reused by name and separated across names", async () => {
    browserWorker.init({});
    const socket = await browserWorker.execute({ shared: true, name: "socket", initialize: "return data.value", initializeData: { value: 1 }, script: "return data.value", data: { value: "a" } });
    const socketAgain = await browserWorker.execute({ shared: true, name: "socket", initialize: "return data.value", initializeData: { value: 2 }, script: "return data.value", data: { value: "b" } });
    const database = await browserWorker.execute({ shared: true, name: "database", script: "return data.value", data: { value: "db" } });
    assert.equal(socket, "a");
    assert.equal(socketAgain, "b");
    assert.equal(database, "db");
    assert.equal(FakeSharedWorker.instances.filter((instance) => instance.options.name === "socket").length, 1);
    assert.equal(FakeSharedWorker.instances.filter((instance) => instance.options.name === "database").length, 1);
    const socketPort = sharedRegistry.get([...sharedRegistry.keys()].find((key) => key.endsWith(":socket")));
    assert.deepEqual(socketPort.initializationData, { value: 1 });
});

test("browser manager reports unsupported worker environments", async () => {
    browserWorker.init({});
    const originalWorker = globalThis.Worker;
    const originalSharedWorker = globalThis.SharedWorker;
    try {
        globalThis.Worker = undefined;
        await assert.rejects(browserWorker.execute({ script: "return 1" }), /Web Workers are unavailable/);
        globalThis.Worker = originalWorker;
        globalThis.SharedWorker = undefined;
        await assert.rejects(browserWorker.execute({ shared: true, script: "return 1" }), /SharedWorker is not supported/);
    } finally {
        globalThis.Worker = originalWorker;
        globalThis.SharedWorker = originalSharedWorker;
    }
});

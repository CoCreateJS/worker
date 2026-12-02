import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { randomUUID } from "node:crypto";

const activeExecutions = new Map();

function errorRecord(error) {
    return { name: error?.name || "Error", message: error?.message || String(error), stack: error?.stack };
}

function reviveError(record) {
    const error = new Error(record?.message || "Worker execution failed");
    error.name = record?.name || "Error";
    if (record?.stack) error.stack = record.stack;
    return error;
}

function createHostProxyAt(request, path) {
    const callable = function (...args) { return request(path, args); };
    return new Proxy(callable, {
        get(_target, key) {
            if (key === "then" || key === "toJSON") return undefined;
            if (key === Symbol.toStringTag) return "CoCreateHostProxy";
            if (key === Symbol.toPrimitive) return () => `[CoCreate ${path.join(".")}]`;
            return createHostProxyAt(request, [...path, key]);
        },
        apply(_target, _thisArg, args) { return request(path, args); }
    });
}

async function runWorkerExecution() {
    const { executionId, script, data } = workerData;
    let requestCounter = 0;
    const pending = new Map();
    parentPort.on("message", (message) => {
        if (message?.type !== "host-result") return;
        const entry = pending.get(message.id);
        if (!entry) return;
        pending.delete(message.id);
        message.error ? entry.reject(reviveError(message.error)) : entry.resolve(message.result);
    });
    const request = (path, args) => new Promise((resolve, reject) => {
        const id = `${executionId}:host:${++requestCounter}`;
        pending.set(id, { resolve, reject });
        try { parentPort.postMessage({ type: "host-call", id, path: path.map(String), args }); }
        catch (error) { pending.delete(id); reject(error); }
    });
    try {
        const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
        const execute = new AsyncFunction("data", "server", script);
        const result = await execute(data, createHostProxyAt(request, []));
        parentPort.postMessage({ type: "result", result });
    } catch (error) {
        parentPort.postMessage({ type: "error", error: errorRecord(error) });
    }
}

if (!isMainThread) runWorkerExecution();

function serialize(value) {
    // Force errors such as functions, symbols, and cyclic results to surface at the call site.
    structuredClone(value);
    return value;
}

class WorkerManager {
    constructor() { this.host = null; }

    init(host) {
        if (!host || typeof host !== "object") throw new TypeError("worker.init(host) requires a host application instance");
        this.host = host;
        return this;
    }

    async execute({ script, data } = {}) {
        if (typeof script !== "string") throw new TypeError("worker.execute requires script to be a string");
        if (!this.host) throw new Error("Worker is not initialized. Call worker.init(server) first.");
        const executionId = randomUUID();
        const record = { workerId: executionId, executionId, type: "node-worker-thread", createdAt: Date.now(), status: "starting", worker: null, pending: new Map() };
        activeExecutions.set(executionId, record);
        let worker;
        try {
            serialize(data);
            worker = new Worker(new URL(import.meta.url), { workerData: { executionId, script, data } });
            record.worker = worker;
            record.status = "running";
            return await new Promise((resolve, reject) => {
                let settled = false;
                const cleanup = async (status = "finished") => {
                    if (settled) return;
                    settled = true;
                    record.status = status;
                    record.pending.clear();
                    activeExecutions.delete(executionId);
                    await worker.terminate().catch(() => {});
                };
                worker.on("message", async (message) => {
                    if (message?.type === "host-call") {
                        record.pending.set(message.id, true);
                        try {
                            const { parent, value } = resolvePath(this.host, message.path);
                            if (typeof value !== "function") throw new TypeError(`Host operation ${message.path.join(".")} is not callable`);
                            const result = await Reflect.apply(value, parent, message.args || []);
                            worker.postMessage({ type: "host-result", id: message.id, result: serialize(result) });
                        } catch (error) {
                            try { worker.postMessage({ type: "host-result", id: message.id, error: errorRecord(error) }); }
                            catch (communicationError) { if (!settled) { await cleanup(); reject(communicationError); } }
                        } finally { record.pending.delete(message.id); }
                        return;
                    }
                    if (message?.type === "result" || message?.type === "error") {
                        await cleanup(message.type === "result" ? "finished" : "failed");
                        message.type === "result" ? resolve(message.result) : reject(reviveError(message.error));
                    }
                });
                worker.on("error", async (error) => { await cleanup("failed"); reject(error); });
                worker.on("exit", async (code) => {
                    if (!settled) { await cleanup("failed"); reject(new Error(`Worker exited unexpectedly with code ${code}`)); }
                });
            });
        } catch (error) {
            record.status = "failed";
            activeExecutions.delete(executionId);
            if (worker) await worker.terminate().catch(() => {});
            throw error;
        }
    }

    get active() { return [...activeExecutions.values()].map(({ worker, pending, ...record }) => ({ ...record, pendingRequests: pending.size })); }
}

function resolvePath(root, path) {
    if (!Array.isArray(path) || path.length === 0) throw new TypeError("Host operation path must not be empty");
    let parent = root;
    for (const segment of path.slice(0, -1)) {
        if (parent == null) throw new TypeError(`Cannot resolve host path ${path.join(".")}`);
        parent = parent[segment];
    }
    if (parent == null) throw new TypeError(`Cannot resolve host path ${path.join(".")}`);
    return { parent, value: parent[path[path.length - 1]] };
}

const worker = new WorkerManager();
export { WorkerManager };
export default worker;

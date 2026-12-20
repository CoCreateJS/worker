import Core, { runWorkerEndpoint } from "./core.js";
import { uid } from "@cocreate/utils";

export class ClientWorker extends Core {
    constructor(context) {
        super(context);
        this.sharedWorkers = new Set();
        this.syncWorker = undefined;
        this.clientId = context.clientId ?? context.id ?? context.client?.id ?? uid();
        this._onPageHide = () => {
            this.closeSync();
            for (const nativeWorker of [...this.sharedWorkers]) {
                try { nativeWorker.port.postMessage({ type: "disconnect", clientId: this.clientId }); } catch (_) {}
                nativeWorker.port.close();
            }
        };
        globalThis.addEventListener?.("pagehide", this._onPageHide);
    }

    createWorker(execution, limits) {
        if (execution.shared) {
            if (typeof SharedWorker === "undefined") throw new Error("SharedWorker is not supported in this browser");
            const options = { type: "module", name: String(execution.name || "cocreate-worker") };
            if (execution.extendedLifetime === true) options.extendedLifetime = true;
            const worker = new SharedWorker(new URL("./client.js", import.meta.url), options);
            this.sharedWorkers.add(worker);
            return worker;
        }
        if (typeof Worker === "undefined") throw new Error("Web Workers are unavailable in this environment");
        const options = { type: "module" };
        if (execution.name != null) options.name = String(execution.name);
        return new Worker(new URL("./client.js", import.meta.url), options);
    }

    prepareSync({ timeout = 5000 } = {}) {
        if (this.syncWorker) return this.syncWorker.ready;
        if (globalThis.crossOriginIsolated !== true || typeof SharedArrayBuffer !== "function")
            return Promise.reject(new Error("Synchronous execution requires cross-origin isolation"));
        if (!Number.isFinite(timeout) || timeout <= 0)
            return Promise.reject(new RangeError("Invalid worker preparation timeout"));

        let nativeWorker;
        try { nativeWorker = this.createWorker({ shared: false }, {}); }
        catch (error) { return Promise.reject(error); }

        const state = this.syncWorker = { worker: nativeWorker };
        state.ready = new Promise((resolve, reject) => {
            const cleanup = () => {
                clearTimeout(timer);
                nativeWorker.removeEventListener("message", onReady);
                state.cancel = undefined;
            };
            const fail = (error) => {
                cleanup();
                if (this.syncWorker === state) this.closeSync();
                reject(error);
            };
            const onReady = (event) => {
                if (event.data?.type !== "ready") return;
                nativeWorker.removeEventListener("message", onReady);
                import("./serialize.js").then(({ deserialize }) => {
                    if (this.syncWorker !== state) return;
                    cleanup();
                    state.deserialize = deserialize;
                    state.prepared = true;
                    resolve();
                }, fail);
            };
            const timer = setTimeout(() => fail(new Error("Worker preparation timed out")), timeout);
            state.cancel = fail;
            nativeWorker.addEventListener("message", onReady);
            const onFailure = () => {
                if (this.syncWorker !== state) return;
                if (state.prepared) this.closeSync();
                else fail(new Error("Worker preparation failed"));
            };
            nativeWorker.addEventListener("error", onFailure);
            nativeWorker.addEventListener("messageerror", onFailure);
            state.detach = () => {
                nativeWorker.removeEventListener("error", onFailure);
                nativeWorker.removeEventListener("messageerror", onFailure);
            };
        });
        return state.ready;
    }

    execute(config) {
        if (config?.worker?.sync === true) return this.executeSync(config);
        return super.execute(config);
    }

    executeSync(config) {
        const state = this.syncWorker;
        if (!state?.prepared) throw new Error("Synchronous execution requires awaiting worker.prepareSync()");
        if (this.syncExecuting) throw new Error("Synchronous worker execution is already active");
        this.syncExecuting = true;
        try {
            return this.runSync(config, state);
        } finally {
            this.syncExecuting = false;
        }
    }

    runSync(config, state) {
        const options = config.worker;
        if (options.shared || options.initialize != null || options.initializeData != null)
            throw new TypeError("Synchronous execution requires a dedicated worker without shared initialization");
        const execution = this.prepareExecution(config);
        const timeout = options.limits?.time ?? 1000;
        const capacity = options.capacity ?? 65536;
        if (!Number.isSafeInteger(capacity) || capacity < 1 || capacity > 16777216)
            throw new RangeError("Invalid synchronous result capacity");
        if (!state.memory || state.memory.bytes.length < capacity) {
            const buffer = new SharedArrayBuffer(8 + capacity);
            state.memory = { buffer, state: new Int32Array(buffer, 0, 2), bytes: new Uint8Array(buffer, 8), sent: false };
        }
        const memory = state.memory;
        Atomics.store(memory.state, 1, 0);
        Atomics.store(memory.state, 0, 0);
        const deadline = performance.now() + timeout;
        this.startExecution({ endpoint: state.worker, config }, {
            ...execution,
            sync: true,
            capacity,
            buffer: memory.sent ? undefined : memory.buffer
        });
        if (this.syncWorker !== state) throw new Error("Synchronous worker was closed during dispatch");
        memory.sent = true;
        let status;
        let polls = 0;
        while ((status = Atomics.load(memory.state, 0)) === 0) {
            if ((polls++ & 63) === 0 && performance.now() >= deadline) {
                this.closeSync();
                throw new Error("Synchronous worker execution timed out");
            }
        }
        if (status === 3) throw new RangeError("Synchronous result exceeds shared memory capacity");
        if (status === 4) throw new Error("Synchronous worker could not serialize the result");
        const length = Atomics.load(memory.state, 1);
        if ((status !== 1 && status !== 2) || length < 4 || length > capacity) {
            this.closeSync();
            throw new Error("Invalid synchronous worker response");
        }
        let result;
        try {
            result = state.deserialize(memory.bytes.subarray(0, length));
        } catch (error) {
            this.closeSync();
            throw error;
        }
        if (status === 2) throw result;
        return result;
    }

    closeSync() {
        const state = this.syncWorker;
        if (!state) return;
        this.syncWorker = undefined;
        state.cancel?.(new Error("Worker preparation cancelled"));
        state.detach?.();
        state.worker.terminate();
    }

    supportsLimit(name, workerConfig) {
        return name === "time" && workerConfig.shared !== true;
    }

    getEndpoint(worker) { return worker.port || worker; }

    startExecution(state, execution) {
        this.post(state.endpoint, {
            type: "execute",
            executionId: execution.executionId,
            clientId: state.config.clientId ?? this.clientId,
            script: execution.script,
            data: execution.data,
            initialize: execution.initialize,
            initializeData: execution.initializeData,
            ...(execution.sync ? {
                sync: true,
                capacity: execution.capacity,
                buffer: execution.buffer
            } : {})
        }, execution.transfer);
    }

    disconnectShared(worker) { this.sharedWorkers.delete(worker); }
}

const isSharedWorkerScope = typeof SharedWorkerGlobalScope !== "undefined" && globalThis instanceof SharedWorkerGlobalScope;
const isDedicatedWorkerScope = typeof WorkerGlobalScope !== "undefined" && globalThis instanceof WorkerGlobalScope && !isSharedWorkerScope;

if (isSharedWorkerScope) {
    globalThis.onconnect = (event) => {
        for (const port of event.ports) runWorkerEndpoint(port, null, "client", { shared: true });
    };
} else if (isDedicatedWorkerScope) {
    runWorkerEndpoint(globalThis, null, "client");
    setTimeout(() => globalThis.postMessage({ type: "ready" }), 0);
}

let worker;

export async function init(options) {
    if (options?.sync === true) {
        if (!worker) throw new Error("Synchronous initialization requires a browser worker instance");
        await worker.prepareSync(options);
    }
    return worker;
}

if (typeof window !== "undefined") {
    window.CoCreate ??= {};
    worker = window.CoCreate.worker instanceof ClientWorker
        ? window.CoCreate.worker
        : new ClientWorker(window.CoCreate);
}

export default typeof window !== "undefined" ? worker : ClientWorker;

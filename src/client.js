import Core, { runWorkerEndpoint } from "./core.js";
import { uid } from "@cocreate/utils";

const awaitExecutions = new WeakMap();

export class ClientWorker extends Core {
    constructor(context) {
        super(context);
        awaitExecutions.set(this, new Map());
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

    prepareSync(options) {
        if (this.syncLoading) return this.syncLoading.ready;
        if (this.syncModule) return this.syncModule.prepareSync.call(this, options);
        const { timeout = 5000 } = options ?? {};
        if (globalThis.crossOriginIsolated !== true || typeof SharedArrayBuffer !== "function")
            return Promise.reject(new Error("Synchronous execution requires cross-origin isolation"));
        if (!Number.isFinite(timeout) || timeout <= 0)
            return Promise.reject(new RangeError("Invalid worker preparation timeout"));

        const deadline = performance.now() + timeout;
        const loading = this.syncLoading = {};
        loading.ready = new Promise((resolve, reject) => {
            const finish = (error) => {
                clearTimeout(timer);
                if (this.syncLoading === loading) this.syncLoading = undefined;
                if (error) reject(error);
                else resolve();
            };
            loading.cancel = finish;
            const timer = setTimeout(() => {
                finish(new Error("Worker preparation timed out"));
                this.syncModule?.closeSync.call(this);
            }, timeout);
            import("./sync.js").then(module => {
                if (this.syncLoading !== loading) return;
                const remaining = deadline - performance.now();
                if (remaining <= 0) {
                    finish(new Error("Worker preparation timed out"));
                    return;
                }
                this.syncModule = module;
                return module.prepareSync.call(this, { timeout: remaining }).then(
                    () => finish(), finish
                );
            }).catch(finish);
        });
        return loading.ready;
    }

    execute(config) {
        if (config && Object.hasOwn(config, "await")) return this.executeAwait(config);
        if (config?.sync === true) return this.executeSync(config);
        return super.execute(config);
    }

    executeAwait(config) {
        const executions = awaitExecutions.get(this);
        const endpoint = this.syncWorker?.prepared && this.syncWorker.worker;
        if (!endpoint) throw new Error("Experimental await requires a prepared Worker");
        const timeout = config.limits?.time ?? 1000;
        if (!Number.isFinite(timeout) || timeout <= 0)
            throw new RangeError("Invalid await timeout");

        let id;
        do { id = uid(); } while (executions.has(id));
        const buffer = new SharedArrayBuffer(4);
        const signal = new Int32Array(buffer);
        const entry = { value: config.await, failed: false };
        executions.set(id, entry);

        const onMessage = async ({ data }) => {
            if (data?.type !== "await-resolve" || data.executionId !== id ||
                executions.get(id) !== entry) return;
            try {
                entry.value = await entry.value;
            } catch (error) {
                entry.failed = true;
                entry.value = error;
            }
            if (executions.get(id) === entry)
                endpoint.postMessage({ type: "await-complete", executionId: id });
        };

        endpoint.addEventListener("message", onMessage);
        // Observe rejection even if the bounded polling loop expires before
        // the host can service the resolution request.
        Promise.resolve(entry.value).catch(() => {});
        try {
            endpoint.postMessage({ type: "await-request", executionId: id, buffer });
            const deadline = performance.now() + timeout;
            while (Atomics.load(signal, 0) === 0) {
                if (performance.now() >= deadline)
                    throw new Error("Experimental await execution timed out");
            }
            if (entry.failed) throw entry.value;
            return entry.value;
        } finally {
            executions.delete(id);
            endpoint.removeEventListener("message", onMessage);
            endpoint.postMessage({ type: "await-cancel", executionId: id });
        }
    }

    executeSync(config) {
        if (!this.syncModule) throw new Error("Synchronous execution requires awaiting worker.prepareSync()");
        return this.syncModule.executeSync.call(this, config);
    }

    closeSync() {
        this.syncLoading?.cancel(new Error("Worker preparation cancelled"));
        this.syncModule?.closeSync.call(this);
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
    const awaitSignals = new Map();
    globalThis.addEventListener("message", ({ data }) => {
        if (data?.type === "await-request") {
            const { executionId, buffer } = data;
            if (!(buffer instanceof SharedArrayBuffer) || buffer.byteLength < 4) return;
            awaitSignals.set(executionId, new Int32Array(buffer, 0, 1));
            globalThis.postMessage({ type: "await-resolve", executionId });
        } else if (data?.type === "await-complete") {
            const signal = awaitSignals.get(data.executionId);
            if (!signal) return;
            awaitSignals.delete(data.executionId);
            Atomics.store(signal, 0, 1);
        } else if (data?.type === "await-cancel") {
            awaitSignals.delete(data.executionId);
        }
    });
    runWorkerEndpoint(globalThis, null, "client");
    setTimeout(() => globalThis.postMessage({ type: "ready" }), 0);
}

let worker;

export async function init(options = {
    sync: typeof window !== "undefined" &&
        globalThis.crossOriginIsolated === true &&
        typeof SharedArrayBuffer === "function"
}) {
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

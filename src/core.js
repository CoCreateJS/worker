import { uid } from "@cocreate/utils";

const activeState = new WeakMap();
const sharedInitialization = new WeakMap();
const sharedInitializationError = new WeakMap();
const sharedClients = new WeakMap();

export function serializeError(error) {
    return {
        name: error?.name || "Error",
        message: error?.message || String(error),
        stack: error?.stack
    };
}

export function deserializeError(value) {
    const error = new Error(value?.message || "Worker execution failed");
    error.name = value?.name || "Error";
    if (value?.stack) error.stack = value.stack;
    return error;
}

export function createHostProxy(request, workerClients) {
    const at = (path) => {
        const callable = (...args) => request(path, args);
        return new Proxy(callable, {
            get(_target, key) {
                if (key === "then" || key === "toJSON") return undefined;
                if (key === Symbol.toStringTag) return "CoCreateHostProxy";
                if (path.length === 0 && key === "workerClients") return workerClients;
                if (key === Symbol.toPrimitive) return () => `[CoCreate ${path.join(".")}]`;
                return at([...path, String(key)]);
            },
            apply(_target, _thisArg, args) { return request(path, args); }
        });
    };
    return at([]);
}

export function resolveOperation(context, path) {
    if (!Array.isArray(path) || path.length === 0) throw new TypeError("Host operation path must not be empty");
    let parent = context;
    for (const segment of path.slice(0, -1)) {
        if (parent == null) throw new TypeError(`Cannot resolve host operation ${path.join(".")}`);
        parent = parent[segment];
    }
    if (parent == null) throw new TypeError(`Cannot resolve host operation ${path.join(".")}`);
    const operation = parent[path[path.length - 1]];
    if (typeof operation !== "function") throw new TypeError(`Host operation ${path.join(".")} is not callable`);
    return { parent, operation };
}

function executionFunction(script, contextName) {
    const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
    return new AsyncFunction("data", contextName, script);
}

function sendRuntimeMessage(endpoint, message) {
    endpoint.postMessage(message);
}

async function writeSyncResult({ state, bytes }, capacity, result, status) {
    try {
        const { serialize } = await import("./serialize.js");
        const encoded = serialize(result);
        if (encoded.length > capacity || encoded.length > bytes.length) status = 3;
        else {
            bytes.set(encoded);
            Atomics.store(state, 1, encoded.length);
        }
    } catch {
        status = 4;
    }
    Atomics.store(state, 0, status);
}

function bindRuntimeEndpoint(endpoint, callback) {
    const receive = (event) => callback(event?.data ?? event);
    if (typeof endpoint.addEventListener === "function") {
        endpoint.addEventListener("message", receive);
        endpoint.start?.();
    } else if (typeof endpoint.on === "function") {
        endpoint.on("message", receive);
    } else {
        endpoint.onmessage = receive;
        endpoint.start?.();
    }
}

/**
 * Shared worker-side execution protocol used by Node workers and browser workers.
 * The endpoint belongs to one execution in dedicated mode, or one tab/port in shared mode.
 */
export function runWorkerEndpoint(endpoint, initialMessage, contextName, { shared = false } = {}) {
    let syncMemory;
    let requestNumber = 0;
    const pending = new Map();
    let clients = sharedClients.get(globalThis);
    if (!clients) sharedClients.set(globalThis, clients = new Map());

    const sendHostRequest = (executionId, clientId, path, args) => new Promise((resolve, reject) => {
        const id = `${executionId || clientId}:host:${++requestNumber}`;
        pending.set(id, { resolve, reject });
        try { sendRuntimeMessage(endpoint, { type: "host-call", id, executionId, clientId, path: path.map(String), args }); }
        catch (error) { pending.delete(id); reject(error); }
    });

    const workerClients = shared ? Object.freeze({
        ids: () => [...clients.values()].filter(Boolean),
        broadcast: (value, senderId) => clients.forEach((clientId, port) => port.postMessage({ type: "broadcast", value, clientId: senderId })),
        post: (targetId, value, senderId) => {
            const target = [...clients].find(([, clientId]) => clientId === targetId)?.[0];
            if (!target) throw new RangeError(`Unknown worker client ${targetId}`);
            target.postMessage({ type: "broadcast", value, clientId: senderId });
        }
    }) : undefined;

    async function execute(message) {
        const { executionId, clientId, script, data, initialize, initializeData, sync, buffer, capacity } = message;
        if (sync && buffer instanceof SharedArrayBuffer) {
            syncMemory = { state: new Int32Array(buffer, 0, 2), bytes: new Uint8Array(buffer, 8) };
        }
        const memory = sync ? syncMemory : undefined;
        if (sync && !memory) return;
        if (shared) clients.set(endpoint, clientId);
        const host = createHostProxy((path, args) => {
            if (sync) throw new Error("Synchronous worker execution cannot call the blocked host");
            return sendHostRequest(executionId, clientId, path, args);
        },
            shared ? Object.freeze({
                ids: workerClients.ids,
                broadcast: (value) => workerClients.broadcast(value, clientId),
                post: (targetId, value) => workerClients.post(targetId, value, clientId)
            }) : undefined);
        try {
            if (shared && initialize) {
                let initialization = sharedInitialization.get(globalThis);
                if (!initialization) {
                    const startup = executionFunction(initialize, contextName)(initializeData, host);
                    initialization = new Promise((resolve, reject) => {
                        let released = false;
                        startup.then(
                            () => { if (!released) { released = true; resolve(); } },
                            (error) => {
                                sharedInitializationError.set(globalThis, serializeError(error));
                                if (!released) { released = true; reject(error); }
                            }
                        );
                        // Let initialization start through its first await without waiting for a
                        // long-lived service promise returned by its script.
                        queueMicrotask(() => { if (!released) { released = true; resolve(); } });
                    });
                    sharedInitialization.set(globalThis, initialization);
                }
                await initialization;
                if (sharedInitializationError.has(globalThis)) throw deserializeError(sharedInitializationError.get(globalThis));
            } else if (sharedInitialization.has(globalThis)) {
                await sharedInitialization.get(globalThis);
                if (sharedInitializationError.has(globalThis)) throw deserializeError(sharedInitializationError.get(globalThis));
            }

            const result = await executionFunction(script, contextName)(data, host);
            if (sync) await writeSyncResult(memory, capacity, result, 1);
            else sendRuntimeMessage(endpoint, { type: "result", executionId, result });
        } catch (error) {
            if (sync) await writeSyncResult(memory, capacity, error, 2);
            else {
                try { sendRuntimeMessage(endpoint, { type: "error", executionId, error: serializeError(error) }); } catch (_) {}
            }
        }
    }

    bindRuntimeEndpoint(endpoint, (message) => {
        if (message?.type === "host-result") {
            const request = pending.get(message.id);
            if (!request) return;
            pending.delete(message.id);
            message.error ? request.reject(deserializeError(message.error)) : request.resolve(message.result);
            return;
        }
        if (message?.type === "disconnect") {
            clients.delete(endpoint);
            return;
        }
        if (message?.type === "execute") void execute(message);
    });

    if (initialMessage) void execute(initialMessage);
}

export default class Core extends Map {
    constructor(context) {
        super();
        if (!context || typeof context !== "object") throw new TypeError("Worker requires an application context object");
        this.context = context;
        activeState.set(this, new Map());
        this._messageListeners = new Set();
    }

    prepareExecution(config) {
        if (!config || typeof config !== "object" || Array.isArray(config)) throw new TypeError("worker.execute requires a payload object");
        if (!config.worker || typeof config.worker !== "object" || Array.isArray(config.worker)) throw new TypeError("worker.execute requires a worker object");
        const workerConfig = config.worker;
        if (typeof workerConfig.script !== "string") throw new TypeError("config.worker.script must be a string");
        const transfer = workerConfig.transfer ?? workerConfig.transferList ?? [];
        if (!Array.isArray(transfer)) throw new TypeError("config.worker.transfer must be an array of transferable objects");
        this.validateLimits(workerConfig.limits, workerConfig);

        const suppliedId = workerConfig.id;
        let id = suppliedId;
        if (id == null) {
            do { id = uid(); } while (this.has(id));
            workerConfig.id = id;
        } else {
            if ((typeof id !== "string" && typeof id !== "number") || id === "") throw new TypeError("config.worker.id must be a non-empty string or number");
            if (this.has(id)) throw new Error(`Worker execution id ${id} is already active`);
        }

        workerConfig.created ??= {};
        if (typeof workerConfig.created !== "object" || Array.isArray(workerConfig.created)) throw new TypeError("config.worker.created must be an object");
        workerConfig.created.on ??= config.timestamp ?? Date.now();
        workerConfig.created.by ??= config.userId ?? config.clientId ?? config.serverId ??
            this.context.userId ?? this.context.clientId ?? this.context.serverId ?? this.context.id;

        const execution = {
            executionId: id,
            script: workerConfig.script,
            data: workerConfig.data,
            initialize: workerConfig.initialize,
            initializeData: workerConfig.initializeData,
            shared: Boolean(workerConfig.shared),
            name: workerConfig.name,
            extendedLifetime: workerConfig.extendedLifetime,
            transfer
        };
        return execution;
    }

    async execute(config) {
        if (config?.worker?.sync === true)
            throw new Error("Synchronous execution is not supported in this worker environment");
        const execution = this.prepareExecution(config);
        const workerConfig = config.worker;
        const id = execution.executionId;
        const nativeWorker = this.createWorker(execution, workerConfig.limits || {});
        const state = { id, worker: nativeWorker, config, endpoint: null, pending: new Map(), settled: false, timer: null, resolve: null, reject: null };
        this.set(id, { worker: nativeWorker, config });
        activeState.get(this).set(id, state);

        const promise = new Promise((resolve, reject) => { state.resolve = resolve; state.reject = reject; });
        try {
            this.bindExecution(state);
            this.instrumentTermination(state);
            if (workerConfig.limits?.time != null) {
                state.timer = setTimeout(() => this.settle(state, false, new Error(`Worker execution ${id} exceeded its ${workerConfig.limits.time}ms time limit`)), workerConfig.limits.time);
                state.timer.unref?.();
            }
            this.startExecution(state, execution);
        }
        catch (error) { this.settle(state, false, error); }
        return promise;
    }

    validateLimits(limits = {}, workerConfig = {}) {
        if (limits == null) return;
        if (typeof limits !== "object" || Array.isArray(limits)) throw new TypeError("config.worker.limits must be an object");
        for (const key of ["time", "memory", "stack", "cpu"]) {
            const value = limits[key];
            if (value == null) continue;
            if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) throw new RangeError(`config.worker.limits.${key} must be a positive number`);
            if (!this.supportsLimit(key, workerConfig)) throw new Error(`The ${key} worker limit is not supported for this execution environment`);
        }
    }

    supportsLimit() { return false; }
    createWorker() { throw new Error("Worker platform implementation must create the native worker"); }
    startExecution() { throw new Error("Worker platform implementation must start execution"); }
    getEndpoint(worker) { return worker; }
    post(endpoint, message, transfer = []) { endpoint.postMessage(message, transfer); }

    bindExecution(state) {
        const endpoint = state.endpoint = this.getEndpoint(state.worker);
        const onMessage = (event) => this.receive(state, event?.data ?? event);
        const onFailure = (error) => this.settle(state, false, error?.error || error || new Error("Worker communication failed"));
        if (typeof endpoint.on === "function") {
            endpoint.on("message", onMessage);
            endpoint.on("error", onFailure);
            endpoint.on("messageerror", () => onFailure(new Error("Worker message could not be deserialized")));
            endpoint.on("exit", (code) => { if (!state.settled) onFailure(new Error(`Worker exited unexpectedly with code ${code}`)); });
        } else {
            endpoint.addEventListener?.("message", onMessage);
            endpoint.addEventListener?.("error", onFailure);
            endpoint.addEventListener?.("messageerror", () => onFailure(new Error("Worker message could not be deserialized")));
            endpoint.onerror = onFailure;
            endpoint.onmessageerror = () => onFailure(new Error("Worker message could not be deserialized"));
            endpoint.start?.();
        }
    }

    async receive(state, message) {
        if (!message) return;
        if (message.type === "broadcast") {
            for (const listener of this._messageListeners) {
                try { listener(message.value, message.clientId); } catch (_) {}
            }
            return;
        }
        if (message.type === "host-call") {
            state.pending.set(message.id, true);
            try {
                const { parent, operation } = resolveOperation(this.context, message.path);
                const result = await Reflect.apply(operation, parent, message.args || []);
                this.post(state.endpoint, { type: "host-result", id: message.id, result });
            } catch (error) {
                try { this.post(state.endpoint, { type: "host-result", id: message.id, error: serializeError(error) }); }
                catch (communicationError) { this.settle(state, false, communicationError); }
            } finally {
                state.pending.delete(message.id);
            }
            return;
        }
        if (message.executionId !== state.id) return;
        if (message.type === "result") this.settle(state, true, message.result);
        else if (message.type === "error") this.settle(state, false, deserializeError(message.error));
    }

    instrumentTermination(state) {
        const instrument = (target, method, terminateShared = false) => {
            if (!target || typeof target[method] !== "function") return;
            const original = target[method].bind(target);
            try {
                target[method] = (...args) => {
                    if (terminateShared) {
                        try { this.post(target, { type: "disconnect", clientId: state.config?.clientId ?? this.clientId ?? this.context.clientId ?? this.context.id }); } catch (_) {}
                    }
                    const result = original(...args);
                    const reason = new Error(`Worker execution ${state.id} was terminated`);
                    if (result && typeof result.then === "function") result.then(() => this.settle(state, false, reason), () => this.settle(state, false, reason));
                    else this.settle(state, false, reason);
                    if (terminateShared) this.disconnectShared(state.worker);
                    return result;
                };
            } catch (_) { /* Some native implementations expose non-writable lifecycle methods. */ }
        };
        instrument(state.worker, "terminate");
        if (state.worker?.port) instrument(state.worker.port, "close", true);
    }

    disconnectShared() {}

    settle(state, succeeded, value) {
        if (state.settled) return;
        state.settled = true;
        if (state.timer) clearTimeout(state.timer);
        state.pending.clear();
        activeState.get(this).delete(state.id);
        this.delete(state.id);
        if (!succeeded && !state.worker?.port && typeof state.worker?.terminate === "function") {
            try { state.worker.terminate(); } catch (_) {}
        } else if (succeeded && !state.worker?.port && typeof state.worker?.terminate === "function") {
            try { state.worker.terminate(); } catch (_) {}
        }
        succeeded ? state.resolve(value) : state.reject(value instanceof Error ? value : deserializeError(value));
    }

    onMessage(callback) {
        if (typeof callback !== "function") throw new TypeError("worker.onMessage requires a callback");
        this._messageListeners.add(callback);
        return () => this._messageListeners.delete(callback);
    }
}

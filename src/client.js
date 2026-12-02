let sharedInitializationPromise;

function errorRecord(error) {
    return { name: error?.name || "Error", message: error?.message || String(error), stack: error?.stack };
}
function reviveError(record) {
    const error = new Error(record?.message || "Worker execution failed");
    error.name = record?.name || "Error";
    if (record?.stack) error.stack = record.stack;
    return error;
}
function hostProxy(send, path = [], workers) {
    const callable = (...args) => send(path, args);
    return new Proxy(callable, {
        get(_target, key) {
            if (path.length === 0 && key === "workerClients") return workers;
            if (key === "then" || key === "toJSON") return undefined;
            if (key === Symbol.toStringTag) return "CoCreateHostProxy";
            if (key === Symbol.toPrimitive) return () => `[CoCreate ${path.join(".")}]`;
            return hostProxy(send, [...path, key]);
        },
        apply(_target, _thisArg, args) { return send(path, args); }
    });
}
function post(port, message) {
    try { port.postMessage(message); }
    catch (error) { throw error; }
}

class WorkerManager {
    constructor() {
        this.host = null;
        this.identity = globalThis.crypto?.randomUUID?.() || `${Date.now()}-${Math.random()}`;
        this.active = new Map();
        this.messageListeners = new Set();
        this.sharedConnections = new Map();
        this._onPageHide = () => {
            for (const [identity, connection] of this.sharedConnections) {
                try { connection.port.postMessage({ type: "disconnect" }); } catch (_) {}
                connection.port.close?.();
                this._connections.delete(connection);
                this.sharedConnections.delete(identity);
            }
        };
        globalThis.addEventListener?.("pagehide", this._onPageHide);
    }

    init(host) {
        if (!host || typeof host !== "object") throw new TypeError("worker.init(host) requires a host application instance");
        this.host = host;
        return this;
    }

    onMessage(callback) {
        if (typeof callback !== "function") throw new TypeError("worker.onMessage(callback) requires a function");
        this.messageListeners.add(callback);
        return () => this.messageListeners.delete(callback);
    }

    execute({ script, data, shared = false, name = "cocreate-worker", initialize, initializeData } = {}) {
        if (typeof script !== "string") return Promise.reject(new TypeError("worker.execute requires script to be a string"));
        if (!this.host) return Promise.reject(new Error("Worker is not initialized. Call worker.init(client) first."));
        if (typeof Worker === "undefined") return Promise.reject(new Error("Web Workers are unavailable in this environment"));
        if (shared && typeof SharedWorker === "undefined") return Promise.reject(new Error("SharedWorker is not supported in this browser"));
        let payload;
        try { payload = structuredClone({ script, data, initialize, initializeData }); }
        catch (error) { return Promise.reject(error); }
        const executionId = this.identity + ":" + (globalThis.crypto?.randomUUID?.() || `${Date.now()}-${Math.random()}`);
        const clientId = this.identity;
        const record = { executionId, workerId: shared ? `${name}:${globalThis.location?.origin || ""}` : executionId, type: shared ? "shared-worker" : "dedicated-worker", createdAt: Date.now(), status: "starting" };
        this.active.set(executionId, record);
        let port;
        let nativeWorker;
        try {
            if (shared) {
                const identity = `${name}:${new URL(import.meta.url).href}`;
                let connection = this.sharedConnections.get(identity);
                if (!connection) {
                    nativeWorker = new SharedWorker(new URL(import.meta.url), { type: "module", name });
                    port = nativeWorker.port;
                    port.start?.();
                    connection = { port, worker: nativeWorker, pending: new Map(), clientId };
                    this.sharedConnections.set(identity, connection);
                    this._attachPort(connection);
                } else {
                    port = connection.port;
                }
            } else {
                nativeWorker = new Worker(new URL(import.meta.url), { type: "module", name: `cocreate-${executionId}` });
                port = nativeWorker;
                this._attachPort({ port, worker: nativeWorker, pending: new Map(), clientId, dedicated: true });
            }
            const connection = shared ? this.sharedConnections.get(`${name}:${new URL(import.meta.url).href}`) : [...this._connections].find((candidate) => candidate.port === port);
            record.nativeWorker = nativeWorker || connection.worker;
            record.port = port;
            const promise = new Promise((resolve, reject) => {
                connection.pending.set(executionId, { resolve, reject, record, worker: nativeWorker || connection.worker });
                record.status = "running";
                try { post(port, { type: "execute", executionId, clientId, script, data, initialize, initializeData }); }
                catch (error) { connection.pending.delete(executionId); this.active.delete(executionId); reject(error); }
            });
            return promise.finally(() => {
                this.active.delete(executionId);
                if (!shared) {
                    nativeWorker.terminate();
                    this._connections.delete(connection);
                }
            });
        } catch (error) {
            this.active.delete(executionId);
            nativeWorker?.terminate?.();
            return Promise.reject(error);
        }
    }

    _connections = new Set();
    _attachPort(connection) {
        this._connections.add(connection);
        const receive = (event) => {
            const message = event.data;
            if (message?.type === "broadcast") {
                for (const listener of this.messageListeners) listener(message.value, message.clientId);
                return;
            }
            if (message?.type === "host-call") {
                this._invokeHost(connection, message);
                return;
            }
            const pending = connection.pending.get(message?.executionId);
            if (!pending) return;
            if (message.type === "result" || message.type === "error") {
                connection.pending.delete(message.executionId);
                pending.record.status = message.type === "result" ? "finished" : "failed";
                message.type === "result" ? pending.resolve(message.result) : pending.reject(reviveError(message.error));
            }
        };
        connection.port.addEventListener?.("message", receive);
        if (!connection.port.addEventListener) connection.port.onmessage = receive;
        connection.port.addEventListener?.("error", (event) => this._failConnection(connection, event.error || new Error(event.message || "Worker communication failed")));
        connection.port.addEventListener?.("messageerror", () => this._failConnection(connection, new Error("Worker message could not be deserialized")));
        connection.port.onerror = (event) => this._failConnection(connection, event.error || new Error(event.message || "Worker communication failed"));
        connection.port.onmessageerror = () => this._failConnection(connection, new Error("Worker message could not be deserialized"));
    }

    async _invokeHost(connection, message) {
        try {
            const { parent, value } = resolvePath(this.host, message.path);
            if (typeof value !== "function") throw new TypeError(`Host operation ${message.path.join(".")} is not callable`);
            const result = await Reflect.apply(value, parent, message.args || []);
            post(connection.port, { type: "host-result", id: message.id, result: structuredClone(result) });
        } catch (error) {
            try { post(connection.port, { type: "host-result", id: message.id, error: errorRecord(error) }); }
            catch (communicationError) { this._failConnection(connection, communicationError); }
        }
    }

    _failConnection(connection, error) {
        for (const [id, pending] of connection.pending) {
            pending.record.status = "failed";
            pending.reject(error);
            this.active.delete(id);
        }
        connection.pending.clear();
        if (connection.dedicated) connection.worker.terminate();
        else this.sharedConnections.delete([...this.sharedConnections].find(([, item]) => item === connection)?.[0]);
    }
}

function resolvePath(root, path) {
    if (!Array.isArray(path) || !path.length) throw new TypeError("Host operation path must not be empty");
    let parent = root;
    for (const segment of path.slice(0, -1)) {
        if (parent == null) throw new TypeError(`Cannot resolve host path ${path.join(".")}`);
        parent = parent[segment];
    }
    if (parent == null) throw new TypeError(`Cannot resolve host path ${path.join(".")}`);
    return { parent, value: parent[path.at(-1)] };
}

const manager = new WorkerManager();
export { WorkerManager };
export default manager;

// This module is also the native worker entry point, keeping the shared script URL stable.
const isSharedScope = typeof SharedWorkerGlobalScope !== "undefined" && globalThis instanceof SharedWorkerGlobalScope;
const isDedicatedScope = typeof WorkerGlobalScope !== "undefined" && globalThis instanceof WorkerGlobalScope && !isSharedScope;
if (isSharedScope) globalThis.onconnect = (event) => event.ports.forEach((port) => { port.start?.(); attachRuntimePort(port, true); });
if (isDedicatedScope) attachRuntimePort(globalThis, false);

function attachRuntimePort(port, shared) {
    const pendingHostCalls = new Map();
    let hostRequestId = 0;
    const connectedPorts = globalThis.__cocreateWorkerPorts || (globalThis.__cocreateWorkerPorts = new Map());
    if (shared) {
        connectedPorts.set(port, null);
        port.addEventListener?.("message", (event) => {
            if (event.data?.type === "disconnect") connectedPorts.delete(port);
        });
    }
    const sendHostRequest = (clientId, path, args) => new Promise((resolve, reject) => {
        const id = `host:${++hostRequestId}`;
        pendingHostCalls.set(id, { resolve, reject });
        try { port.postMessage({ type: "host-call", id, clientId, path: path.map(String), args }); }
        catch (error) { pendingHostCalls.delete(id); reject(error); }
    });
    const receive = async (event) => {
        const message = event.data;
        if (message?.type === "host-result") {
            const pending = pendingHostCalls.get(message.id);
            if (!pending) return;
            pendingHostCalls.delete(message.id);
            message.error ? pending.reject(reviveError(message.error)) : pending.resolve(message.result);
            return;
        }
        if (message?.type !== "execute") return;
        const { executionId, clientId, script, data, initialize, initializeData } = message;
        try {
            if (shared) connectedPorts.set(port, clientId);
            const workers = shared ? Object.freeze({
                ids: globalThis.workerClients.ids,
                broadcast: (value) => globalThis.workerClients.broadcast(value, clientId),
                post: (targetId, value) => globalThis.workerClients.post(targetId, value, clientId)
            }) : undefined;
            const api = hostProxy((path, args) => sendHostRequest(clientId, path, args), [], workers);
            if (shared && initialize && !sharedInitializationPromise) {
                const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
                sharedInitializationPromise = Promise.resolve().then(() => new AsyncFunction("data", "client", initialize)(initializeData, api));
            }
            if (sharedInitializationPromise) await sharedInitializationPromise;
            const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
            const result = await new AsyncFunction("data", shared ? "client" : "client", script)(data, api);
            port.postMessage({ type: "result", executionId, result });
        } catch (error) {
            try { port.postMessage({ type: "error", executionId, error: errorRecord(error) }); } catch (_) {}
        }
    };
    port.addEventListener?.("message", receive);
    if (!port.addEventListener) port.onmessage = receive;
    port.start?.();

    if (shared) {
        if (!globalThis.workerClients) Object.defineProperty(globalThis, "workerClients", { configurable: true, value: Object.freeze({
            ids: () => [...connectedPorts.values()].filter(Boolean),
            broadcast: (value, senderId) => connectedPorts.forEach((_, clientPort) => clientPort.postMessage({ type: "broadcast", value, clientId: senderId })),
            post: (clientId, value, senderId) => { const target = [...connectedPorts].find(([, id]) => id === clientId)?.[0]; if (!target) throw new RangeError("Unknown connected client"); target.postMessage({ type: "broadcast", value, clientId: senderId }); }
        }) });
    }
}

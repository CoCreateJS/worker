import Core, { runWorkerEndpoint } from "./core.js";
import { uid } from "@cocreate/utils";

export class ClientWorker extends Core {
    constructor(context) {
        super(context);
        this.sharedWorkers = new Set();
        this.clientId = context.clientId ?? context.id ?? context.client?.id ?? uid();
        this._onPageHide = () => {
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
            initializeData: execution.initializeData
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
    globalThis.addEventListener("message", (event) => {
        if (event.data?.type === "execute") runWorkerEndpoint(globalThis, event.data, "client");
    });
}

let worker;

export async function init() {
    return worker;
}

if (typeof window !== "undefined") {
    window.CoCreate ??= {};
    worker = window.CoCreate.worker instanceof ClientWorker
        ? window.CoCreate.worker
        : new ClientWorker(window.CoCreate);
}

export default typeof window !== "undefined" ? worker : ClientWorker;

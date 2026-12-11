import { Worker as NativeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import Core, { runWorkerEndpoint } from "./core.js";
import Forks from "./forks.js";

if (!isMainThread) runWorkerEndpoint(parentPort, workerData, "server");

export class ServerWorker extends Core {
    #configured = false;

    constructor(context) {
        super(context);
        this.forks = new Forks(context);
        this.threads = this;
    }

    configureForks(count) {
        if (!isMainThread) throw new Error("Server forks must be configured on the main thread");
        if (this.forks.size) throw new Error("Cannot reconfigure active server forks");
        this.forks.configureWorkers(count);
        this.context.workers = this.forks;
        this.#configured = true;
        return this;
    }

    async fork(count) {
        if (arguments.length || !this.#configured) this.configureForks(count);
        await this.forks.fork();
        return this.forks;
    }

    createWorker(execution, limits) {
        if (execution.shared) throw new Error("SharedWorker execution is only available in browser environments");

        const resourceLimits = {};
        if (limits.memory != null) resourceLimits.maxOldGenerationSizeMb = limits.memory;
        if (limits.stack != null) resourceLimits.stackSizeMb = limits.stack;

        const options = {
            workerData: {
                type: "execute",
                executionId: execution.executionId,
                script: execution.script,
                data: execution.data,
                initialize: execution.initialize,
                initializeData: execution.initializeData
            }
        };
        if (execution.transfer.length) options.transferList = execution.transfer;
        if (Object.keys(resourceLimits).length) options.resourceLimits = resourceLimits;
        if (execution.name != null) options.name = String(execution.name);
        return new NativeWorker(new URL("./server.js", import.meta.url), options);
    }

    supportsLimit(name) { return ["time", "memory", "stack"].includes(name); }

    startExecution() {
        // workerData starts the Node.js execution when the native worker is constructed.
    }
}

const instances = new WeakMap();

/**
 * Initializes the server Worker service for an application context.
 * Repeated calls for the same context return the same service instance.
 * @param {Object} context - The server context that Worker scripts can call through.
 * @returns {Promise<ServerWorker>} The initialized Worker service.
 */
export async function init(context) {
    if (!context || typeof context !== "object") {
        throw new TypeError("Worker.init requires an application context object");
    }

    let instance = instances.get(context);
    if (!instance) {
        instance = new ServerWorker(context);
        instance.configureForks(context.config?.get?.('worker.forks'));
        instances.set(context, instance);
    }

    return instance;
}

export default Object.freeze({ init });

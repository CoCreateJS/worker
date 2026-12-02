import { Worker as NativeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import Core, { runWorkerEndpoint } from "./core.js";

if (!isMainThread) runWorkerEndpoint(parentPort, workerData, "server");

export default class ServerWorker extends Core {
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

# CoCreate Worker

`@cocreate/worker` runs JavaScript through native Node.js Worker Threads, browser Dedicated Workers, and browser SharedWorkers. A shared `Core` extends JavaScript `Map`; environment-specific Worker classes inherit that registry and add native lifecycle support.

## Installation and initialization

```sh
npm install @cocreate/worker
```

The package entry is selected by the runtime: Node.js imports `src/server.js`, and browser builds import `src/client.js`.

```js
import Worker from "@cocreate/worker";

server.worker = await Worker.init(server); // Node.js
client.worker = new Worker(client); // Browser
```

The server entry exposes `Worker.init(context)`, which returns one Worker service per server context; repeated calls with the same context return that same instance. The browser entry keeps its separate client initialization contract. Host operations requested by worker scripts execute on the original application context; services are not initialized again in the worker.

## Server process forks

Node.js also supports persistent server processes through native cluster forks.
Configure process roles before initializing role-specific services, then fork after startup:

```js
server.worker = await Worker.init(server);
// Initialize primary/worker services using server.isPrimary and server.isWorker.
await server.worker.fork();
```

Configure the fork count with `worker: { forks: 4 }` (`worker.forks`). An omitted count or `0` runs in single-process mode. Positive integers specify an exact fork count. Negative integers subtract from available CPU parallelism (clamped to zero); `-0` uses all available CPUs. Use the string `"-0"` when configuration passes through JSON or environment serialization, which may otherwise lose the negative-zero sign.

Alternatively, `await server.worker.fork(4)` configures and starts four forks directly.
An omitted count defaults to available CPU parallelism; zero (or false) runs the primary
as a worker; negative counts subtract from available parallelism, clamped to zero.
Only the primary creates forks. The existing server entry point is executed in each fork.

`server.worker.forks` tracks persistent process records by numeric worker ID.
`server.worker.threads` is the existing execution Map (also accessible directly through
`server.worker.get(id)`). The two registries remain separate to avoid ID collisions.
Configuring forks exposes the process registry as `server.workers` for server services.
Calling `Worker.init(server)` without a count does not replace an existing server worker
registry until forks are configured. Existing thread execution is unchanged.

Forks retain the existing CoCreate server lifecycle integration (readiness, State,
awareness, respawn and graceful SIGTERM). No application IPC protocol is introduced.
The server entry point remains responsible for initializing its services.

## Execution payload

Call `execute()` with the standard CoCreate payload. `worker.script` is the only required execution property:

```js
const result = await server.worker.execute({
  execute: "worker.execute",
  timestamp: Date.now(),
  userId: "user-id",
  worker: {
    script: "return 10 * 20;",
    data: { value: 1 }
  }
}); // 200
```

The full payload is retained at `server.worker.get(id).config`, including additional application, socket, agent, and workflow properties. Missing IDs are generated with CoCreate's eight-character `uid()`. Duplicate active caller-supplied IDs reject. Missing `worker.created.on` and `worker.created.by` are filled from `timestamp` and the payload's user/client/server identity, then the initialized host context's identity. Existing creation metadata is preserved.

Scripts execute as async functions. Their input is available as `data`, and the host proxy is named `server` or `client`:

```js
const result = await server.worker.execute({
  execute: "worker.execute",
  worker: {
    script: "return await server.db.execute(data);",
    data: { execute: "object.read", array: "workflows" }
  }
});
```

Nested operations are resolved by dot path and invoked with their original method receiver. Concurrent host requests are correlated independently. Primitive, object, array, `undefined`, and Promise results are supported. Script errors, rejected Promises, host-operation errors, startup failures, and communication errors reject `execute()` with available error name, message, and stack.

## Map registry and native lifecycle

The Worker instance is the Map of active, unsettled executions:

```js
const entry = server.worker.get(id);
entry.worker; // Native Node Worker or browser Worker / SharedWorker
entry.config.worker.script;
entry.config.worker.created;
entry.config.worker.limits;

for (const [executionId, object] of server.worker) {
  console.log(executionId, object.config);
}
```

All normal Map methods and iteration are available. Registry records contain only `{ worker, config }`. An entry is removed once execution resolves, rejects, times out, or is externally terminated. Dedicated workers are terminated after settlement. `worker.terminate()` and SharedWorker `worker.port.close()` remain available on the native object; calling them settles affected executions and cleans the registry.

## Browser Dedicated and SharedWorkers

Browser execution uses a Dedicated Worker by default:

```js
await client.worker.execute({
  execute: "worker.execute",
  worker: { script: "return await client.send(data);", data: { action: "refresh" } }
});
```

Set `worker.shared` and provide a stable `worker.name` to connect same-origin contexts to the same native SharedWorker. Each call and tab has its own port and execution ID while using the shared worker environment.

```js
await client.worker.execute({
  execute: "worker.execute",
  worker: {
    shared: true,
    name: "socket",
    extendedLifetime: true,
    initialize: "globalThis.connections = new Map(); return new Promise(() => {});",
    script: "globalThis.connections.set(data.id, data.value); return globalThis.connections.size;",
    data: { id: "room", value: true }
  }
});
```

Shared initialization runs once per SharedWorker lifetime. Initialization begins before later executions proceed; a long-lived Promise returned by the initializer does not hold up those executions. Keep long-running services alive on SharedWorker globals and start them without awaiting their lifetime in the initializer. Shared scripts can use `client.workerClients.ids()`, `client.workerClients.post(clientId, value)`, and `client.workerClients.broadcast(value)`. On the page, `client.worker.onMessage(callback)` receives broadcast values and sender IDs. Closing one port disconnects that client and settles its executions without terminating the shared environment for other clients.

SharedWorker is browser-managed and is unavailable in some browsers or security contexts. Requests reject clearly when the API is missing. Dedicated workers are terminated after each execution; SharedWorkers live according to browser lifecycle rules and remain independent of individual execution completion.

## Transferable objects

Use `worker.transfer` to transfer native transferable objects; `worker.transferList` is accepted as a fallback. If both exist, `transfer` takes precedence.

```js
const buffer = new ArrayBuffer(1024);
const result = await server.worker.execute({
  worker: { script: "return data.byteLength;", data: buffer, transfer: [buffer] }
});
// result is 1024; buffer is detached in the original context.
```

The original execution config remains in the registry while active. Native transfer semantics apply: transferred resources may be detached from the config's original references. Inputs and outputs otherwise follow the native structured-clone rules.

## Execution limits

Limits are optional. Node.js maps `memory` and `stack` to native Worker resource limits. `time` is enforced by terminating a dedicated worker. Browser Dedicated Workers support an enforced `time` limit. SharedWorker execution rejects per-execution limits that could terminate or constrain unrelated clients. CPU limits are reserved in the payload but reject as unsupported until a measurement and enforcement mechanism exists.

```js
await server.worker.execute({
  worker: {
    script: "return data.value;",
    data: { value: 5 },
    limits: { time: 60000, memory: 256, stack: 4 }
  }
});
```

Unsupported constraints reject rather than implying enforcement. Without a configured time limit, script duration is determined by the script's own async lifecycle; a pending execution remains registered until it settles or is terminated.

## Isolation and service workers

Native Workers provide a separate JavaScript execution thread and global scope, but do not provide an operating-system security boundary. Node Worker Threads share the server process and its overall resource limits. Host methods are deliberately reachable through the proxy and retain host authority. Browser Workers retain browser origin restrictions.

`@cocreate/service-worker` remains independent and handles service worker registration, fetch interception, caching, offline functionality, and browser-managed background events.

## Package and development

- Node.js requires version 18.16 or newer for native Worker naming support.
- Browser builds require module Worker support; SharedWorker requires native SharedWorker support.
- Run tests with `npm test`.
- Repository: https://github.com/CoCreateJS/worker
- Documentation: https://cocreatejs.com/docs/worker

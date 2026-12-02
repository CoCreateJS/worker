# CoCreate Worker

`@cocreate/worker` runs JavaScript in native Node.js Worker Threads, browser Dedicated Workers, or browser SharedWorkers. Scripts receive their input as `data` and a proxy to the existing host application as `server` or `client`. Host methods execute in the original application process or tab; the worker does not initialize duplicate services.

## Installation

```sh
npm install @cocreate/worker
```

The default import selects `src/server.js` in Node.js and `src/client.js` in browser builds:

```js
import worker from "@cocreate/worker";
```

## Initialization

Initialize once with the existing host application object. CoCreate module composers can call `worker.init(server)` or `worker.init(client)` and expose the returned manager on that host.

```js
server.worker = worker.init(server); // Node.js
client.worker = worker.init(client); // Browser
```

## Execution

`execute()` accepts one object with `script` and optional structured-cloneable `data`. The script runs as an async function, so it may return a value, omit a return value, use `await`, or return a Promise.

```js
const sum = await server.worker.execute({
  script: "return data.a + data.b;",
  data: { a: 10, b: 20 }
}); // 30

const answer = await worker.execute({
  script: `const result = await server.db.execute(data); return result;`,
  data: { query: "..." }
});
```

Inside the script, the second argument is available as the named host proxy (`server` on Node.js, `client` in browsers). Nested method paths are resolved dynamically. Calls preserve the original method receiver, support concurrent requests, and return asynchronous results. Host exceptions are re-thrown in the worker with their name, message, and available stack.

The worker does not copy the host object into the worker. Each operation crosses an asynchronous message bridge and runs on the original host context. Arguments and return values must be structured-cloneable; functions, symbols, and cyclic data are rejected by native serialization.

## Browser workers

By default, each call creates a Dedicated Worker, which is terminated when the execution resolves or rejects:

```js
const result = await client.worker.execute({
  script: "return await client.send(data);",
  data: { action: "refresh" }
});
```

Set `shared: true` to connect to a SharedWorker. The name and stable module URL form its browser-managed identity, so tabs at the same origin using the same name connect to the same worker. Different names create independent shared workers.

```js
await client.worker.execute({
  shared: true,
  name: "socket",
  initialize: `globalThis.connections = new Map();`,
  script: `
    globalThis.connections.set(data.id, data.value);
    return globalThis.connections.size;
  `,
  data: { id: "one", value: true }
});
```

The first execution that supplies `initialize` runs it once for that SharedWorker lifecycle. Its `initializeData` is passed as `data` during initialization. Later initialization values are ignored; later `script` and `data` values execute normally. Shared state can live on `globalThis`. Shared scripts can use `client.workerClients.ids()`, `client.workerClients.post(clientId, value)`, and `client.workerClients.broadcast(value)` to address connected ports. The embedding page can receive broadcasts by registering `worker.onMessage(callback)`; the callback receives the value and originating client ID.

SharedWorker lifetime is controlled by the browser and remains independent of individual executions and tab closures. Ports are closed by the browser when their owning context exits. SharedWorker is unavailable in some browsers and contexts; requesting it there rejects with a clear unsupported-environment error.

## Long-running work and cleanup

Execution duration is controlled by the script and native runtime. There is no module timeout. A pending Promise keeps its Dedicated Worker alive until it settles. Dedicated workers are terminated after completion, rejection, or communication failure. Shared workers remain available according to browser lifecycle rules.

```js
await client.worker.execute({
  script: `await new Promise((resolve) => {
    const socket = new WebSocket(data.url);
    socket.addEventListener("close", resolve, { once: true });
    socket.addEventListener("error", () => { socket.close(); resolve(); }, { once: true });
  });`,
  data: { url: "wss://example.com" }
});
```

Compilation errors, rejected promises, host operation errors, serialization failures, communication errors, and unexpected worker exits reject the execution Promise. Ordinary script exceptions are isolated to the worker and do not throw on the host event loop.

## Isolation and resource limits

Worker Threads and browser Workers run JavaScript on a separate execution thread with a separate global scope. This reduces event-loop interference, but it is not an operating-system security sandbox. Node workers share the server process and its process-level memory and native resources; worker count and script resource use can affect the process. Host API access is intentionally available through the proxy and retains the host application's authority. Browser workers have browser-native origin and API restrictions. SharedWorkers additionally share one worker global scope among same-origin tabs.

## Service workers

`@cocreate/service-worker` remains separate. It handles service-worker registration, fetch interception, caching, offline behavior, and browser-managed background events. CoCreate Worker provides general JavaScript execution in Worker Threads, Dedicated Workers, and SharedWorkers.

## Compatibility

The server entry requires Node.js with `node:worker_threads` and structured clone support. Browser execution requires module Worker support. Shared execution additionally requires native `SharedWorker` support and suitable origin/security configuration.

## Links

- Documentation: https://cocreatejs.com/docs/worker
- Repository: https://github.com/CoCreateJS/worker
- Issues: https://github.com/CoCreateJS/worker/issues

// A page's Worker, for Node: enough of a DedicatedWorkerGlobalScope over
// `node:worker_threads` that a sandbox's server worker, and the storage worker
// it starts, run as they are, with no browser. The origin's private file system
// is not here, so a server started this way is one in memory.
import { readFile } from "node:fs/promises";
import { Worker as Thread, isMainThread, parentPort, workerData } from "node:worker_threads";

const event = (type, fields) => Object.assign(new Event(type, { cancelable: true }), fields);

export class Worker extends EventTarget {
  constructor(url) {
    super();
    this.thread = new Thread(new URL(import.meta.url), { workerData: { script: String(url) } });
    this.thread.on("message", ({ data, ports, uncaught }) => {
      this.dispatchEvent(uncaught === undefined ? event("message", { data, ports }) : event("error", { message: uncaught }));
    });
    this.thread.on("error", err => this.dispatchEvent(event("error", { message: err.message })));
  }
  postMessage(data, ports = []) { this.thread.postMessage({ data, ports }, ports); }
  terminate() { return this.thread.terminate(); }
}

if (!isMainThread && workerData?.script) {
  const scope = new EventTarget();
  globalThis.self = globalThis;
  globalThis.Worker = Worker;
  for (const name of ["addEventListener", "removeEventListener", "dispatchEvent"]) globalThis[name] = scope[name].bind(scope);
  globalThis.postMessage = (data, ports = []) => parentPort.postMessage({ data, ports }, ports);
  const http = globalThis.fetch;
  globalThis.fetch = async (url, init) => String(url).startsWith("file:")
    ? new Response(await readFile(new URL(url)), { headers: { "content-type": "application/wasm" } })
    : http(url, init);
  // As a browser has it: an error nobody handled here is the page's to hear of,
  // and a rejection is not.
  process.on("uncaughtException", err => {
    if (scope.dispatchEvent(event("error", { error: err, message: String(err?.message ?? err) }))) parentPort.postMessage({ uncaught: String(err?.message ?? err) });
  });
  process.on("unhandledRejection", reason => { scope.dispatchEvent(event("unhandledrejection", { reason })); });
  await import(workerData.script);
  parentPort.on("message", ({ data, ports }) => scope.dispatchEvent(event("message", { data, ports })));
}

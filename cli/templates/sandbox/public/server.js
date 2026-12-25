// The sandbox's server: this app, compiled for the browser, in the worker
// `@lesomnus/payday/sandbox` starts. It speaks the page protocol of
// `@lesomnus/grpc-dgram`'s wasm worker (`docs/worker-protocol.md` there), as
// payday's docs/conformance.md has it: one `start`, answered by one `ready` or
// `error` in the time it says, any number of `serve`, each carrying a
// MessagePort for one connection -- one per tab when the tabs share this server
// -- and the door it comes in by, and `exited` if the server goes later. A
// 0-byte message on a port is a goodbye.
//
// The database is SQLite in a worker of its own (`database.js`), which this
// worker starts and the page never sees. The start's `env` is read by the Rust
// side (`src/worker.rs`). The files are kept by this worker, which holds their
// directory until it is gone or closes the server.
import init, { AppServer } from "./pkg/app.js";

const GOODBYE = new Uint8Array(0);
const ports = new Set();
// The connections handed over before the server was up, and their doors.
const waiting = [];
let started = false;
let answered = false;
let gone = false;
let server;
let storage;

// Registered before anything is awaited: a module worker yields while it
// evaluates, and a `start` or `serve` posted then would be lost.
self.addEventListener("message", ev => {
  const msg = ev.data;
  const tag = typeof msg === "object" && msg !== null ? msg.drpc : undefined;
  if (tag === "start") {
    if (!started) {
      started = true;
      boot(msg);
    } else if (answered) {
      self.postMessage({ drpc: "error", message: "this worker already runs the sandbox server: a second one needs a worker of its own" });
    }
  } else if (tag === "serve") {
    const port = ev.ports?.[0];
    if (!port) return;
    if (gone) farewell(port);
    else if (answered) serve(port, msg.door);
    else waiting.push([port, msg.door]);
  }
});

// What nobody caught. Before the server is up it is a start that failed. After,
// a trap is the end of the module it was in, and the page is told by nothing
// else; any other error is of the one task it was thrown in.
self.addEventListener("error", ev => uncaught(ev, ev.error ?? Error(ev.message)));
self.addEventListener("unhandledrejection", ev => uncaught(ev, ev.reason));
function uncaught(ev, err) {
  if (answered && !(err instanceof WebAssembly.RuntimeError || err instanceof RangeError)) return;
  ev.preventDefault?.();
  died(err);
}

// What the Rust side calls as it panics (`src/worker.rs`), before its trap.
self.paydirtPanicked = message => died(Error(message));

// died is the module itself gone: nothing in it is called again.
function died(err) {
  server = undefined;
  fail(Error("the sandbox server failed: " + reason(err)));
}

async function boot({ app, env, readyTimeoutMs = 10_000 }) {
  const timer = readyTimeoutMs > 0
    ? setTimeout(() => fail(Error(`the sandbox server was not up within ${readyTimeoutMs} ms`)), readyTimeoutMs)
    : undefined;
  try {
    // A compiled module, or from an older page its URL.
    await init({ module_or_path: app });
    const nonce = new Uint32Array(1);
    do { crypto.getRandomValues(nonce); } while (!nonce[0]);
    const s = await AppServer.start(JSON.stringify(env ?? {}), nonce[0]);
    if (gone) { s.close(); return; }
    server = s;
    await database(s.storage());
    if (gone) return;
    answered = true;
    self.postMessage({ drpc: "ready" });
    for (const [port, door] of waiting.splice(0)) serve(port, door);
  } catch (err) {
    fail(err);
  } finally {
    clearTimeout(timer);
  }
}

// serve hands a connection to the server, by the door it was asked for. One the
// server does not have serves nothing: the goodbye ends the calls on it at once.
function serve(port, door = "") {
  let id;
  try {
    if (typeof door !== "string") throw Error("a door is named by a string");
    id = server.serve(port, door);
  } catch {
    farewell(port);
    return;
  }
  ports.add(port);
  port.addEventListener("message", ({ data }) => {
    if (data?.byteLength !== 0) return;
    ports.delete(port);
    server?.forget(id);
  });
}

// database starts the storage worker and answers once its database is open.
function database(config) {
  storage = new Worker(new URL("./database.js", import.meta.url), { type: "module", name: "paydirt-sqlite" });
  const channel = new MessageChannel();
  return new Promise((resolve, reject) => {
    const lost = err => { fail(err); reject(err); };
    storage.addEventListener("error", ev => {
      ev.preventDefault?.();
      lost(Error("the sandbox database worker failed" + (ev.message ? ": " + ev.message : "")));
    });
    storage.addEventListener("message", ({ data }) => {
      if (data?.paydirt === "ready") {
        self.paydirtQuery = query(channel.port1);
        resolve();
      } else if (data?.paydirt === "error") {
        lost(Error(data.message));
      }
    });
    storage.postMessage({ paydirt: "open", config }, [channel.port2]);
  });
}

function query(port) {
  return payload => new Promise((resolve, reject) => {
    const reply = new MessageChannel();
    const timeout = setTimeout(() => {
      reply.port1.close();
      reject(Error("database worker timed out"));
    }, 10000);
    reply.port1.onmessage = ({ data }) => {
      clearTimeout(timeout);
      reply.port1.close();
      if (data.error) reject(Error(data.error));
      else resolve(data.value);
    };
    port.postMessage({ payload }, [reply.port2]);
  });
}

// fail is the server gone, before it was up or after: every connection is told,
// then the page, once.
function fail(err) {
  if (gone) return;
  gone = true;
  for (const port of [...ports, ...waiting.map(([port]) => port)]) farewell(port);
  ports.clear();
  waiting.length = 0;
  // The files' directory and the database's, let go of for the next server.
  try { server?.close(); } catch { /* already closed */ }
  storage?.terminate();
  self.postMessage({ drpc: answered ? "exited" : "error", message: reason(err) });
  answered = true;
}

function farewell(port) {
  try { port.postMessage(GOODBYE); } catch { /* the peer is gone */ }
  try { port.close(); } catch { /* already closed */ }
}

function reason(err) {
  return err instanceof Error && err.message ? err.message : String(err);
}

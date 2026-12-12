// The sandbox's server: this app, compiled for the browser, in the worker
// `@lesomnus/payday/sandbox` starts. It speaks the page protocol of
// `@lesomnus/grpc-dgram`'s wasm worker (`protocol.ts` there): one `start`,
// answered by `ready` or `error`, then a `serve` carrying a MessagePort for
// every connection -- one per tab when the tabs share this server -- and
// `exited` if the server goes later. A 0-byte message on a port is a goodbye.
//
// The database is SQLite in a worker of its own (`database.js`), which this
// worker starts and the page never sees. The start's `env` is the server's
// configuration, read by the Rust side (`src/worker.rs`). The files are kept
// by this worker, which holds their directory until it is gone or closes the
// server.
import init, { AppServer } from "./pkg/app.js";

const GOODBYE = new Uint8Array(0);
const ports = new Set();
let started;
let server;
let answered = false;
let gone = false;

// Registered before anything is awaited: a module worker yields while it
// evaluates, and a `start` or `serve` posted then would be lost.
self.addEventListener("message", ev => {
  const msg = ev.data;
  const tag = typeof msg === "object" && msg !== null ? msg.drpc : undefined;
  if (tag === "start") {
    if (started) {
      if (answered) self.postMessage({ drpc: "error", message: "this worker already runs the sandbox server: a second one needs a worker of its own" });
      return;
    }
    started = boot(msg);
    started.then(
      () => { answered = true; self.postMessage({ drpc: "ready" }); },
      err => { answered = true; bury(); self.postMessage({ drpc: "error", message: reason(err) }); },
    );
  } else if (tag === "serve") {
    const port = ev.ports?.[0];
    if (!port) return;
    if (gone || !started) { farewell(port); return; }
    ports.add(port);
    started.then(server => {
      if (gone) { farewell(port); return; }
      let id;
      try {
        id = server.serve(port);
      } catch {
        ports.delete(port);
        farewell(port);
        return;
      }
      port.addEventListener("message", ({ data }) => {
        if (data?.byteLength !== 0) return;
        ports.delete(port);
        server.forget(id);
      });
    }, () => farewell(port));
  }
});

async function boot({ app, env, readyTimeoutMs }) {
  const up = (async () => {
    await init({ module_or_path: app });
    const nonce = new Uint32Array(1);
    do { crypto.getRandomValues(nonce); } while (!nonce[0]);
    const s = await AppServer.start(JSON.stringify(env ?? {}), nonce[0]);
    server = s;
    if (gone) bury();
    await database(s.storage());
    return s;
  })();
  if (!(readyTimeoutMs > 0)) return up;
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(Error(`the sandbox server was not up within ${readyTimeoutMs} ms`)), readyTimeoutMs);
  });
  try {
    return await Promise.race([up, late]);
  } finally {
    clearTimeout(timer);
  }
}

// database starts the storage worker and answers once its database is open.
function database(config) {
  const worker = new Worker(new URL("./database.js", import.meta.url), { type: "module", name: "paydirt-sqlite" });
  const channel = new MessageChannel();
  let open = false;
  return new Promise((resolve, reject) => {
    worker.addEventListener("error", ev => {
      ev.preventDefault?.();
      const err = Error("the sandbox database worker failed" + (ev.message ? ": " + ev.message : ""));
      if (open) exit(err); else reject(err);
    });
    worker.addEventListener("message", ({ data }) => {
      if (data?.paydirt === "ready") {
        open = true;
        self.paydirtQuery = query(channel.port1);
        resolve();
      } else if (data?.paydirt === "error") {
        worker.terminate();
        reject(Error(data.message));
      }
    });
    worker.postMessage({ paydirt: "open", config }, [channel.port2]);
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

// exit is the server gone after it was up: every connection is told, then the page.
function exit(err) {
  if (gone) return;
  bury();
  self.postMessage({ drpc: "exited", message: reason(err) });
}

function bury() {
  gone = true;
  for (const port of ports) farewell(port);
  ports.clear();
  // The files' directory, let go of for the next server.
  try { server?.close(); } catch { /* already closed */ }
}

function farewell(port) {
  try { port.postMessage(GOODBYE); } catch { /* the peer is gone */ }
  try { port.close(); } catch { /* already closed */ }
}

function reason(err) {
  return err instanceof Error && err.message ? err.message : String(err);
}

// The sandbox's database: SQLite in a worker the server worker (`server.js`)
// starts. It opens the database the server's configuration names -- in memory,
// or kept under the directory the page gave it -- and answers its queries. An
// `error` is that there is no database, whether it never opened or was lost.
import init, { AppDatabase } from "./pkg/storage.js";

const lost = message => self.postMessage({ paydirt: "error", message });
const reason = err => (err instanceof Error && err.message ? err.message : String(err));
// What the Rust side calls as it panics, before its trap.
self.paydirtPanicked = message => lost("the sandbox database failed: " + message);
self.addEventListener("unhandledrejection", ev => lost("the sandbox database failed: " + reason(ev.reason)));

self.addEventListener("message", async ({ data, ports: [service] }) => {
  if (data?.paydirt !== "open" || !service) return;
  try {
    await init();
    const db = await AppDatabase.open(data.config);
    service.onmessage = ({ data: { payload }, ports: [reply] }) => {
      try {
        reply.postMessage({ value: db.execute(payload) });
      } catch (err) {
        reply.postMessage({ error: String(err) });
        // A trap is the end of the module, and not of this query alone.
        if (err instanceof WebAssembly.RuntimeError || err instanceof RangeError) lost("the sandbox database failed: " + reason(err));
      } finally {
        reply.close();
      }
    };
    self.postMessage({ paydirt: "ready" });
  } catch (err) {
    lost(reason(err));
  }
});

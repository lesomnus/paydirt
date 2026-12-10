// The robot fixture's database worker, the twin of the generated app's: SQLite
// in memory, or kept under the directory the page gave the server.
import init, { Database } from "./pkg/paydirt_storage.js";

self.addEventListener("message", async ({ data, ports: [service] }) => {
  if (data?.paydirt !== "open" || !service) return;
  try {
    await init();
    const db = await Database.open(data.config);
    service.onmessage = ({ data: { payload }, ports: [reply] }) => {
      try {
        reply.postMessage({ value: db.execute(payload) });
      } catch (err) {
        reply.postMessage({ error: String(err) });
      } finally {
        reply.close();
      }
    };
    self.postMessage({ paydirt: "ready" });
  } catch (err) {
    self.postMessage({ paydirt: "error", message: err instanceof Error && err.message ? err.message : String(err) });
  }
});

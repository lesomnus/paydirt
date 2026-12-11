// The sandbox's database: SQLite in a worker the server worker (`server.js`)
// starts. It opens the database the server's configuration names -- in memory,
// or kept under the directory the page gave it -- and answers its queries.
import init, { AppDatabase } from "./pkg/storage.js";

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
      } finally {
        reply.close();
      }
    };
    self.postMessage({ paydirt: "ready" });
  } catch (err) {
    self.postMessage({ paydirt: "error", message: err instanceof Error && err.message ? err.message : String(err) });
  }
});

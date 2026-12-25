/**
 * This app's server, in the page.
 *
 * Almost all of it is `@lesomnus/payday/sandbox`, which loads the module,
 * starts the worker and answers with a Connect `Transport`. Which server that is
 * is in `descriptor.js`, and nothing else here knows what built it.
 *
 *     const box = await start()
 *     const client = createClient(SettingService, box.transport)
 *     await client.get(request, { headers: { authorization: "Plain @acme/admin" } })
 *
 * Who there is to call as, and the first rows, are the server's own
 * (`database/src/first.rs`). `Plain` is believed.
 *
 * A reload is a fresh server and a fresh database, unless the tabs share one:
 * `VITE_PAYDAY_SANDBOX=shared` in `.env.local`, or on the command line of
 * `npm run dev`. Then one tab runs the server, the others reach it through
 * that tab, and the database is kept in the browser, so closing every tab and
 * coming back finds what was written. `box.reset()`, from any tab, starts the
 * data again. See `Opts.mode` in `@lesomnus/payday/sandbox`.
 */
import { start as open } from "@lesomnus/payday/sandbox";
import { server } from "./descriptor.js";

const SHARED = import.meta.env?.VITE_PAYDAY_SANDBOX === "shared";

/**
 * start runs the server and answers with payday's `Sandbox`.
 *
 * `onProgress` is told how much of the module has arrived; `mode` overrides
 * the dev configuration, and `name` the server's.
 *
 * `env` is for a test of this server that starts it otherwise, by the names in
 * `paydirt::environment`, and no part of what a page may count on: bearer tokens
 * (`PAYDIRT_PRINCIPALS`), first rows in place of the server's (`PAYDIRT_SEEDS`),
 * a role policy (`PAYDIRT_POLICY`). In `shared` the tab that runs the server
 * starts it with its own `env`, so every tab should pass the same.
 */
export async function start({ env, onProgress, mode = SHARED ? "shared" : "tab", name } = {}) {
  const box = await open({
    ...server, // `server,` once a published @lesomnus/payday takes `start({ server })`
    mode,
    ...(name === undefined ? {} : { name }),
    ...(env === undefined ? {} : { env }),
    ...(onProgress === undefined ? {} : { onProgress }),
  });

  // A new generation is data this page knows nothing of: a reset, from this
  // tab or another, or a module rebuilt since. Starting the page again is the
  // simplest thing that is correct. A change of the tab that runs the server
  // keeps the generation and is a disconnection, nothing more.
  const seen = box.state.generation;
  box.watch(s => {
    if (s.generation !== undefined && s.generation !== seen) location.reload();
  });
  return box;
}

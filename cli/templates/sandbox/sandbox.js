/**
 * This app's server, in the page.
 *
 * Almost all of it is `@lesomnus/payday/sandbox`, which loads the module,
 * starts the worker and answers with a Connect `Transport`. What is left is
 * what payday cannot know: where this app's module and worker are, and what
 * its server starts with.
 *
 *     const box = await start({ env: { PAYDIRT_PRINCIPALS: JSON.stringify({ "dev-token": tenantHex }) } })
 *     const client = createClient(SettingService, box.transport)
 *
 * A reload is a fresh server and a fresh database, unless the tabs share one:
 * `VITE_PAYDAY_SANDBOX=shared` in `.env.local`, or on the command line of
 * `npm run dev`. Then one tab runs the server, the others reach it through
 * that tab, and the database is kept in the browser, so closing every tab and
 * coming back finds what was written. `box.reset()`, from any tab, starts the
 * data again. See `Opts.mode` in `@lesomnus/payday/sandbox`.
 */
import { start as open } from "@lesomnus/payday/sandbox";

const SHARED = import.meta.env?.VITE_PAYDAY_SANDBOX === "shared";

/**
 * start runs the server and answers with payday's `Sandbox`.
 *
 * `env` is what the server starts with, by the names the native server reads
 * (`paydirt::environment`): `PAYDIRT_PRINCIPALS`, a JSON map of bearer tokens
 * to hex tenant IDs, and `PAYDIRT_ACCOUNT_HEADER`; and, for what a native
 * server takes from `app.json` or a file, `PAYDIRT_SERVICE_NAME`,
 * `PAYDIRT_ALLOW_GENERAL_WRITES`, `PAYDIRT_POLICY` (a role policy, JSON) and
 * `PAYDIRT_SEEDS` (rows for an empty database, a JSON array of
 * `{entity, row}`). In `shared` the tab that runs the server starts it with
 * its own `env`, so every tab should pass the same.
 *
 * `onProgress` is told how much of the module has arrived; `mode` overrides
 * the dev configuration.
 */
export async function start({ env, onProgress, mode = SHARED ? "shared" : "tab", name } = {}) {
  const box = await open({
    url: "/pkg/app_bg.wasm",
    worker: "/server.js",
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

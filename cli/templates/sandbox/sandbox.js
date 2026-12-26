/**
 * This app's server, in the page.
 *
 * Almost all of this is `@lesomnus/payday/sandbox`. What is left is what payday
 * cannot know: what the page does when the data is not the data any more,
 * `follow`. Which server it is is `sandbox-server.js` beside it.
 *
 *     const box = await start()
 *     const client = createClient(SettingService, box.transport)
 *     await client.get(request, { headers: { authorization: "Plain @acme/admin" } })
 *
 * `box.transport` serves what the real server serves, so a screen that works
 * here works there, and `Patch` and `Apply` are refused on it unless app.json
 * opens them. `box.dev` is the same server and rows with the two open, for a
 * developer panel and a test's setup. It is on no real server, so the app's own
 * screens stay off it.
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

import { server } from "./sandbox-server.js";

const SHARED = import.meta.env["VITE_PAYDAY_SANDBOX"] === "shared";

/**
 * opts is how this app's sandbox starts, for whatever starts it: `start` below,
 * or payday's `SandboxScreen`. Which server it is is `server`'s to say, and
 * what the page wants of the start is said beside it.
 */
export const opts = {
  server,
  mode: SHARED ? "shared" : "tab",
};

/**
 * follow takes the page to its root when the data is not the data it started
 * on, and answers with what stops it.
 *
 * A new generation is data this page knows nothing of: a reset, from this tab
 * or another, or a module rebuilt since. Starting the page again is the
 * simplest thing that is correct, and at the root, since the URL can name a row
 * that is gone. A change of the tab that runs the server keeps the generation,
 * and is a disconnection and nothing more.
 */
export function follow(box) {
  const seen = box.state.generation;

  return box.watch((s) => {
    if (s.generation !== undefined && s.generation !== seen) location.replace(import.meta.env.BASE_URL);
  });
}

/**
 * start starts the server and answers with payday's `Sandbox`.
 *
 * `wants` is laid over `opts`, and says nothing of which server it is:
 * `onProgress` is told how much of the module has arrived, and `mode` is in
 * place of the dev configuration's.
 *
 * `env` in it is for a test of this server that starts it otherwise, by the
 * names in `paydirt::environment`, and no part of what a page may count on:
 * bearer tokens (`PAYDIRT_PRINCIPALS`), first rows in place of the server's
 * (`PAYDIRT_SEEDS`), a role policy (`PAYDIRT_POLICY`). In `shared` the tab that
 * runs the server starts it with its own `env`, so every tab should pass the
 * same.
 */
export async function start(wants = {}) {
  const box = await open({ ...opts, ...wants });

  follow(box);

  return box;
}

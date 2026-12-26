/**
 * This app's sandbox server, as a page starts one: `start({ server })`.
 *
 * It is the only file here that says which server that is, and the rest of the
 * page is the same whichever implementation built it. What the page wants of a
 * start -- a server per tab or one for them all, the progress -- is `opts` in
 * `sandbox.js`. What the worker and the module owe the page is in payday's
 * docs/conformance.md.
 */

/**
 * The server whose files are served under `base`, which ends in a slash: what
 * `build.sh` writes into `public/`, or for a page that starts this app's server
 * beside its own, where PAYDIRT_SANDBOX_OUT put them.
 */
export const at = base => ({
  // Which sandbox of the origin this is. Every dev server is `localhost:5173`,
  // so another app's shared sandbox is on this one's origin: by one name, a tab
  // of either reaches whichever server is up, and each starts the other's data
  // again. Changed, the data starts empty.
  name: "__APP_NAME__",

  // Served as it is, not bundled: it finds its modules beside itself.
  worker: `${base}server.js`,

  // The URL has no hash in it and is not to be given one: a rebuilt module is
  // noticed by asking this URL again.
  url: `${base}pkg/app_bg.wasm`,
});

export const server = at(import.meta.env?.BASE_URL ?? "/");

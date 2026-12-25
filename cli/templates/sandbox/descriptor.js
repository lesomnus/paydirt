// This app's sandbox server, for a page to start: `start({ server })`. It is all
// a page's code knows of what built the server (payday's docs/conformance.md).
//
// `name` is the app's, and its own among the sandboxes of an origin: what a
// shared one keeps is kept by it. The URLs stay the same from build to build.

/** The server whose files (`public/`) are served under `base`, which ends in a slash. */
export const at = base => ({
  name: "__APP_NAME__",
  worker: `${base}server.js`,
  url: `${base}pkg/app_bg.wasm`,
});

export const server = at(import.meta.env?.BASE_URL ?? "/");

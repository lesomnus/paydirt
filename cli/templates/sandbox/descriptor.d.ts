/**
 * What names this app's sandbox server to a page: payday's `Server`, written out
 * so that it needs no release of the page package that has the type.
 */
export interface Descriptor {
  /** The app's name, its own among the sandboxes of an origin. */
  readonly name: string;
  /** The URL of the script of the module worker that boots the server. */
  readonly worker: string;
  /** The URL of the main wasm module, the same from build to build. */
  readonly url: string;
}

/** The server whose files (`public/`) are served under `base`, which ends in a slash. */
export declare function at(base: string): Descriptor;

export declare const server: Descriptor;

import type { Transport } from "@connectrpc/connect";

/** How much of the main module has arrived. */
export interface Load {
  readonly loaded: number;
  /** 0 when it is not known. */
  readonly total: number;
  /** `cache` when these are the bytes kept from the last visit. */
  readonly from: "network" | "cache";
  /** Bytes per second so far. */
  readonly rate: number;
  /** Whether the module is kept for the next visit. */
  readonly keeping: boolean;
}

/** Where this tab stands with the server. */
export interface State {
  readonly role: "solo" | "leader" | "follower";
  readonly connected: boolean;
  /** Which data the server holds: another one is data this page knows nothing of. */
  readonly generation: string | undefined;
  /** Why the last server did not start or stopped, until one is up again. */
  readonly error: Error | undefined;
}

/** What this app's page uses of payday's `Sandbox`. */
export interface Sandbox {
  /** What a generated Connect client takes. */
  readonly transport: Transport;
  /** What payday's `AssetClient` takes in place of a server's address. */
  readonly assets: {
    readonly baseUrl: string;
    readonly fetch: (input: string, init?: any) => Promise<any>;
    readonly inPage: true;
  };
  /** False simulates a disconnected network, for this tab. */
  reachable: boolean;
  readonly state: State;
  /** Starts the data again, in every tab that shares it. */
  reset(): Promise<void>;
  /** Told every new state. Answers with what stops it. */
  watch(fn: (s: State) => void): () => void;
  close(): void;
}

export interface Options {
  /** For a test of this server: see `sandbox.js`. */
  env?: Record<string, string>;
  onProgress?: (v: Load) => void;
  mode?: "tab" | "shared";
  /** In place of the server's own. */
  name?: string;
}

/** Runs this app's server, and answers with payday's `Sandbox`. */
export declare function start(options?: Options): Promise<Sandbox>;

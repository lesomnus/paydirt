import type { Opts, Sandbox } from "@lesomnus/payday/sandbox";

export type { Load, Sandbox, State } from "@lesomnus/payday/sandbox";

/** How this app's sandbox starts: which server, and the mode of the dev configuration. */
export declare const opts: Opts;

/** Takes the page to its root on a new generation of data. Answers with what stops it. */
export declare function follow(box: Sandbox): () => void;

/**
 * Starts this app's server, and answers with payday's `Sandbox`: the app's
 * screens call through `transport`, and what only a developer does through `dev`.
 */
export declare function start(wants?: Omit<Opts, "server" | "url" | "worker" | "wasmExec">): Promise<Sandbox>;

import type { Server } from "@lesomnus/payday/sandbox";

/** The server whose files are served under `base`, which ends in a slash. */
export declare function at(base: string): Server;

/** This app's, served where the page's own files are. */
export declare const server: Server;

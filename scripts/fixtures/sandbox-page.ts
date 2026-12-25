// A page in TypeScript that starts this app's sandbox. Compiled in the app's
// sandbox/ by scripts/test-sandbox.sh, and never run.
import type { Load as PageLoad, Sandbox as PageSandbox, State as PageState } from "@lesomnus/payday/sandbox";
import { AssetClient } from "@lesomnus/payday/asset";
import type { Transport } from "@connectrpc/connect";
import { type Descriptor, at, server } from "./descriptor.js";
import { type Load, type Sandbox, type State, start } from "./sandbox.js";

// payday's `Server` (ts/src/sandbox/index.ts at 714a1431), which no published
// page package has yet.
interface Server {
  readonly name: string;
  readonly worker: URL | string;
  readonly url: URL | string;
  readonly wasmExec?: URL | string;
}
export const servers: Server[] = [server, at("/second/")];

type Is<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
// Each is what it says, and not `any`, which would be assignable to all of it.
export const exact: [
  Is<typeof server, Descriptor>,
  Is<ReturnType<typeof at>, Descriptor>,
  Is<Descriptor["worker"], string>,
  Is<Awaited<ReturnType<typeof start>>, Sandbox>,
  Is<Sandbox["transport"], Transport>,
] = [true, true, true, true, true];
// What the page package answers with is what sandbox.d.ts says of it.
export const load = (v: PageLoad): Load => v;
export const state = (v: PageState): State => v;
export const sandbox = (v: PageSandbox): Sandbox => v;

export async function page() {
  const box = await start({ mode: "shared", onProgress: v => console.log(v.loaded / v.total) });
  const stop = box.watch(s => console.log(s.generation));
  const files = new AssetClient({ ...box.assets, headers: { authorization: "Plain @acme/admin" } });
  await box.reset();
  stop();
  box.close();
  return files;
}
// @ts-expect-error a mode there is not
export const wrong = () => start({ mode: "other" });

// A page in TypeScript that starts this app's sandbox. Compiled in the app's
// sandbox/ by scripts/test-sandbox.sh, and never run.
import { type Sandbox, type Server, start as open, withHeaders } from "@lesomnus/payday/sandbox";
import { AssetClient } from "@lesomnus/payday/asset";
import type { Transport } from "@connectrpc/connect";
import { at, server } from "./sandbox-server.js";
import { follow, opts, start } from "./sandbox.js";

type Is<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
// Each is what it says, and not `any`, which would be assignable to all of it.
export const exact: [
  Is<typeof server, Server>,
  Is<ReturnType<typeof at>, Server>,
  Is<Awaited<ReturnType<typeof start>>, Sandbox>,
  Is<Sandbox["transport"], Transport>,
  Is<Sandbox["dev"], Transport>,
] = [true, true, true, true, true];

export async function page() {
  const box = await start({ mode: "shared", onProgress: v => console.log(v.loaded / v.total) });
  const stop = box.watch(s => console.log(s.generation));
  const headers = { authorization: "Plain @acme/admin" };
  const doors: Transport[] = [withHeaders(box.transport, headers), withHeaders(box.dev, headers)];
  const files = new AssetClient({ ...box.assets, headers });
  await box.reset();
  stop();
  box.close();
  return { doors, files };
}
// Started by payday's own `start`, this app's server and another one beside it.
export const both = async () => {
  const boxes = [await open(opts), await open({ server: at("/second/"), name: "second" })];
  return boxes.map(follow);
};
// @ts-expect-error a mode there is not
export const wrong = () => start({ mode: "other" });
// @ts-expect-error which server it is is not the page's to say
export const another = () => start({ worker: "/other.js" });

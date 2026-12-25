// A page on another origin, in headless Chromium, keeping a file in a bucket
// through tests/fleet/sdk.rs (PAYDIRT_SDK_S3) and its web listener
// (PAYDIRT_SDK_WEB): the page's AssetClient asks the server and PUTs the bytes
// to the bucket by the URL the store signed, a row's write takes the file,
// the client downloads it told where it is (`Accept: application/json`), and
// an <img> of its URL, admitted by a session cookie, is sent to the bucket by
// a 307. The bucket lets the page's origin PUT and GET (scripts/versitygw.sh
// cors).
//
// env: PAYDIRT_SDK_SERVER (the built sdk binary), PAYDIRT_SDK_S3, and
// PAYDIRT_S3_DIR, the directory scripts/versitygw.sh started the bucket in.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as listen } from "node:net";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { createServer } from "vite";
import { chromium } from "playwright";

const free = () => new Promise((ok, no) => { const s = listen(); s.listen(0, "127.0.0.1", () => { const { port } = s.address(); s.close(() => ok(port)); }); s.on("error", no); });
const page = `http://127.0.0.1:${await free()}`;
const bucket = /^(\w+:\/\/)[^@]*@([^/]+)\//.exec(process.env.PAYDIRT_SDK_S3 ?? "");
assert.ok(bucket, "PAYDIRT_SDK_S3 names no bucket");
const bucketOrigin = bucket[1] + bucket[2];
execFileSync(resolve("../scripts/versitygw.sh"), ["cors", process.env.PAYDIRT_S3_DIR, page], { stdio: "inherit" });

// The server, as payday's testsrv.ts starts one: it says where it listens.
const server = spawn(process.env.PAYDIRT_SDK_SERVER, [], { env: { ...process.env, PAYDIRT_SDK_WEB: page }, stdio: ["ignore", "pipe", "inherit"] });
// Also when the browser does not start: a server left behind keeps the caller's
// output open.
process.on("exit", () => server.kill());
const lines = createInterface({ input: server.stdout })[Symbol.asyncIterator]();
const said = [];
for (let i = 0; i < 3; i++) { const { value, done } = await lines.next(); assert.ok(!done, "the server said no address"); said.push(value); }
const web = `http://${said[2]}`;

const root = await mkdtemp(join(resolve("."), ".s3-page-"));
await writeFile(join(root, "index.html"), `<!doctype html><meta charset="utf-8"><script type="module" src="./page.js"></script>`);
await writeFile(join(root, "page.js"), `
import { AssetClient } from "@lesomnus/payday/asset";
const web = ${JSON.stringify(web)};
const admin = { authorization: "Plain @acme/admin" };
const rpc = async (method, body) => {
  const r = await fetch(web + "/" + method, { method: "POST", headers: { ...admin, "content-type": "application/json" }, body: JSON.stringify(body) });
  const t = await r.text();
  if (!r.ok) throw new Error(method + ": " + r.status + " " + t);
  return JSON.parse(t);
};
const uuid = b64 => { const h = Array.from(atob(b64), c => c.charCodeAt(0).toString(16).padStart(2, "0")).join(""); return [h.slice(0, 8), h.slice(8, 12), h.slice(12, 16), h.slice(16, 20), h.slice(20)].join("-"); };
// A PNG of one pixel, which an <img> decodes.
const PNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGD4DwABBAEAwS2OUAAAAABJRU5ErkJggg==";
window.run = async () => {
  const direct = [];
  const files = new AssetClient({ baseUrl: web, path: "/files/", headers: admin, directFetch: (u, i) => { direct.push([i?.method ?? "GET", u]); return fetch(u, i); } });
  const png = Uint8Array.from(atob(PNG), c => c.charCodeAt(0));
  const up = await files.upload(new File([png], "dot.png", { type: "image/png" }));
  const row = await rpc("app.RobotService/Add", { tenant: { alias: "acme" }, alias: "s3-page", manual: { name: "dot.png", mediaType: "image/png", ref: { digest: up.body.value.digest, size: String(up.body.value.size) } } });
  const kept = { name: row.manual.name, mediaType: row.manual.mediaType, body: { case: "ref", value: { digest: row.manual.ref.digest, size: BigInt(row.manual.ref.size), url: row.manual.ref.url } } };
  const got = new Uint8Array(await (await files.download(kept)).arrayBuffer());

  // Signed in by a cookie, which an <img> sends on its own.
  const holder = await rpc("app.HolderService/Get", { ref: { slug: { alias: "admin", tenant: { alias: "acme" } } } });
  const signed = await fetch(web + "/session", { method: "POST", credentials: "include", headers: { "content-type": "application/json" }, body: JSON.stringify({ Id: uuid(holder.id) }) });
  const img = new Image();
  img.src = files.url(kept);
  await img.decode();
  return { direct, url: row.manual.ref.url, same: got.length === png.length && got.every((v, i) => v === png[i]), signed: signed.status, width: img.naturalWidth, src: img.src };
};
window.ready = true;
`);
const vite = await createServer({ root, logLevel: "error", server: { host: "127.0.0.1", port: Number(new URL(page).port), strictPort: true } });
await vite.listen();
const browser = await chromium.launch();
try {
  const tab = await browser.newPage();
  const seen = [];
  tab.on("response", r => seen.push([r.request().method(), r.url(), r.status()]));
  tab.on("console", m => console.log("page:", m.text()));
  await tab.goto(page + "/");
  await tab.waitForFunction(() => window.ready === true);
  const v = await tab.evaluate(() => window.run());
  // Straight to the bucket: one PUT, then the GET the server said where to make.
  assert.deepEqual(v.direct.map(d => d[0]), ["PUT", "GET"], JSON.stringify(v));
  for (const [, u] of v.direct) assert.ok(u.startsWith(bucketOrigin + "/"), u);
  assert.ok(v.same, "the download is not what was uploaded");
  assert.equal(v.signed, 204);
  assert.equal(v.width, 1);
  // The <img>: 307 from the server, 200 from the bucket.
  const at = seen.findIndex(([m, u, s]) => m === "GET" && u === web + v.url && s === 307);
  assert.ok(at >= 0, JSON.stringify(seen));
  assert.ok(seen.slice(at).some(([m, u, s]) => m === "GET" && u.startsWith(bucketOrigin + "/") && s === 200), JSON.stringify(seen));
  console.log("s3 browser: a page on another origin sent a file to the bucket, wrote it on a row and read it back by JSON and by 307");
} finally {
  await browser.close();
  await vite.close();
  server.kill();
  await rm(root, { recursive: true, force: true });
}

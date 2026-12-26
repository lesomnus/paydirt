// What a sandbox server owes a page (payday's docs/conformance.md, sections 2-4),
// asked of a generated app's own worker in Node (`node-worker.mjs`): the messages,
// the doors, the credential and the first rows. What needs a browser -- the page
// package, tabs that share a server, data that is kept -- is in generated-browser.mjs.
import assert from "node:assert/strict";
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { create, createFileRegistry, fromBinary, fromJson } from "@bufbuild/protobuf";
import { BytesValueSchema, FileDescriptorProtoSchema, FileDescriptorSetSchema, file_google_protobuf_wrappers } from "@bufbuild/protobuf/wkt";
import { Code, createClient } from "@connectrpc/connect";
import { Conn } from "@lesomnus/grpc-dgram";
import { createDrpcTransport } from "@lesomnus/grpc-dgram/transport/connect";
import { PortTransport } from "@lesomnus/grpc-dgram/transport/port";
import { Worker } from "./node-worker.mjs";

const root = join(process.env.SANDBOX_PROJECT, "sandbox");
const files = join(root, "public");
const wasm = join(files, "pkg/app_bg.wasm");
const app = await WebAssembly.compile(await readFile(wasm));
const registry = createFileRegistry(fromBinary(FileDescriptorSetSchema, await readFile(join(files, "pkg/descriptors.binpb"))));
const delay = ms => new Promise(r => setTimeout(r, ms));
const within = (p, what, ms = 20_000) => Promise.race([p, delay(ms).then(() => { throw Error(`${what}: nothing in ${ms} ms`); })]);

// A server worker, and everything it said.
function run(script = pathToFileURL(join(files, "server.js"))) {
  const worker = new Worker(script);
  const said = [];
  let heard = () => {};
  worker.addEventListener("message", ({ data }) => { said.push(data); heard(); });
  worker.addEventListener("error", ({ message }) => { said.push({ uncaught: message }); heard(); });
  return {
    worker, said,
    start: msg => worker.postMessage({ drpc: "start", readyTimeoutMs: 60_000, ...msg }),
    // One connection, and a client of each service on it.
    connect(fields = {}) {
      const { port1, port2 } = new MessageChannel();
      let goodbye;
      const ended = new Promise(resolve => { goodbye = resolve; });
      port1.addEventListener("message", ({ data }) => { if (data?.byteLength === 0) goodbye(); });
      const transport = createDrpcTransport(new Conn(new PortTransport(port1)));
      worker.postMessage({ drpc: "serve", ...fields }, [port2]);
      return { ended, transport, port: port1, of: name => createClient(registry.getService(name), transport) };
    },
    async next(count = 1) {
      while (said.length < count) await within(new Promise(resolve => { heard = resolve; }), `message ${count} of the worker`, 90_000);
      return said[count - 1];
    },
    stop: () => worker.terminate(),
  };
}
const as = who => (who === undefined ? {} : { headers: { authorization: who } });
const admin = as("Plain @acme/admin");
const refused = (call, code, what, reason) => assert.rejects(within(call, what), e => {
  assert.equal(Code[e.code], code, `${what}: ${e}`);
  if (reason) assert(e.details.some(d => d.type === "google.rpc.ErrorInfo" && Buffer.from(d.value).includes(reason)), `${what}: ${JSON.stringify(e.details)}`);
  return true;
});
const alias = value => ({ key: { case: "alias", value } });
const id = value => ({ key: { case: "id", value } });
// The alias of each hit, and its type.
const found = res => res.hits.map(({ value }) => {
  const type = value.typeUrl.split("/").at(-1);
  return `${type} ${fromBinary(registry.getMessage(type), value.value).alias}`;
});
// The bytes at a file's own address, as a page reads them: over the bridge its calls travel
// (the page package's `sandbox/assets.ts`), which no `.proto` describes.
const bridge = createFileRegistry(create(FileDescriptorProtoSchema, {
  name: "payday/asset_bridge.proto", package: "payday", syntax: "proto3", dependency: ["google/protobuf/wrappers.proto"],
  service: [{ name: "AssetBridge", method: [{ name: "Fetch", inputType: ".google.protobuf.BytesValue", outputType: ".google.protobuf.BytesValue", clientStreaming: true, serverStreaming: true }] }],
}), name => (name === "google/protobuf/wrappers.proto" ? file_google_protobuf_wrappers : undefined)).getService("payday.AssetBridge");
async function read(conn, file, { headers }) {
  const head = { method: "GET", path: file.body.value.url, headers: { authorization: [headers.authorization] }, length: 0 };
  const ask = (async function* () { yield create(BytesValueSchema, { value: Buffer.from(JSON.stringify(head)) }); })();
  const parts = [];
  for await (const { value } of createClient(bridge, conn.transport).fetch(ask)) parts.push(Buffer.from(value));
  return { status: JSON.parse(parts[0]).status, body: Buffer.concat(parts.slice(1)).toString() };
}

// A descriptor is what `start({ server })` takes, and says where the files are.
{
  const { server, at } = await import(pathToFileURL(join(root, "sandbox-server.js")));
  assert.deepEqual(server, { name: process.env.SANDBOX_NAME, worker: "/server.js", url: "/pkg/app_bg.wasm" });
  assert.deepEqual(at("/second/"), { name: process.env.SANDBOX_NAME, worker: "/second/server.js", url: "/second/pkg/app_bg.wasm" });
  assert.equal(WebAssembly.Module.customSections(app, "paydirt.server").length, 1, "the main module says nothing of the server's other files");
}

// Started with nothing, on a module already compiled, among fields and messages nobody knows.
const box = run();
box.worker.postMessage({ hello: "there" });
box.worker.postMessage({ drpc: "something" });
box.start({ app, wasmExec: "/wasm_exec.js", entryPoint: "drpcServe", later: 1 });
const early = box.connect({ entryPoint: "drpcServe" });
assert.deepEqual(await box.next(), { drpc: "ready" });
const tenants = early.of("app.TenantService"), holders = early.of("app.HolderService");

// The first rows are the server's, and whoever `Plain` names is believed.
const acme = await tenants.get({ ref: alias("acme") }, admin);
assert.equal(acme.name, "Acme");
const slug = (tenant, name) => ({ key: { case: "slug", value: { tenant: alias(tenant), alias: name } } });
const holder = await holders.get({ ref: slug("acme", "admin") }, admin);
const hex = Buffer.from(holder.id).toString("hex");
const uuid = hex.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");
for (const who of [uuid, hex, uuid.toUpperCase(), `{${uuid}}`, `urn:uuid:${uuid}`, " @acme/admin ", "@ACME/Admin", "@ acme / admin"]) {
  assert.deepEqual((await holders.get({ ref: id(holder.id) }, as("Plain " + who))).id, holder.id, who);
}
const tenantId = Buffer.from(acme.id).toString("hex");
for (const who of [undefined, "Plain", "Plain  ", "plain @acme/admin", "Bearer @acme/admin", "Plain acme/admin", "Plain @acme", "Plain @acme/", "Plain @/admin",
  "Plain @acme/nobody", "Plain @nowhere/admin", "Plain @acme/admin#holder", "Plain @acme/admin#", "Plain URN:UUID:" + uuid, "Plain @acme/admin/x", "Plain " + tenantId, "Plain " + uuid.replace(/-/, ""), "Plain 0199c3f4-2a10-8abc-8a02-9f2e1c4d5b6a"]) {
  await refused(holders.get({ ref: id(holder.id) }, as(who)), "Unauthenticated", String(who));
}
console.log("Plain: @tenant/holder and an identifier are believed, and anybody else is nobody");

// What the deployment says of itself is what the sandbox answers.
assert.equal((await early.of("app.SettingService").get({ ref: alias("service") })).value, process.env.SANDBOX_SERVICE);

// Two doors on one server: general writes are closed on the one with no name.
const dev = box.connect({ door: "dev" }), unnamed = box.connect({ door: "" });
const rename = name => ({ ref: id(acme.id), name, dateUpdatedForce: true });
for (const [door, conn] of [["none", early], ["''", unnamed]]) {
  await refused(conn.of("app.TenantService").patch(rename("Closed"), admin), "Unimplemented", `Patch by door ${door}`, "METHOD_CLOSED");
  await refused(conn.of("app.HolderService").patch({ ref: id(holder.id), name: "x", dateUpdatedForce: true }, admin), "Unimplemented", `Patch by door ${door}`);
}
await refused(tenants.patch(rename("Closed")), "Unauthenticated", "a closed method, with no caller");
await refused(dev.of("app.TenantService").patch(rename("Closed")), "Unauthenticated", "dev, with no caller");
assert.equal((await dev.of("app.TenantService").patch(rename("Renamed"), admin)).name, "Renamed");
assert.equal((await tenants.get({ ref: id(acme.id) }, admin)).name, "Renamed");
for (const door of ["admin", "app", "Dev", 7]) {
  const none = box.connect({ door });
  const call = refused(none.of("app.SettingService").get({ ref: alias("service") }), "Unavailable", `door ${door}`);
  await within(Promise.all([none.ended, call]), `the goodbye of door ${door}`, 5_000);
}
// A verb the schema closes stays closed on `dev`, which opens Patch and Apply.
const gauge = await dev.of("app.GaugeService").add({ tenant: id(acme.id), alias: "first" }, admin);
for (const [door, conn] of [["none", early], ["dev", dev]]) {
  await refused(conn.of("app.GaugeService").erase(id(gauge.id), admin), "Unimplemented", `a closed Erase by door ${door}`, "METHOD_CLOSED");
}
await refused(dev.of("app.GaugeService").erase(id(gauge.id)), "Unauthenticated", "a closed Erase, with no caller");
assert.equal((await dev.of("app.GaugeService").patch({ ref: id(gauge.id), alias: "second", dateUpdatedForce: true }, admin)).alias, "second");
console.log("doors: general writes are closed on app and open on dev, over one server's data; another door is refused");

// A policy-free server gives its holders what it has, the trail and the stream included.
assert.deepEqual(found(await early.of("payday.ResourceService").search({ query: "sec" }, admin)), ["app.Gauge second"]);
const audits = await early.of("app.AuditService").list({}, admin);
assert(audits.items.some(v => Buffer.from(v.object ?? []).equals(Buffer.from(holder.id)) || v.action), "the trail is empty");
const events = early.of("payday.ResourceService").watch({}, admin)[Symbol.asyncIterator]();
const first = events.next();
await delay(200);
await dev.of("app.TenantService").patch(rename("Seen"), admin);
assert.equal((await within(first, "the resource stream")).value.method, "/app.TenantService/Patch");
const added = events.next();
await early.of("app.GaugeService").add({ tenant: id(acme.id), alias: "third" }, admin);
assert.equal((await within(added, "an added entity on the stream")).value.method, "/app.GaugeService/Add");
console.log("the trail and the resource stream are served to whom Plain names");

// The public set is one value for the calls and the stream (payday's
// TestThePageServesNobodyWhatItsPublicSetNames): nobody opens the stream, and is sent a
// note, whose Get the set names, and not the gauge written before it.
{
  const watched = early.of("payday.ResourceService").watch({}, { timeoutMs: 30_000 })[Symbol.asyncIterator]();
  const sent = watched.next();
  await delay(200);
  await early.of("app.GaugeService").add({ tenant: id(acme.id), alias: "unsent" }, admin);
  const note = await early.of("app.NoteService").add({ alias: "for-anybody" }, admin);
  const { value } = await within(sent, "a note for nobody");
  assert.equal(value.method, "/app.NoteService/Add");
  assert.deepEqual(fromBinary(registry.getMessage("app.Note"), value.value.value).id, note.id);
  assert.equal((await early.of("app.NoteService").get({ ref: id(note.id) })).alias, "for-anybody");
  await refused(early.of("app.NoteService").add({ alias: "by-nobody" }), "Unauthenticated", "a write of nobody's");
  await refused(early.of("app.GaugeService").get({ ref: id(gauge.id) }), "Unauthenticated", "a Get the set does not name");
  await watched.return?.();
  // Whom a call says it represents is nothing without a credential to say it with.
  const claimed = { headers: { "payday-presence": "a-reference" } };
  assert.equal((await early.of("app.NoteService").get({ ref: id(note.id) }, claimed)).alias, "for-anybody");
  await refused(early.of("app.GaugeService").get({ ref: id(gauge.id) }, claimed), "Unauthenticated", "a presence of nobody's");
}
console.log("nobody is served what the public set names, by a call and on the stream");

// A file written in the call (payday's TestThePageKeepsAFileWrittenInTheCall and
// TestThePageClaimsAFileInsideAColumn): kept by the page's store, wherever the row has it.
{
  const gauges = dev.of("app.GaugeService");
  const embedded = (text, name = "") => ({ body: { case: "embedded", value: Buffer.from(text) }, name });
  const added = await gauges.add({
    tenant: id(acme.id), alias: "with-files", manual: embedded("a manual, embedded", "manual.txt"), photos: [embedded("a photo, embedded")],
    picture: { original: { file: embedded("an original, embedded") }, variants: [{ file: embedded("a variant, embedded") }] },
  }, admin);
  const row = await gauges.get({ ref: id(added.id) }, admin);
  assert.equal(row.manual.name, "manual.txt");
  for (const [file, text] of [
    [row.manual, "a manual, embedded"], [row.photos[0], "a photo, embedded"],
    [row.picture.original.file, "an original, embedded"], [row.picture.variants[0].file, "a variant, embedded"],
  ]) {
    assert.equal(file.body.case, "ref", text);
    assert.equal(file.body.value.size, BigInt(text.length), text);
    assert.deepEqual(await within(read(dev, file, admin), text), { status: 200, body: text });
  }
  // A write inside such a column is refused by the gate, and not for being closed.
  const inside = fromJson(registry.getMessage("app.GaugeApplyRequest"), {
    ref: { id: Buffer.from(added.id).toString("base64") },
    patch: { delta: { entries: [{ path: { segments: [{ field: { name: "photos" } }] }, targets: { selectors: [{ key: { index: 0 } }] }, remove: {} }] } },
  }, { registry });
  await assert.rejects(within(gauges.apply(inside, admin), "a write inside a column"), e => {
    assert.equal(Code[e.code], "Unimplemented", String(e));
    assert.match(e.rawMessage, /set the whole field/);
    return !e.details.some(d => Buffer.from(d.value).includes("METHOD_CLOSED"));
  });
  // One nobody uploaded is refused at its place.
  const none = { body: { case: "ref", value: { digest: "sha256:" + "0".repeat(64) } } };
  await assert.rejects(within(gauges.add({ tenant: id(acme.id), alias: "without", picture: { variants: [{ file: none }] } }, admin), "a file nobody uploaded"), e => {
    assert.equal(Code[e.code], "FailedPrecondition", String(e));
    return e.details.some(d => Buffer.from(d.value).includes("picture.variants[0].file.ref.digest"));
  });
}
console.log("files written in a call are kept in the page, and read back from there");

// It goes: a panic in one call ends every connection, and then the page is told, once.
const idle = box.connect();
await idle.of("app.TenantService").get({ ref: alias("acme") }, admin);
await refused(early.of("app.SettingService").get({ ref: alias("panic") }), "Unavailable", "the call that panicked");
await within(Promise.all([early.ended, dev.ended, idle.ended]), "the goodbyes", 5_000);
const exited = await box.next(2);
assert.equal(exited.drpc, "exited");
assert.match(exited.message, /the sandbox server failed: panicked at .*asked to panic/s);
await within(box.connect().ended, "the goodbye of a server that is gone", 5_000);
await delay(300);
assert.equal(box.said.length, 2, JSON.stringify(box.said));
await box.stop();
console.log("a panic says goodbye on every port and is told as exited");

// An older page hands over a URL, and a test its own callers and rows.
{
  const tenant = Buffer.from("0199c3f42a108abc8a019f2e1c4d5b6a", "hex");
  const other = run();
  other.start({ app: pathToFileURL(wasm).href, env: {
    PAYDIRT_PRINCIPALS: JSON.stringify({ token: tenant.toString("hex") }),
    PAYDIRT_SEEDS: JSON.stringify([{ entity: "app.Tenant", row: { id: tenant.toString("base64"), alias: "seeded" } }]),
  } });
  assert.deepEqual(await other.next(), { drpc: "ready" });
  const conn = other.connect();
  assert.equal((await conn.of("app.TenantService").get({ ref: id(tenant) }, as("Bearer token"))).alias, "seeded");
  await refused(conn.of("app.TenantService").get({ ref: id(tenant) }, admin), "Unauthenticated", "a first row the test replaced");
  await other.stop();
}

// One policy on both doors (payday's TestThePagesDoorsHaveOnePolicy): what it refuses
// is refused before anything is said to be closed, by the transport or by the schema.
{
  const narrowed = run();
  const methods = ["/app.TenantService/Get", "/app.GaugeService/Add", "/app.GaugeService/Patch",
    "/app.NoteService/Add", "/app.NoteService/List", "/payday.ResourceService/Search"];
  narrowed.start({ app, env: { PAYDIRT_POLICY: JSON.stringify({
    roles: { "@acme/keeper": { methods } }, bindings: [{ role: "@acme/keeper", holder: "@acme/admin" }],
  }) } });
  assert.deepEqual(await narrowed.next(), { drpc: "ready" });
  const doors = { app: narrowed.connect(), dev: narrowed.connect({ door: "dev" }) };
  const tenant = await doors.app.of("app.TenantService").get({ ref: alias("acme") }, admin);
  const gauge = await doors.app.of("app.GaugeService").add({ tenant: id(tenant.id), alias: "first" }, admin);
  for (const [door, conn] of Object.entries(doors)) {
    const rename = { ref: id(tenant.id), name: "Refused", dateUpdatedForce: true };
    await refused(conn.of("app.TenantService").patch(rename, admin), "PermissionDenied", `a Patch the policy refuses by door ${door}`);
    await refused(conn.of("app.GaugeService").apply({ ref: id(gauge.id) }, admin), "PermissionDenied", `an Apply the policy refuses by door ${door}`);
    await refused(conn.of("app.GaugeService").erase(id(gauge.id), admin), "PermissionDenied", `a closed Erase the policy refuses by door ${door}`);
    await refused(conn.of("app.TenantService").patch(rename), "Unauthenticated", `a Patch with no caller by door ${door}`);
  }
  const patch = { ref: id(gauge.id), alias: "second", dateUpdatedForce: true };
  await refused(doors.app.of("app.GaugeService").patch(patch, admin), "Unimplemented", "a Patch the policy lets through", "METHOD_CLOSED");
  assert.equal((await doors.dev.of("app.GaugeService").patch(patch, admin)).alias, "second");
  // And it is what a search reads each type by (payday's TestThePageSearchesAsItsPolicySays).
  await doors.app.of("app.NoteService").add({ alias: "second-of-notes" }, admin);
  await refused(doors.app.of("app.GaugeService").list({}, admin), "PermissionDenied", "the List itself");
  const search = (more, conn = doors.app) => conn.of("payday.ResourceService").search({ query: "second", ...more }, admin);
  assert.deepEqual(found(await search({})), ["app.Note second-of-notes"]);
  await refused(search({ types: ["app.Gauge"] }), "PermissionDenied", "a search that names the type");
  await narrowed.stop();
}
console.log("a role policy is asked on both doors, before a method is said to be closed, and of each type a search reads");

// It does not come up: one error, in time, and nobody left waiting.
for (const [what, start, message] of [
  ["a start out of time", { app, readyTimeoutMs: 1 }, /not up within 1 ms/],
  ["rows the database refuses", { app, env: { PAYDIRT_SEEDS: '[{"entity":"app.Nothing","row":{}}]' } }, /Nothing/],
  ["what is no module", { app: new Uint8Array([1, 2, 3]) }, /./],
]) {
  const none = run();
  none.start(start);
  const conn = none.connect();
  const answer = await none.next();
  assert.equal(answer.drpc, "error", what);
  assert.match(answer.message, message, what);
  await within(conn.ended, what, 5_000);
  await delay(1_500);
  assert.equal(none.said.length, 1, `${what}: ${JSON.stringify(none.said)}`);
  await none.stop();
}
console.log("a start that fails is one error in time, with the goodbye on what was handed over");

// The storage module traps under a query: the server does not outlive it. The two
// scripts are the app's, and the modules behind them are not.
{
  const dir = await mkdtemp(join(tmpdir(), "paydirt-trap-"));
  try {
    await mkdir(join(dir, "pkg"));
    for (const file of ["server.js", "database.js"]) await cp(join(files, file), join(dir, file));
    await writeFile(join(dir, "package.json"), '{"type":"module"}');
    await writeFile(join(dir, "pkg/app.js"), `export default async () => {};
export class AppServer { static async start() { return new AppServer(); } storage() { return "{}"; } serve() { self.paydirtQuery("{}").catch(() => {}); return 1; } forget() {} close() {} }`);
    await writeFile(join(dir, "pkg/storage.js"), `export default async () => {};
export class AppDatabase { static async open() { return { execute() { throw new WebAssembly.RuntimeError("unreachable"); } }; } }`);
    const trapped = run(pathToFileURL(join(dir, "server.js")));
    trapped.start({ app });
    assert.deepEqual(await trapped.next(), { drpc: "ready" });
    const conn = trapped.connect();
    assert.deepEqual(await trapped.next(2), { drpc: "exited", message: "the sandbox database failed: unreachable" });
    await within(conn.ended, "the goodbye", 5_000);
    await trapped.stop();
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}
console.log("a trap in the storage module is told as exited");

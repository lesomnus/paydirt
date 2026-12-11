import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { cp,readFile,writeFile } from "node:fs/promises";
import { join,resolve } from "node:path";
import { createServer } from "vite";
import { chromium } from "playwright";

const root=join(process.env.CELL_PROJECT,"sandbox");
await cp(resolve("upstream/internal/apptest/ts/gen"),join(root,"test-client"),{recursive:true});
await cp(resolve("generated-notify.js"),join(root,"notify.js"));
await cp(resolve("generated-past.js"),join(root,"past.js"));
await cp(resolve("generated-past-ops.js"),join(root,"past-ops.js"));
await cp(resolve("generated-resource.js"),join(root,"resource.js"));
await cp(resolve("generated-account.js"),join(root,"account.js"));
await cp(resolve("generated-readings.js"),join(root,"readings.js"));
await cp(resolve("generated-request-streams.js"),join(root,"request-streams.js"));
await cp(resolve("generated-pair.js"),join(root,"pair.js"));
await cp(resolve("generated-query.js"),join(root,"query.js"));
await cp(resolve("generated-move.js"),join(root,"moves.js"));
await writeFile(join(root,"harness.js"),`
import { start } from "./sandbox.js";
import { fromBinary, createFileRegistry } from "@bufbuild/protobuf";
import {FileDescriptorSetSchema} from "@bufbuild/protobuf/wkt";
import { CellService, RobotService } from "./test-client/app/robot_svc_pb.ts";
import {createClient,createContextKey,createContextValues} from "@connectrpc/connect";
import {createDrpcTransport} from "@lesomnus/grpc-dgram/transport/connect";
import {accounts} from "./account.js";
// A resource watch says it is subscribed with a response header before any event. grpc-dgram's
// Connect transport resolves a server stream with its first message, so Connect's onHeader
// does not fire until then; this test reads the header off the drpc stream itself, on a
// connection of its own to the server this page runs, for the ResourceService client only
// (lesomnus/grpc-dgram#49).
const streamHeader=createContextKey(undefined);
const resourceHeaders=notify=>({contextValues:createContextValues().set(streamHeader,notify)});
function observed(conn){
  const ordinary=createDrpcTransport(conn);
  return {...ordinary,stream(method,signal,timeout,headers,input,context){
    const notify=context?.get(streamHeader);
    if(!notify)return ordinary.stream(method,signal,timeout,headers,input,context);
    return createDrpcTransport({newStream(desc,options){
      const stream=conn.newStream(desc,options);
      stream.header().then(md=>{if(md?.["paydirt-watch-ready"]?.includes("1"))notify();}).catch(()=>{});
      return stream;
    }}).stream(method,signal,timeout,headers,input,context);
  }};
}
export async function open(principals,withAccounts=false,restricted=false){
  const membership=accounts(Object.values(principals).slice(0,2));
  const env={PAYDIRT_PRINCIPALS:JSON.stringify(withAccounts?{...principals,...membership.principals}:principals),PAYDIRT_SERVICE_NAME:"paydirt",PAYDIRT_ALLOW_GENERAL_WRITES:"true"};
  if(withAccounts)env.PAYDIRT_SEEDS=JSON.stringify([...membership.seeds,membership.grant]);
  if(restricted)env.PAYDIRT_POLICY=JSON.stringify(membership.policy);
  // Shared, so the database is kept: the page reloads below and reads the row back.
  const sandbox=await start({mode:"shared",env});
  const conn=sandbox.sock.dial();
  const bytes=new Uint8Array(await (await fetch("./pkg/descriptors.binpb")).arrayBuffer());
  const registry=createFileRegistry(fromBinary(FileDescriptorSetSchema,bytes));const robot=registry.getService("app.RobotService");const holder=registry.getService("app.HolderService");
  const owned=name=>{const svc=registry.getService("app."+name+"Service");return svc && createClient(svc,sandbox.transport)};return {registry,resourceHeaders,resources:createClient(registry.getService("payday.ResourceService"),observed(conn)),robotService:robot,readings:owned("ComputedReading"),notification:owned("Notification"),accountNotification:owned("NotificationAccount"),event:owned("Event"),access:owned("Access"),fact:owned("Fact"),holder:holder && createClient(holder,sandbox.transport),typed:robot && createClient(robot,sandbox.transport),robots:createClient(RobotService,sandbox.transport),client:createClient(CellService,sandbox.transport),close:()=>{conn.close();sandbox.close()}};
}
`);
// What a page of the sandbox's contract is asked, from Playwright: one sandbox per page.
await writeFile(join(root,"pages.js"),`
import { start } from "./sandbox.js";
import { createClient } from "@connectrpc/connect";
import { CellService, RobotService } from "./test-client/app/robot_svc_pb.ts";
const key=id=>({key:{case:"id",value:Uint8Array.from(id)}});
const bytes=hex=>Uint8Array.from(hex.match(/../g),v=>parseInt(v,16));
const as=token=>({headers:{authorization:"Bearer "+token}});
const code=async call=>{try{return await call()}catch(e){return "code:"+e.code}};
let box,robots,cells,watching;
export async function boot(mode,env){
  box=await start({mode,env,name:"contract"});
  robots=createClient(RobotService,box.transport);cells=createClient(CellService,box.transport);
  return state();
}
export const state=()=>({role:box.state.role,connected:box.state.connected,generation:box.state.generation});
export const add=async(token,tenant,alias)=>Array.from((await robots.add({tenant:{key:{case:"id",value:bytes(tenant)}},alias},as(token))).id);
export const get=(token,id)=>code(async()=>(await robots.get({ref:key(id)},as(token))).alias);
export const cell=(token,id)=>code(async()=>(await cells.get({ref:key(id)},as(token))).alias);
export async function rename(token,id,alias){const row=await robots.get({ref:key(id)},as(token));await robots.patch({ref:key(id),alias,dateUpdated:row.dateUpdated},as(token))}
export async function watch(token,id){watching=robots.watch({filters:[{ref:key(id)}]},as(token))[Symbol.asyncIterator]();return (await watching.next()).value.items.map(v=>v.value?.alias)}
export const heard=async()=>(await watching.next()).value.items.map(v=>v.value?.alias);
export const reset=()=>box.reset();
export const close=()=>box.close();
export async function opfs(){const names=[];for await(const [name] of (await navigator.storage.getDirectory()).entries())names.push(name);return names.sort()}
// A worker that holds a file of the kept database's pool, as the server of a tab that just went can.
// It waits for the last server of this page to let go of it first.
export function hold(path,ms){
  const src="onmessage=async({data:[path,ms]})=>{let d=await navigator.storage.getDirectory();const parts=path.split('/').filter(Boolean),file=parts.pop();for(const p of parts)d=await d.getDirectoryHandle(p);const f=await d.getFileHandle(file);let h;for(let i=0;!h;i++){try{h=await f.createSyncAccessHandle()}catch(e){if(i>100)throw e;await new Promise(r=>setTimeout(r,50))}}postMessage('held');setTimeout(()=>h.close(),ms)}";
  const w=new Worker(URL.createObjectURL(new Blob([src],{type:"text/javascript"})));
  return new Promise((resolve,reject)=>{w.onerror=e=>reject(Error(e.message));w.onmessage=()=>resolve();w.postMessage([path,ms])});
}
`);
const server=await createServer({root,optimizeDeps:{entries:["index.html","harness.js","pages.js","request-streams.js"],exclude:["@lesomnus/grpc-dgram"]},server:{hmr:false,host:"127.0.0.1",port:0},logLevel:"error"});
let browser;
try{
  await server.listen();
  browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH});
  const page=await browser.newPage();
  page.on("pageerror",e=>console.error(e));
  const tenants=Object.fromEntries(Array.from({length:2},()=>{
    const b=randomBytes(16);b[0]=172;b[6]=128;b[8]=128;b[9]=1;return [randomBytes(16).toString("hex"),b.toString("hex")];
  }));
  await page.goto(server.resolvedUrls.local[0]);
  await page.locator("#read").click();
  await page.waitForFunction(()=>document.querySelector("#result")?.textContent==="fleet",{},{timeout:20000});
  await page.reload();
  const [[first,tenant],[second]]=Object.entries(tenants);
  const actor=Buffer.from(tenant,"hex");actor[9]=2;
  tenants.represented={tenant,actor:actor.toString("hex"),caller:actor.toString("hex"),caller_tenant:tenant};
  tenants["audit-review"]={tenant,methods:["/app.AccessService/*","/app.AuditService/*"]};
  tenants.reader={tenant,methods:["/app.RobotService/Get"]};
  const check=async({tenants,id,move,compareGo})=>{
    const {open}=await import("/harness.js");const app=await open(tenants,move);
    const [[a,tenant],[b,other]]=Object.entries(tenants);
    const opts=token=>({headers:{authorization:"Bearer "+token}});
    const key=b=>({key:{case:"id",value:b}});
    try{
      if(id){
        if(id.robot){
          const found=await app.robots.get({ref:key(Uint8Array.from(id.robot))},opts(a));
          if(found.cell?.id.join()!==id.destination.join())throw Error("Move lost on Worker restart");
        }
        return (await app.client.get({ref:key(Uint8Array.from(id.cell))},opts(a))).alias;
      }
      const bytes=Uint8Array.from(tenant.match(/../g),s=>parseInt(s,16));
      const cell=await app.client.add({tenant:key(bytes),alias:"dock"},opts(a));
      const ref=key(cell.id);
      const choice=(name,value)=>({case:name,value});
      await app.client.apply({ref,patch:{messageType:"app.Cell",delta:{entries:[{scope:choice("targets",{selectors:[{kind:choice("key",{kind:choice("field",{number:4})})}]}),kind:choice("assign",{value:{kind:choice("s","persisted")}})}]}}},opts(a));
      let code=0;
      try {await app.client.get({ref},opts(b))}catch(e){code=e.code}
      if(code!==5)throw Error("another tenant could reach the Cell");
      if(move){
        const {accountCases}=await import("/account.js");await accountCases(app.holder,app.typed,[tenant,other]);
        const {checkReadings}=await import("/readings.js");
        await checkReadings(app.readings);
        const {requestStreams}=await import("/request-streams.js");await requestStreams(app.typed,app.robotService,opts(a),compareGo);
        const {runPair}=await import("/pair.js");
        await runPair(app.typed,opts(a),bytes);
        const {operationCases}=await import("/past-ops.js");await operationCases(app.typed,app.event,app.fact,app.access,opts(a),opts(b),bytes);
        const {resourceCases}=await import("/resource.js");
        await resourceCases(app.registry,app.resources,app.client,app.typed,opts(a),opts(b),bytes,Uint8Array.from(other.match(/../g),v=>parseInt(v,16)),false,app.resourceHeaders);

        if(!(await app.typed.allowance({key:"fleet.browser",lock:true},opts(a))).allowsTwo || (await app.typed.allowance({key:"fleet.browser",lock:true},opts(b))).enabled)throw Error("entitlement tenant or limit mismatch");
        const {exerciseMove}=await import("/moves.js");
        const {queryScenario}=await import("/query.js");
        const report=await queryScenario(app.robots,bytes,opts(a));
        const {notificationCases}=await import("/notify.js");const actor=bytes.slice();actor[9]=2;
        await notificationCases(app.notification,app.accountNotification,bytes,actor,opts);
        const {pastScenario}=await import("/past.js"); report.past=await pastScenario({robot:app.robots,cell:app.client,event:app.event,fact:app.fact},bytes,opts(a));
        const otherBytes=Uint8Array.from(other.match(/../g),s=>parseInt(s,16));
        return {report,cell:Array.from(cell.id),...await exerciseMove(app.robots,app.client,opts(a),opts(b),opts("represented"),opts("reader"),bytes,otherBytes)};
      }
      return {cell:Array.from(cell.id)};
    }finally{app.close()}
  };
  const id=await page.evaluate(check,{tenants,compareGo:!!process.env.PAYDIRT_GO_CHECKOUT,move:process.env.PAYDIRT_TEST_MOVE==="1"});
  assert.equal(id.cell[9],10);
  if(id.report && process.env.PAYDIRT_GO_REFERENCE){
    assert.deepEqual(id.report,JSON.parse(await readFile(join(process.env.CELL_PROJECT,"query-reference.json"),"utf8")));
    console.log("Browser dRPC List and Watch match the Go reference");
  }
  if(process.env.PAYDIRT_TEST_MOVE==="1"){
    console.log(`Client streaming, live bidi, half-close and cancellation passed on ${process.env.PAYDIRT_GO_CHECKOUT ? "Go and Rust" : "Rust"} dRPC Workers.`);
    await page.evaluate(async tenants=>{
      const {open}=await import("/harness.js"),{accountCases}=await import("/account.js");
      const app=await open(tenants,true,true);
      try{await accountCases(app.holder,app.typed,Object.values(tenants).slice(0,2),true)}finally{app.close()}
    },tenants);
  }
  await page.reload();
  assert.equal(await page.evaluate(check,{tenants,id}),"persisted");
  console.log("Generated app served upstream CellService on dRPC and reloaded its SQLite row after both Workers restarted.");
  await contract(browser,server.resolvedUrls.local[0],Object.values(tenants).slice(0,2));
}finally{await browser?.close();await server.close()}

// The sandbox's contract (@lesomnus/payday/sandbox), against the generated Rust workers.
async function contract(browser,url,[tenant,other]){
  const principals={a:tenant,"a-too":tenant,b:other};
  // A Cell an empty database starts with, and one the same database is not given later.
  const seedId=(tag)=>{const b=Buffer.from(tenant,"hex");b[9]=10;b[15]=tag;return Array.from(b)};
  const seed=(tag,alias)=>({entity:"app.Cell",row:{id:Buffer.from(seedId(tag)).toString("base64"),tenant:{id:Buffer.from(tenant,"hex").toString("base64")},alias}});
  const env={PAYDIRT_PRINCIPALS:JSON.stringify(principals),PAYDIRT_ALLOW_GENERAL_WRITES:"true",PAYDIRT_SEEDS:JSON.stringify([seed(1,"seeded")])};
  const later={...env,PAYDIRT_SEEDS:JSON.stringify([seed(1,"seeded"),seed(2,"later")])};
  const open=async(ctx)=>{const page=await ctx.newPage();page.on("pageerror",e=>console.error(e));await page.goto(url);return page};
  const call=(page,name,...args)=>page.evaluate(async([name,args])=>(await import("/pages.js"))[name](...args),[name,args]);
  const until=async(page,f,what)=>{for(let i=0;i<200;i++){if(f(await call(page,"state")))return;await new Promise(r=>setTimeout(r,50))}throw Error(what)};

  // (1) tab: a reload is a fresh database, and nothing is written to the origin's private file system.
  {
    const ctx=await browser.newContext();const page=await open(ctx);
    assert.equal((await call(page,"boot","tab",env)).role,"solo");
    const id=await call(page,"add","a",tenant,"tab-row");
    assert.equal(await call(page,"get","a",id),"tab-row");
    await page.reload();await call(page,"boot","tab",env);
    assert.equal(await call(page,"get","a",id),"code:5","a reload in tab mode kept the database");
    assert.equal(await call(page,"cell","a",seedId(1)),"seeded");
    assert.deepEqual(await call(page,"opfs"),[],"tab mode wrote to OPFS");
    await ctx.close();
  }
  console.log("tab: a reload is a fresh, seeded database in memory");

  const ctx=await browser.newContext();
  let fetched=0;
  ctx.on("request",r=>{if(r.method()==="GET"&&new URL(r.url()).pathname==="/pkg/app_bg.wasm")fetched++});
  // (2) shared: two pages, one server; a write in one is read in the other, each as its own caller.
  const a=await open(ctx),b=await open(ctx);
  assert.equal((await call(a,"boot","shared",env)).role,"leader");
  assert.equal((await call(b,"boot","shared",env)).role,"follower");
  assert.equal(fetched,1,"a follower fetched the module");
  assert.equal(b.workers().length,0,"a follower started a worker");
  const id=await call(a,"add","a",tenant,"shared-row");
  assert.deepEqual(await call(a,"watch","a",id),["shared-row"]);
  assert.equal(await call(b,"get","a-too",id),"shared-row");
  assert.equal(await call(b,"get","b",id),"code:5","the follower's caller was not its own");
  await call(b,"rename","a-too",id,"renamed");
  assert.deepEqual(await call(a,"heard"),["renamed"],"the leader's watch did not hear the follower's write");
  assert.equal(await call(a,"get","a",id),"renamed","the leader's connection ended when the follower's began");
  console.log("shared: one server worker for two pages, each calling as its own caller");

  // (3) shared: every page closed, then one opened again finds the row, and an
  // environment with more seeds does not seed a database that has tables.
  await a.close();await b.close();
  const c=await open(ctx);
  assert.equal((await call(c,"boot","shared",later)).role,"leader");
  assert.equal(await call(c,"get","a",id),"renamed","the kept database lost the row");
  assert.equal(await call(c,"cell","a",seedId(1)),"seeded");
  assert.equal(await call(c,"cell","a",seedId(2)),"code:5","a kept database was seeded again");
  console.log("shared: the database outlived every page, and was not seeded again");

  // (4) shared: the leader goes, the follower takes over on the same data.
  const d=await open(ctx);
  assert.equal((await call(d,"boot","shared",env)).role,"follower");
  await c.close();
  await until(d,s=>s.role==="leader"&&s.connected,"the follower did not take over");
  assert.equal(await call(d,"get","a",id),"renamed","the new leader did not read the row");
  console.log("shared: a follower took over from a closed leader and read the row");

  // (5) reset() from a follower: both pages start again, on first-state data.
  const e=await open(ctx);
  const was=(await call(e,"boot","shared",env)).generation;
  const reloads=[d,e].map(p=>p.waitForEvent("load"));
  await call(e,"reset").catch(()=>{});
  await Promise.all(reloads);
  const states=[await call(d,"boot","shared",env),await call(e,"boot","shared",env)];
  assert.notEqual(states[0].generation,was);assert.equal(states[0].generation,states[1].generation);
  for(const p of [d,e]){
    assert.equal(await call(p,"get","a",id),"code:5","reset kept a row");
    assert.equal(await call(p,"cell","a",seedId(1)),"seeded","reset did not seed the new generation");
  }
  console.log("shared: reset() gave both pages first-state data");
  await ctx.close();

  // A kept database another worker still holds is asked for again, for a bounded time.
  {
    const ctx=await browser.newContext();const page=await open(ctx);
    const {generation}=await call(page,"boot","shared",env);
    await call(page,"close");
    const lock="/payday-sandbox/contract/"+generation+"/.lock";
    await call(page,"hold",lock,1500);
    assert.equal((await call(page,"boot","shared",env)).role,"leader");
    assert.equal(await call(page,"cell","a",seedId(1)),"seeded");
    await call(page,"close");
    await call(page,"hold",lock,9000);
    const refused=await page.evaluate(async env=>{try{await (await import("/pages.js")).boot("shared",env);return "started"}catch(e){return String(e)}},env);
    assert.match(refused,/held by another worker/,"a database held for good did not fail with what held it");
    await ctx.close();
  }
  console.log("shared: a held database was waited for, and one held too long failed saying so");
}

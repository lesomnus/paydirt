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
// The server's files again under a path of their own, as a second app's are on one page.
for(const f of ["server.js","database.js","pkg"])await cp(join(root,"public",f),join(root,"public/second",f),{recursive:true});
await writeFile(join(root,"harness.js"),`
import { start } from "./sandbox.js";
import { fromBinary, createFileRegistry } from "@bufbuild/protobuf";
import {FileDescriptorSetSchema} from "@bufbuild/protobuf/wkt";
import { CellService, RobotService, RobotListOrder } from "./test-client/app/robot_svc_pb.ts";
import {createClient} from "@connectrpc/connect";
import {accounts} from "./account.js";
export async function open(principals,withAccounts=false,restricted=false){
  const membership=accounts(Object.values(principals).slice(0,2));
  const env={PAYDIRT_PRINCIPALS:JSON.stringify(withAccounts?{...principals,...membership.principals}:principals),PAYDIRT_SERVICE_NAME:"paydirt",PAYDIRT_ALLOW_GENERAL_WRITES:"true"};
  if(withAccounts)env.PAYDIRT_SEEDS=JSON.stringify([...membership.seeds,membership.grant]);
  if(restricted)env.PAYDIRT_POLICY=JSON.stringify(membership.policy);
  // Shared, so the database is kept: the page reloads below and reads the row back.
  const sandbox=await start({mode:"shared",env});
  const bytes=new Uint8Array(await (await fetch("./pkg/descriptors.binpb")).arrayBuffer());
  const registry=createFileRegistry(fromBinary(FileDescriptorSetSchema,bytes));const robot=registry.getService("app.RobotService");const holder=registry.getService("app.HolderService");
  const owned=name=>{const svc=registry.getService("app."+name+"Service");return svc && createClient(svc,sandbox.transport)};return {registry,resources:createClient(registry.getService("payday.ResourceService"),sandbox.transport),robotService:robot,readings:owned("ComputedReading"),notification:owned("Notification"),accountNotification:owned("NotificationAccount"),event:owned("Event"),access:owned("Access"),fact:owned("Fact"),holder:holder && createClient(holder,sandbox.transport),typed:robot && createClient(robot,sandbox.transport),robots:createClient(RobotService,sandbox.transport),robotListOrder:RobotListOrder,client:createClient(CellService,sandbox.transport),close:()=>sandbox.close()};
}
`);
// What a page of the sandbox's contract is asked, from Playwright: one sandbox per page.
await writeFile(join(root,"pages.js"),`
import { start } from "./sandbox.js";
import { createClient } from "@connectrpc/connect";
import { CellService, RobotService } from "./test-client/app/robot_svc_pb.ts";
import { AssetClient } from "@lesomnus/payday/asset";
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
// Two apps' servers on one page, each started as a page starts it, on what is built into it:
// this app's, and it again as another app whose files are under a path of their own.
export async function pair(){
  const {start:open,withHeaders}=await import("@lesomnus/payday/sandbox");const {server,at}=await import("./sandbox-server.js");
  const admin={headers:{authorization:"Plain @acme/admin"}};
  const boxes=[await open({server,mode:"shared",env:{PAYDIRT_ALLOW_GENERAL_WRITES:"false"}}),await open({server:at("/second/"),name:"second",mode:"shared"})];
  const robots=boxes.map(b=>createClient(RobotService,b.transport));
  const count=()=>Promise.all(robots.map(async r=>(await r.list({},admin)).items.length));
  try{
    const before=await count();
    const row=await robots[0].add({tenant:{key:{case:"alias",value:"acme"}},alias:"only-here"},admin);
    const after=await count();
    const other=await code(async()=>(await robots[1].get({ref:key(row.id)},admin)).alias);
    // Its two doors: what the real server closes is refused on the app's, and open on dev's.
    const patch=(client,opts)=>code(async()=>(await client.patch({ref:key(row.id),alias:"by-dev",dateUpdated:row.dateUpdated},opts),(await robots[0].get({ref:key(row.id)},admin)).alias));
    const doors=[await patch(robots[0],admin),await patch(createClient(RobotService,withHeaders(boxes[0].dev,admin.headers)))];
    return {roles:boxes.map(b=>b.state.role),before,after,other,doors};
  }finally{for(const b of boxes)b.close()}
}
export const close=()=>box.close();
export async function opfs(){const names=[];for await(const [name] of (await navigator.storage.getDirectory()).entries())names.push(name);return names.sort()}
// The page's files (payday's AssetClient, given box.assets): each request travels the
// connection the calls take, to the handler the native server serves over HTTP.
const filesOf=token=>new AssetClient({...box.assets,headers:{authorization:"Bearer "+token}});
const named=e=>"code:"+(String(e).match(/\\[(\\w+)\\]/)?.[1]??String(e));
const sha=async b=>Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256",b)),v=>v.toString(16).padStart(2,"0")).join("");
// size random bytes, uploaded as token and written on a new robot: the robot, and the bytes' SHA-256.
export async function upload(token,tenant,alias,size){
  const b=new Uint8Array(size);for(let i=0;i<size;i+=65536)crypto.getRandomValues(b.subarray(i,Math.min(i+65536,size)));
  try{
    const manual=await filesOf(token).upload(new File([b],alias+".bin",{type:"application/x-test"}));
    const r=await robots.add({tenant:{key:{case:"id",value:bytes(tenant)}},alias,manual},as(token));
    return {robot:Array.from(r.id),sent:await sha(b),url:r.manual?.body.value.url};
  }catch(e){return named(e)}
}
// The SHA-256 of the file a robot holds, downloaded as token, or the code it was refused with.
// The file is kept, for a download of it once the robot is gone.
export async function download(token,id){
  try{const m=(await robots.get({ref:key(id)},as(token))).manual;self.__kept=m;return await sha(await (await filesOf(token).download(m)).arrayBuffer())}catch(e){return named(e)}
}
export async function downloadKept(token){try{return await sha(await (await filesOf(token).download(self.__kept)).arrayBuffer())}catch(e){return named(e)}}
// An upload of more than the server takes, asked by its size, or bytes sent with nothing asked.
export async function over(token,sent){
  const b=new Uint8Array((64<<20)+1);
  try{
    if(!sent){await filesOf(token).upload(b);return "uploaded"}
    const res=await box.assets.fetch(box.assets.baseUrl+"/files/",{method:"POST",headers:{"content-type":"application/octet-stream",authorization:"Bearer "+token},body:b});
    return res.status+" "+JSON.parse(await res.text()).code;
  }catch(e){return named(e)}
}
// An upload that holds its second chunk until the connection goes; ended() is how it ended.
let upEnded;
export async function hang(token){
  let reached;const half=new Promise(r=>{reached=r});
  const gated=(b,at)=>({size:b.size,type:b.type,slice:(s=0,e,t)=>gated(b.slice(s,e,t),at+s),arrayBuffer:async()=>{if(at>=65536&&b.size<=65536){reached();await new Promise(()=>{})}return b.arrayBuffer()}});
  upEnded=filesOf(token).upload(gated(new Blob([new Uint8Array(1<<20).fill(7)]),0)).then(()=>"uploaded",named);
  await half;
}
export const ended=()=>upEnded;
// The status a GET of a file's path is answered with, as token.
export async function fetched(token,url){try{return (await box.assets.fetch(box.assets.baseUrl+url,{headers:{authorization:"Bearer "+token}})).status}catch(e){return named(e)}}
export const reachable=v=>{box.reachable=v};
// What generation g of the sandbox "contract" keeps: its entries, its files' store's, and the sizes of the files it holds.
export async function kept(g){
  const names=async d=>{const out=[];for await(const [n] of d.entries())out.push(n);return out.sort()};
  try{
    const dir=await (await (await (await navigator.storage.getDirectory()).getDirectoryHandle("payday-sandbox")).getDirectoryHandle("contract")).getDirectoryHandle(g);
    const files=await dir.getDirectoryHandle("files"),data=await files.getDirectoryHandle("data");
    const sizes=[];for(const n of await names(data))sizes.push((await (await data.getFileHandle(n)).getFile()).size);
    return {top:(await names(dir)).filter(v=>v==="files"),store:await names(files),data:sizes.sort((a,b)=>a-b)};
  }catch(e){return String(e)}
}
export async function generations(){try{const out=[];for await(const [n] of (await (await (await navigator.storage.getDirectory()).getDirectoryHandle("payday-sandbox")).getDirectoryHandle("contract")).entries())out.push(n);return out.sort()}catch{return []}}
// A server worker started by hand on dir, whose start fails after it took the files (its
// database refuses the seeds), and is not terminated: whether another worker can then take
// the files' store, which the failed server let go of rather than holding it for the worker's life.
export async function failedStart(dir,env){
  const w=new Worker("/server.js",{type:"module"});
  try{
    const answer=await new Promise(resolve=>{w.onmessage=({data})=>{if(data?.drpc==="ready"||data?.drpc==="error")resolve(data)};w.postMessage({drpc:"start",app:new URL("/pkg/app_bg.wasm",location.href).href,env:{...env,PAYDAY_SANDBOX_DIR:dir}})});
    if(answer.drpc!=="error")return "started";
    // Taken by another worker, asked for a while as the next server would.
    const src="onmessage=async({data:path})=>{let d=await navigator.storage.getDirectory();const parts=path.split('/').filter(Boolean),file=parts.pop();for(const p of parts)d=await d.getDirectoryHandle(p);const f=await d.getFileHandle(file);for(let i=0;;i++){try{(await f.createSyncAccessHandle()).close();postMessage('let go');return}catch(e){if(i>60){postMessage('held: '+e.name);return}await new Promise(r=>setTimeout(r,50))}}}";
    const t=new Worker(URL.createObjectURL(new Blob([src],{type:"text/javascript"})));
    try{return await new Promise(resolve=>{t.onerror=e=>resolve("error: "+e.message);t.onmessage=({data})=>resolve(data);t.postMessage(dir+"/files/LOCK")})}finally{t.terminate()}
  }finally{w.terminate()}
}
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
        await resourceCases(app.registry,app.resources,app.client,app.typed,opts(a),opts(b),bytes,Uint8Array.from(other.match(/../g),v=>parseInt(v,16)),false);

        if(!(await app.typed.allowance({key:"fleet.browser",lock:true},opts(a))).allowsTwo || (await app.typed.allowance({key:"fleet.browser",lock:true},opts(b))).enabled)throw Error("entitlement tenant or limit mismatch");
        const {exerciseMove}=await import("/moves.js");
        const {queryScenario}=await import("/query.js");
        const report=await queryScenario(app.robots,app.robotListOrder,bytes,opts(a));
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
    // The page's files, in memory: up through the bridge, claimed by a row, and down again;
    // held to the limit; refused to a caller nobody knows; and cut by a disconnection.
    const file=await call(page,"upload","a",tenant,"tab-file",3<<20);
    assert.equal(typeof file,"object",String(file));
    assert.match(file.url,/^\/files\/[^/]+\/sha256:[0-9a-f]{64}$/);
    assert.equal(await call(page,"download","a",file.robot),file.sent);
    assert.equal(await call(page,"over","a",false),"code:resource_exhausted");
    assert.equal(await call(page,"over","a",true),"413 resource_exhausted");
    assert.equal(await call(page,"upload","nobody",tenant,"nobody-file",3),"code:unauthenticated");
    assert.equal(await call(page,"downloadKept","nobody"),"code:unauthenticated");
    await call(page,"hang","a");await call(page,"reachable",false);
    assert.equal(await call(page,"ended"),"code:unavailable","an upload in flight outlived the connection");
    await call(page,"reachable",true);
    assert.equal(await call(page,"downloadKept","a"),file.sent);
    await page.reload();await call(page,"boot","tab",env);
    assert.equal(await call(page,"get","a",id),"code:5","a reload in tab mode kept the database");
    assert.equal(await call(page,"cell","a",seedId(1)),"seeded");
    assert.deepEqual(await call(page,"opfs"),[],"tab mode wrote to OPFS");
    await ctx.close();
  }
  console.log("tab: a reload is a fresh, seeded database in memory, and the files go up and down through the bridge");

  // The server a page starts with nothing to say: its own callers and first rows. And two on one page.
  {
    const ctx=await browser.newContext();const page=await open(ctx);
    assert.deepEqual(await call(page,"pair"),{roles:["leader","leader"],before:[0,0],after:[1,0],other:"code:5",doors:["code:12","by-dev"]});
    await ctx.close();
  }
  console.log("shared: two servers of two names on one page, each with its own callers, rows and data");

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
  // A file from the follower: through the leader to its server, admitted as the follower's caller.
  const file=await call(b,"upload","a-too",tenant,"shared-file",3<<20);
  assert.equal(typeof file,"object",String(file));
  assert.equal(await call(b,"download","a-too",file.robot),file.sent);
  assert.equal(await call(a,"download","a",file.robot),file.sent);
  assert.equal(await call(b,"over","a-too",false),"code:resource_exhausted");
  assert.equal(await call(b,"upload","nobody",tenant,"nobody-file",3),"code:unauthenticated");
  console.log("shared: one server worker for two pages, each calling as its own caller, a follower's file through the leader");

  // (3) shared: every page closed, then one opened again finds the row, and an
  // environment with more seeds does not seed a database that has tables.
  await a.close();await b.close();
  const c=await open(ctx);
  assert.equal((await call(c,"boot","shared",later)).role,"leader");
  assert.equal(await call(c,"get","a",id),"renamed","the kept database lost the row");
  assert.equal(await call(c,"cell","a",seedId(1)),"seeded");
  assert.equal(await call(c,"cell","a",seedId(2)),"code:5","a kept database was seeded again");
  // And the file, in the generation's directory beside the database: taken again by the new server.
  assert.equal(await call(c,"download","a",file.robot),file.sent,"the kept files lost the bytes");
  const generation=(await call(c,"state")).generation;
  assert.deepEqual(await call(c,"kept",generation),{top:["files"],store:["LOCK","blob","data","refs"],data:[3<<20]});
  console.log("shared: the database and the files outlived every page, and were not seeded again");

  // (4) shared: the leader goes, the follower takes over on the same data.
  const d=await open(ctx);
  assert.equal((await call(d,"boot","shared",env)).role,"follower");
  // An upload in flight when the leader goes ends unavailable, and is not sent again.
  await call(d,"hang","a");
  await c.close();
  assert.equal(await call(d,"ended"),"code:unavailable","an upload outlived the leader");
  await until(d,s=>s.role==="leader"&&s.connected,"the follower did not take over");
  assert.equal(await call(d,"get","a",id),"renamed","the new leader did not read the row");
  assert.equal(await call(d,"download","a",file.robot),file.sent,"the new leader did not read the file");
  console.log("shared: a follower took over from a closed leader and read the row and the file");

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
    assert.equal(await call(p,"fetched","a",file.url),404,"reset kept a file");
  }
  // The old generation's directory went, files and all; the new one has a store of its own, empty.
  assert.deepEqual(await call(d,"generations"),[states[0].generation]);
  assert.deepEqual(await call(d,"kept",states[0].generation),{top:["files"],store:["LOCK","blob","data","refs"],data:[]});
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
    // The server that failed let go of the files it took, so the next one starts once the database is free.
    await new Promise(r=>setTimeout(r,9500));
    assert.equal((await call(page,"boot","shared",env)).role,"leader");
    await call(page,"close");
    const bad={...env,PAYDIRT_SEEDS:JSON.stringify([{entity:"app.Nothing",row:{}}])};
    assert.equal(await call(page,"failedStart","/payday-sandbox/failed-start",bad),"let go","a server that failed to start held its files");
    await ctx.close();
  }
  console.log("shared: a held database was waited for, one held too long failed saying so, and a server that failed let go of its files");
}

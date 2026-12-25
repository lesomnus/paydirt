import {operationCases} from "./generated-past-ops.js";
import {accessCases} from "./generated-access.mjs";
import {reasonCases} from "./generated-reason.mjs";
import {resourceCases} from "./generated-resource.js";
import {searchCases,searchTable} from "./generated-search.mjs";
import {representedCases} from "./generated-represented.mjs";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { spawn,execFileSync } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { createServer } from "vite";
import { createClient,Code } from "@connectrpc/connect";
import { createConnectTransport } from "@connectrpc/connect-web";

import {operatorScenario} from "./generated-operator.mjs";
import {contractCases} from "./generated-contract.mjs";
import {operatorSearchCases} from "./generated-operator-search.mjs";
import { exerciseTenancy } from "./generated-tenancy.mjs";
import {queryScenario} from "./generated-query.js";
import {goReference} from "./compare-queries.mjs";
import {billingCases} from "./generated-billing.mjs";
import {filePolicy} from "./generated-file-policy.mjs";
import {accounts,accountCases} from "./generated-account.js";
import {notificationCases} from "./generated-notify.js";
import {pastScenario} from "./generated-past.js";
import {checkReadings} from "./generated-readings.js";
import {runPair} from "./generated-pair.js";
import {fromBinary,createFileRegistry} from "@bufbuild/protobuf";
import {FileDescriptorSetSchema} from "@bufbuild/protobuf/wkt";
import {readFile,writeFile} from "node:fs/promises";
import { exerciseMove } from "./generated-move.js";
const app = process.env.GENERATED_APP;
const [primary,other] = Array.from({length:2},()=>{
  const id=randomBytes(16); id[0]=172; id[6]=(id[6]&15)|128; id[8]=(id[8]&63)|128; id[9]=1;
  return {id, token:randomBytes(24).toString("hex")};
});
const clients = [primary,other];
// The tenant the search cases write to and nothing else does: "acme", as payday's are.
const searcher=(()=>{const id=randomBytes(16); id[6]=(id[6]&15)|128; id[8]=(id[8]&63)|128; id[9]=1; return {id,token:randomBytes(24).toString("hex")};})();
const sandbox=await createServer({server:{middlewareMode:true},appType:"custom"});
const services=await sandbox.ssrLoadModule("/upstream/internal/apptest/ts/gen/app/robot_svc_pb.ts");
const {CellService, RobotService, RobotListOrder}=services;
const schema="pd_accept_"+randomBytes(10).toString("hex");
const ddl=sql=>execFileSync("psql",[process.env.DATABASE_URL,"-Xq","-v","ON_ERROR_STOP=1","-c",sql],{stdio:"pipe"});
const tenantRef=id=>({key:{case:"id",value:id}});
const opts=token=>({headers:{authorization:"Bearer "+token}});
const reference=process.env.PAYDIRT_TEST_MOVE==="1" && process.env.PAYDIRT_GO_REFERENCE ? await goReference(sandbox) : undefined;
if(reference)await writeFile(process.env.CELL_PROJECT+"/query-reference.json",JSON.stringify(reference));
let created = false;
try {
  for(const engine of ["postgres","sqlite"]){
    let url=process.env.CELL_SQLITE_PATH;
    if(engine==="postgres"){
      ddl("CREATE SCHEMA "+schema);
      created = true;
      const pg=new URL(process.env.DATABASE_URL);pg.searchParams.set("options","-csearch_path="+schema);url=pg.href;
    }
    const principals=Object.fromEntries(clients.map(({token,id})=>[token,id.toString("hex")]));
    principals[searcher.token]=searcher.id.toString("hex");
    const actor=Buffer.from(primary.id);actor[9]=2;
    principals.represented={tenant:primary.id.toString("hex"),actor:actor.toString("hex"),caller:actor.toString("hex"),caller_tenant:primary.id.toString("hex")};
    // The same person, represented by a caller of the other tenant: what both see is no tenant.
    principals["represented-away"]={tenant:primary.id.toString("hex"),actor:actor.toString("hex"),caller:actor.toString("hex"),caller_tenant:other.id.toString("hex")};
    const allowedSet=Buffer.from(primary.id);allowedSet[9]=10;
    principals.both={tenant:primary.id.toString("hex"),tenants:clients.map(p=>p.id.toString("hex"))};
    principals.grouped={tenant:primary.id.toString("hex"),sets:[allowedSet.toString("hex")],methods:["/app.*/*"]};
    for(const [name,tenant] of [["audit-review",primary.id],["other-review",other.id]])principals[name]={tenant:tenant.toString("hex"),methods:["/app.AccessService/*","/app.AuditService/*"]};
    principals.reader={tenant:primary.id.toString("hex"),methods:["/app.RobotService/Get"]};
    const tenantNames=clients.map(p=>p.id.toString("hex"));
    const membership=accounts(tenantNames);
    if(process.env.PAYDIRT_TEST_MOVE==="1") Object.assign(principals,membership.principals);
    const env={...process.env,DATABASE_URL:url,PAYDIRT_PRINCIPALS:JSON.stringify(principals),PAYDIRT_LISTEN:"127.0.0.1:"+process.env.CELL_PORT};
    for(const {id} of clients)execFileSync(app,["app.Tenant","Add",JSON.stringify({id:id.toString("base64"),alias:id.toString("hex")})],{cwd:process.env.CELL_PROJECT,env});
    execFileSync(app,["app.Tenant","Add",JSON.stringify({id:searcher.id.toString("base64"),alias:"acme"})],{cwd:process.env.CELL_PROJECT,env});
    if(process.env.PAYDIRT_TEST_MOVE==="1"){
      for(const seed of membership.seeds) execFileSync(app,[seed.entity,"Add",JSON.stringify(seed.row)],{cwd:process.env.CELL_PROJECT,env});
    }
    const server=spawn(app,[],{cwd:process.env.CELL_PROJECT,env,stdio:"inherit"});
    const exited=new Promise(resolve=>server.once("exit",resolve));
    try{
      const baseUrl="http://"+env.PAYDIRT_LISTEN;
      let up=false; for(let i=0;i<150&&server.exitCode===null;i++){try{await fetch(baseUrl);up=true;break}catch{await delay(50)}}
      assert(up,"generated server did not start");
      const cell=createClient(CellService,createConnectTransport({baseUrl,useBinaryFormat:true}));
      const own=opts(primary.token), foreign=opts(other.token);
      const row=await cell.add({tenant:tenantRef(primary.id),alias:"dock"},own);
      assert.equal(row.id[9],10); const ref=tenantRef(row.id);
      assert.equal((await cell.get({ref},own)).alias,"dock");
      await assert.rejects(cell.get({ref},foreign),e=>e.code===Code.NotFound);
      await assert.rejects(cell.apply({ref,patch:rename("hidden")},foreign),e=>e.code===Code.NotFound);
      assert.equal((await cell.erase(ref,foreign)).erased,false);
      await assert.rejects(cell.add({tenant:tenantRef(other.id),alias:"foreign"},own),e=>e.code===Code.NotFound);
      assert.equal((await cell.apply({ref,patch:rename("renamed")},own)).alias,"renamed");
      assert.equal((await cell.erase(ref,own)).erased,true);
      await assert.rejects(cell.get({ref},own),e=>e.code===Code.NotFound);
      if(process.env.PAYDIRT_TEST_MOVE==="1"){
        const robots=createClient(RobotService,createConnectTransport({baseUrl,useBinaryFormat:true}));
        const descriptors=fromBinary(FileDescriptorSetSchema,await readFile(process.env.CELL_PROJECT+"/generated/storage/descriptors.binpb"));
        const robotType=createFileRegistry(descriptors).getService("app.RobotService");
        const typed=createClient(robotType,createConnectTransport({baseUrl,useBinaryFormat:true}));
        const holder=createClient(createFileRegistry(descriptors).getService("app.HolderService"),createConnectTransport({baseUrl,useBinaryFormat:true}));
        const registry=createFileRegistry(descriptors);
        const resources=createClient(registry.getService("payday.ResourceService"),createConnectTransport({baseUrl,useBinaryFormat:true}));
        await accessCases(registry,baseUrl,typed,cell,own,foreign,primary.id,other.id);
        await resourceCases(registry,resources,cell,typed,own,foreign,primary.id,other.id,true);
        await searchTable(process.env.CELL_PROJECT,registry);
        await searchCases(registry,baseUrl,searcher);
        await accountCases(holder,typed,tenantNames);
        await assert.rejects(typed.add({tenant:tenantRef(primary.id),alias:"intercept-denied"},own),e=>e.code===Code.PermissionDenied && e.message.includes("interceptor"));
        await assert.rejects(typed.get({ref:{key:{case:"slug",value:{tenant:tenantRef(primary.id),alias:"intercept-denied"}}}},own),e=>e.code===Code.NotFound);
        const taken=[];
        for await(const msg of typed.revealStream({},{headers:{...own.headers,"x-consume-stream":"yes"}}))taken.push(msg);
        assert.equal(taken.length,0,"an inner stream interceptor consumed both writes");
        const revealed=await typed.reveal({},own);
        assert.equal(revealed.alias,"public:inner:outer");
        assert.equal(revealed.secret.length,0);
        const frames=[];
        for await (const item of typed.revealStream({},own)) {
          assert.equal(item.secret.length,0);
          frames.push(item.alias);
        }
        assert.deepEqual(frames,["public:inner:outer","public:inner:outer"]);
        await billingCases(app,process.env.CELL_PROJECT,env,typed,primary,other);
        const {violations} = await sandbox.ssrLoadModule("/upstream/ts/src/pderr/index.ts");
        await assert.rejects(typed.renamePair({},own),error=>{
          assert.deepEqual(violations(error).map(v=>[v.field,v.why]),[
            ["pair.first_alias","first name required"],["pair.second_alias","second name required"],
          ]);
          return true;
        });
        const readings = createFileRegistry(descriptors).getService("app.ComputedReadingService");
        await checkReadings(createClient(readings, createConnectTransport({baseUrl,useBinaryFormat:true})));
        // What the pair's calls left in the trail and the outbox: the trail is
        // counted, and the outbox, which the drain empties as it publishes, is
        // read through what the drain published (pairCommitted).
        const sqlCount=sql=>engine==="postgres" ? execFileSync("psql",[url,"-Atq","-c",sql],{encoding:"utf8"}).trim()
          : execFileSync("python3",["-c","import sqlite3,sys;print(sqlite3.connect(sys.argv[1]).execute(sys.argv[2]).fetchone()[0])",url,sql],{encoding:"utf8"}).trim();
        await pairCommitted({resources,own,sqlCount,pair:()=>runPair(typed,own,primary.id,true)});
        assert.equal(sqlCount(`SELECT count(*) FROM "pd_app__Audit" WHERE f10='/app.RobotService/RenamePair'`),"2","Audit must contain exactly the committed pair");
        const report=await queryScenario(robots,RobotListOrder,primary.id,own);
        const owned=name=>createClient(createFileRegistry(descriptors).getService("app."+name+"Service"),createConnectTransport({baseUrl,useBinaryFormat:true}));
        await notificationCases(owned("Notification"),owned("NotificationAccount"),primary.id,actor,opts);
        const bytesSql=id=>engine==="postgres" ? `decode('${Buffer.from(id).toString("hex")}','hex')` : `X'${Buffer.from(id).toString("hex")}'`;
        const legacySql=sql=>engine==="postgres"?execFileSync("psql",[url,"-Xq","-v","ON_ERROR_STOP=1","-c",sql]):execFileSync("python3",["-c","import sqlite3,sys;db=sqlite3.connect(sys.argv[1]); db.executescript(sys.argv[2]); db.commit()",url,sql]);
        const alice=Buffer.from(membership.seeds[0].row.id,"base64");
        const legacy={
          load(source,withWords,withoutWords){
            for(const [key,words] of [[withWords,"{actor} oiled arm-01"],[withoutWords,""]]){
              legacySql(`INSERT INTO "pd_app__Event"(f1,f2,f8,f9,f10,f11,f13,f15,f16,f17) SELECT ${bytesSql(key)},f2,'robot.oil',${bytesSql(alice)},f10,'',f13,f15,f16,'${words}' FROM "pd_app__Event" WHERE f1=${bytesSql(source)}`);
            }
          },
          rename(label){legacySql(`UPDATE "pd_app__Holder" SET f4='${label}' WHERE f1=${bytesSql(alice)}`)},
        };
        await operationCases(typed,owned("Event"),owned("Fact"),owned("Access"),own,foreign,primary.id,legacy);
        report.past=await pastScenario({robot:typed,cell,event:owned("Event"),fact:owned("Fact")},primary.id,own);
        if(reference){assert.deepEqual(report,reference);console.log(engine,"matches the Go reference for List and Watch",report);}
        await exerciseMove(robots,cell,own,foreign,opts("represented"),opts("reader"),primary.id,other.id);
        await representedCases({registry,robots:typed,resources,own,home:opts("represented"),away:opts("represented-away"),tenant:primary.id});
        await exerciseTenancy(services,createConnectTransport({baseUrl,useBinaryFormat:true}),primary,other,allowedSet);
        await operatorScenario(app,process.env.CELL_PROJECT,{...env,PAYDIRT_URL:baseUrl,PAYDIRT_TOKEN:primary.token},primary);
        await contractCases({app,workspace:process.env.CELL_PROJECT,env:{...env,PAYDIRT_URL:baseUrl,PAYDIRT_TOKEN:primary.token},baseUrl,robots:typed,holders:holder,own,primary});
        if(engine==="sqlite")await operatorSearchCases(app,env);
        const reasons=(id,action)=>{
          const object=Buffer.from(id).toString("hex");
          const sql=`SELECT CASE WHEN f26 IS NULL THEN 'N' ELSE 'S' || f26 END FROM "pd_app__Audit" WHERE f11=${engine==="postgres"?`decode('${object}','hex')`:`X'${object}'`} AND f10='${action}' ORDER BY f15`;
          const out=engine==="postgres" ? execFileSync("psql",[url,"-Atq","-c",sql],{encoding:"utf8"})
            : execFileSync("python3",["-c","import sqlite3,sys;[print(r[0]) for r in sqlite3.connect(sys.argv[1]).execute(sys.argv[2])]",url,sql],{encoding:"utf8"});
          return out.split("\n").filter(Boolean).map(l=>l==="N"?null:l.slice(1));
        };
        await reasonCases(typed,own,primary.id,reasons);
        console.log(engine,"served the user-written Move and enforced the dispatched method grant");
      }
      console.log(engine,"served Cell CRUD and enforced tenant scope using only the app entity declaration");
    } finally {server.kill();await exited}
    if(process.env.PAYDIRT_TEST_MOVE==="1"){
      const descriptors=fromBinary(FileDescriptorSetSchema,await readFile(process.env.CELL_PROJECT+"/generated/storage/descriptors.binpb"));
      await filePolicy(app,process.env.CELL_PROJECT,env,membership,tenantNames,createFileRegistry(descriptors));
      console.log(engine,"resolved account membership, enforced file roles and revoked an open stream");
    }
  }
} finally {
  if (created) ddl("DROP SCHEMA "+schema+" CASCADE");
  await sandbox.close();
}
// The upstream Cell asks for an Apply and no Patch: a patch assigning its alias, field 4.
function rename(alias){
  const choice=(name,value)=>({case:name,value});
  return {messageType:"app.Cell",delta:{entries:[{scope:choice("targets",{selectors:[{kind:choice("key",{kind:choice("field",{number:4})})}]}),kind:choice("assign",{value:{kind:choice("s",alias)}})}]}};
}
// The outbox holds what a call committed and nothing of a call that failed: the
// RenamePair calls `pair` makes (two refused, one committed) leave exactly the
// committed pair there. The drain deletes a row once it has published it, so the
// rows are read as the drain publishes them: after the queue is empty, a stream
// opened before the calls has been sent the pair's two events, each again by
// the drain (the same ID, at least once), and no other RenamePair event.
async function pairCommitted({resources,own,sqlCount,pair}){
  const queued=(where="")=>Number(sqlCount(`SELECT count(*) FROM "pd_app__Outbox"${where}`));
  const until=async(what,ok)=>{for(let i=0;i<300&&!ok();i++)await delay(50);assert.ok(ok(),what)};
  // Every earlier write published, so the stream is not flooded behind them.
  await until("the outbox drained before the pair",()=>queued()===0);
  const controller=new AbortController();
  let ready;const opened=new Promise(r=>ready=r);
  const reader=resources.watch({filter:""},{...own,signal:controller.signal,timeoutMs:30000,onHeader:h=>{if(h.get("paydirt-watch-ready")==="1")ready()}})[Symbol.asyncIterator]();
  const sent=new Map();
  const read=(async()=>{try{for(;;){const r=await reader.next();if(r.done)return;if(r.value.callMethod==="/app.RobotService/RenamePair"){const id=Array.from(r.value.id).join(",");sent.set(id,(sent.get(id)??0)+1)}}}catch(e){if(!controller.signal.aborted)throw e}})();
  try{
    await opened;
    await pair();
    await until("the drain published the pair",()=>queued(` WHERE f9='/app.RobotService/RenamePair'`)===0);
    await until("each of the pair's events sent by the call and again by the drain",()=>sent.size>=2&&[...sent.values()].every(n=>n>=2));
    await delay(300);
    assert.equal(sent.size,2,"Outbox must contain exactly the committed pair: "+JSON.stringify([...sent.values()]));
  }finally{controller.abort();await read.catch(()=>{})}
}

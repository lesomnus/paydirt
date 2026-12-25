// A page on Connect's JSON, which is what payday's own page template makes: every message an
// `Any` holds is written as its own fields beside `@type` (protojson), both ways.
import assert from "node:assert/strict";
import {execFileSync,spawn} from "node:child_process";
import {randomBytes} from "node:crypto";
import {once} from "node:events";
import {mkdtemp,readFile,rm,writeFile} from "node:fs/promises";
import {createServer} from "node:net";
import {DatabaseSync} from "node:sqlite";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {setTimeout as delay} from "node:timers/promises";
import {create,createFileRegistry,fromBinary,toBinary} from "@bufbuild/protobuf";
import {anyPack,anyUnpack,FileDescriptorSetSchema} from "@bufbuild/protobuf/wkt";
import {Code,createClient} from "@connectrpc/connect";
import {createConnectTransport} from "@connectrpc/connect-web";
const app=process.env.GENERATED_APP;
const registry=createFileRegistry(fromBinary(FileDescriptorSetSchema,await readFile(join(process.env.CELL_PROJECT,"generated/storage/descriptors.binpb"))));
const cwd=await mkdtemp(join(tmpdir(),"fleet-json-"));
const socket=createServer();socket.listen(0,"127.0.0.1");await once(socket,"listening");
const address="127.0.0.1:"+socket.address().port;await new Promise(r=>socket.close(r));
const baseUrl="http://"+address;
const id=n=>{const b=randomBytes(16);b[6]=128;b[8]=128;b[9]=n;return b;};
const tenant=id(1),actor=id(2);
const member={tenant:tenant.toString("hex"),actor:actor.toString("hex"),topics:{read:["n:jobs"],publish:["*"],producer:"worker"}};
const env={...process.env,DATABASE_URL:join(cwd,"app.db"),PAYDIRT_LISTEN:address,PAYDIRT_PRINCIPALS:JSON.stringify({member})};
await writeFile(join(cwd,"app.json"),JSON.stringify({listen:address,service_name:"json",allow_general_writes:true,watch:{broker:"memory"},assets:{dir:"assets"}}));
execFileSync(app,["app.Tenant","Add",JSON.stringify({id:tenant.toString("base64"),alias:"json"})],{cwd,env,stdio:"pipe"});
const child=spawn(app,[],{cwd,env,stdio:["ignore","ignore","inherit"]}),exited=once(child,"exit");

const opts={headers:{authorization:"Bearer member"}};
const ref=id=>({key:{case:"id",value:id}});
const json=createConnectTransport({baseUrl,jsonOptions:{registry}}),binary=createConnectTransport({baseUrl,useBinaryFormat:true});
const on=(transport,name)=>createClient(registry.getService(name),transport);
const robots=on(json,"app.RobotService"),cells=on(json,"app.CellService");
// The message an Any holds, which is of `type` and has lost nothing.
const held=(any,type)=>{
  assert(any,"no Any at all");
  assert.equal(any.typeUrl,"type.googleapis.com/"+type);
  const v=anyUnpack(any,registry);assert(v,type+" was not read");
  assert.equal(v.$unknown,undefined,type+" has fields nobody declared");
  return v;
};
const post=async(path,body)=>{
  const res=await fetch(baseUrl+path,{method:"POST",headers:{...opts.headers,"content-type":"application/json","connect-protocol-version":"1"},body:JSON.stringify(body)});
  return {status:res.status,body:await res.json()};
};
const b64=v=>Buffer.from(v).toString("base64");

const cases={
  async "a ResourceService/Watch event"(){
    const stop=new AbortController();let ready;const opened=new Promise(r=>ready=r);
    const stream=on(json,"payday.ResourceService").watch({},{...opts,signal:stop.signal,timeoutMs:8000,onHeader:h=>{if(h.get("paydirt-watch-ready")==="1")ready()}})[Symbol.asyncIterator]();
    const first=stream.next();first.catch(()=>{});
    try{
      await Promise.race([opened,first]);
      const row=await robots.add({tenant:ref(tenant),alias:"seen"},opts);
      const added=(await first).value;
      assert.deepEqual(held(added.value,"app.Robot").id,row.id);
      await robots.patch({ref:ref(row.id),alias:"seen-again",dateUpdated:row.dateUpdated},opts);
      const patched=(await stream.next()).value;
      assert.equal(held(patched.previous,"app.Robot").alias,"seen");
      assert.equal(held(patched.value,"app.Robot").alias,"seen-again");
    }finally{stop.abort();await stream.return?.().catch(()=>{});}
  },
  async "a Search hit"(){
    const row=await robots.add({tenant:ref(tenant),alias:"findable"},opts);
    const found=await on(json,"payday.ResourceService").search({query:"findable",types:["app.Robot"]},opts);
    assert.equal(found.hits.length,1);
    const hit=held(found.hits[0].value,"app.Robot");
    assert.equal(hit.alias,"findable");assert.deepEqual(hit.id,row.id);
    const raw=(await post("/payday.ResourceService/Search",{query:"findable",types:["app.Robot"]})).body.hits[0].value;
    assert.equal(raw["@type"],"type.googleapis.com/app.Robot");
    assert.equal(raw.alias,"findable",JSON.stringify(raw));assert.equal(raw.value,undefined);
  },
  async "a past value"(){
    const to=await cells.add({tenant:ref(tenant),alias:"json-dest"},opts);
    const row=await robots.add({tenant:ref(tenant),alias:"moved"},opts);
    await robots.move({ref:ref(row.id),to:ref(to.id)},opts);
    // The rows of a store are as they were before a type was registered: the message's bytes.
    // An expiry's receipt is kept as its fields, and one kept so is read as well.
    const type="type.googleapis.com/app.RobotMoved",moved=registry.getMessage("app.RobotMoved");
    const bytes=toBinary(moved,create(moved,{robot:row.id,to:to.id}));
    const stored=sql=>{const db=new DatabaseSync(env.DATABASE_URL);try{return db.prepare(sql).all(row.id)}finally{db.close()}};
    const kept=stored(`SELECT f19 AS value FROM "pd_app__Event" WHERE f12=? AND f19 LIKE '%RobotMoved%'`);
    assert.deepEqual(kept.map(r=>JSON.parse(r.value)),[{"@type":type,value:b64(bytes)}]);
    for(const transport of [binary,json,"as fields",binary,json]){
      if(transport==="as fields"){
        stored(`UPDATE "pd_app__Event" SET f19='${JSON.stringify({"@type":type,robot:b64(row.id),to:b64(to.id)})}' WHERE f12=? AND f19 LIKE '%RobotMoved%'`);
        continue;
      }
      const events=on(transport,"app.EventService");
      const event=(await events.list({filters:[{subjectId:row.id}]},opts)).items.find(e=>e.kind==="robot.move");
      assert(event,"no event of the move");
      const one=await events.get({ref:ref(event.id)},opts);
      for(const e of [event,one]){
        const moved=held(e.value,"app.RobotMoved");
        assert.deepEqual(moved.robot,row.id);assert.deepEqual(moved.to,to.id);assert.equal(moved.from.length,0);
      }
    }
  },
  async "a notification's payload"(){
    const schema=registry.getMessage("app.RobotNoticed");
    const topic={key:{case:"name",value:"jobs"}};
    // `value` is a field of the message's own, and reads as the bytes of nothing.
    const payload=anyPack(schema,create(schema,{robot:actor,count:9007199254740993n,value:"abcd"}));
    const same=(any,why)=>{const v=held(any,"app.RobotNoticed");assert.deepEqual([[...v.robot],v.count,v.value],[[...actor],9007199254740993n,"abcd"],why);};
    for(const [name,by] of [["json",json],["binary",binary]]){
      const inbox=on(by,"app.NotificationService");
      const publish=()=>inbox.add({tenantId:tenant,topic,kind:"robot.noticed",idempotencyKey:"payload-"+name,payload},opts);
      const added=await publish();same(added.payload,"answered to "+name);
      assert.deepEqual((await publish()).id,added.id,"published again over "+name);
      for(const [as,back] of [["json",json],["binary",binary]]){
        const reader=on(back,"app.NotificationService");
        same((await reader.get({ref:{id:added.id}},opts)).payload,`sent over ${name}, got over ${as}`);
        const page=await reader.read({tenantId:tenant,topics:[topic]},opts);
        same(page.items.find(i=>Buffer.from(i.notification.id).equals(added.id)).notification.payload,`sent over ${name}, read over ${as}`);
      }
    }
    // One of no fields is a payload, and is not none.
    const inbox=on(json,"app.NotificationService");
    const empty=await inbox.add({tenantId:tenant,topic,kind:"robot.noticed",idempotencyKey:"empty",payload:anyPack(schema,create(schema))},opts);
    assert.equal(toBinary(schema,held(empty.payload,"app.RobotNoticed")).length,0);
    await assert.rejects(inbox.add({tenantId:tenant,topic,kind:"robot.noticed",idempotencyKey:"empty"},opts),e=>e.code===Code.AlreadyExists);
  },
  async "an Any written by hand"(){
    const add=(key,payload)=>post("/app.NotificationService/Add",{tenantId:b64(tenant),topic:{name:"jobs"},kind:"robot.noticed",idempotencyKey:key,payload});
    const type="type.googleapis.com/app.RobotNoticed";
    // The type may come last, and a field the message does not have is dropped.
    const said=await add("by-hand",{count:"7",nope:1,"@type":type});
    assert.equal(said.status,200,JSON.stringify(said.body));
    assert.deepEqual(said.body.payload,{"@type":type,count:"7"});
    // payday reads the body before anything is asked: what it cannot read is the caller's.
    for(const [key,payload] of [["unknown",{"@type":"type.googleapis.com/app.Nothing",count:"7"}],["wrong",{"@type":type,count:{}}]]){
      const refused=await add(key,payload);
      assert.equal(refused.status,400,JSON.stringify(refused.body));assert.equal(refused.body.code,"invalid_argument");
      assert(refused.body.message.startsWith("the body is not JSON of app.NotificationAddRequest: "),refused.body.message);
    }
  },
};
let failed=0;
try{
  let up=false;for(let i=0;i<150&&child.exitCode===null;i++){try{await fetch(baseUrl);up=true;break;}catch{await delay(50)}}
  assert(up,"generated server did not start");
  // Each is told on its own: one that fails does not hide the next.
  for(const [name,run] of Object.entries(cases)){
    try{await run();console.log("JSON:",name);}
    catch(e){failed++;console.error("JSON, FAILED:",name,"\n",e);}
  }
}finally{child.kill();await exited;await rm(cwd,{recursive:true,force:true});}
assert.equal(failed,0,failed+" of the JSON cases failed");

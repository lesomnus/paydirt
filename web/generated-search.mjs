// The search with no engine (payday's docs/guide/search.md §7–§8), over the wire: the
// no-engine half of payday's internal/apptest/cmd search cases, against a generated app.
// `searcher` is a tenant aliased "acme" that nothing else writes to.
import assert from "node:assert/strict";
import {readFile} from "node:fs/promises";
import {createClient,Code} from "@connectrpc/connect";
import {createConnectTransport} from "@connectrpc/connect-web";
import {fromBinary,equals} from "@bufbuild/protobuf";

const ref=id=>({key:{case:"id",value:id}});
const hex=id=>Buffer.from(id).toString("hex");
const uuid=id=>hex(id).replace(/^(.{8})(.{4})(.{4})(.{4})/,"$1-$2-$3-$4-");
const [UNFINISHED,NO_LIST]=[1,2];
const [UNSPECIFIED,EXACT,PREFIX,CONTAINS]=[0,1,2,3];

// payday's TestSearchNamesListsTheEntitiesThatDeclareASearch, of this app's table: each
// entity that declares a search, by its type, its domain, the fields it declared as the
// message has them, and the methods a row of it is read back by.
export async function searchTable(project,registry){
  const table=JSON.parse(await readFile(project+"/generated/storage/search.json","utf8"));
  const policies=JSON.parse(await readFile(project+"/generated/storage/policies.json","utf8"));
  assert.deepEqual(table.map(n=>n.type),["reading","robot","tenant","thing"]);
  const methods=Object.fromEntries(table.map(n=>[n.entity,[n.list,n.listByRef,n.listFilters,n.get]]));
  assert.deepEqual(methods,{
    "app.Reading":[undefined,undefined,undefined,"/app.ReadingService/Get"],
    "app.Robot":["/app.RobotService/List",true,32,"/app.RobotService/Get"],
    "app.Tenant":["/app.TenantService/List",true,32,"/app.TenantService/Get"],
    "shared.Thing":["/shared.ThingService/List",true,32,"/shared.ThingService/Get"],
  });
  for(const n of table){
    assert.equal(n.domain,policies[n.entity].entity.domain,n.entity);
    const message=registry.getMessage(n.entity);
    for(const f of n.fields){
      const field=message.fields.find(v=>v.number===f.number);
      assert(field,n.entity+": "+f.number);
      assert.equal(field.name,f.name,n.entity);
      assert.equal(field.fieldKind==="map",f.map===true,n.entity+"."+f.name);
      assert.equal(f.number===1,f.id===true,n.entity+"."+f.name);
    }
  }
  // And one field found by is about a person, which `paydirt gen` warns of: Robot's keeper.
  const robot=table.find(n=>n.entity==="app.Robot");
  assert.deepEqual(robot.fields.map(f=>f.name).filter(f=>policies["app.Robot"].fields[f]?.personal),["keeper"]);
}

export async function searchCases(registry,baseUrl,searcher){
  const transport=createConnectTransport({baseUrl,useBinaryFormat:true});
  const client=name=>createClient(registry.getService(name),transport);
  const resources=client("payday.ResourceService"),robots=client("app.RobotService"),things=client("shared.ThingService"),tenants=client("app.TenantService");
  const as={headers:{authorization:"Bearer "+searcher.token}};
  const hiding={headers:{...as.headers,"x-keeper-hidden":"1"}};
  const unpack=hit=>fromBinary(registry.getMessage(hit.value.typeUrl.split("/").at(-1)),hit.value.value);
  const names=res=>res.hits.map(h=>{const v=unpack(h);return v.alias??hex(v.id);});
  const search=(query,more={},opts=as)=>resources.search({query,...more},opts);
  const found=async(query,more,opts)=>names(await search(query,more,opts));
  const reasons=res=>Object.fromEntries(res.incomplete.map(v=>[v.type,v.reason]));
  const tenant=async fields=>{
    const at=await tenants.get({ref:ref(searcher.id)},as);
    await tenants.patch({ref:ref(searcher.id),dateUpdated:at.dateUpdated,...fields},as);
  };
  const robot=(alias,keeper="")=>robots.add({tenant:ref(searcher.id),alias,keeper},as);

  // TestSearchFindsWhatAPersonTypes: a fragment finds rows of two types at once; typed
  // full-width, a name stored half-width; typed composed, Hangul stored decomposed; two
  // Hangul letters in the middle of a word; a label's value under the key named and not
  // under another; and a row by the first and the last 8 hex digits of its identifier.
  await tenant({name:"회의실".normalize("NFD"),desc:"회의실의자",labels:{"cad/file":"Cover.STEP",note:"housing"}});
  await robot("acme-arm");
  await robot("ARM-01");
  const bolt=(await things.add({alias:"bolt"},as)).id;
  await things.add({alias:"nut"},as);
  assert.deepEqual(await found("Acme"),["acme","acme-arm"],"the tenant equal, then the robot by prefix: two types");
  assert.deepEqual(await found("ａｒｍ－０",{match:PREFIX}),["arm-01"],"full-width");
  assert.deepEqual(await found("회의실".normalize("NFC"),{fields:["name"]}),["acme"],"NFC finds NFD");
  assert.deepEqual(await found("의자"),["acme"],"two Hangul letters");
  const labels=(...labelKeys)=>({fields:["labels"],labelKeys});
  assert.deepEqual(await found("housing",labels()),["acme"]);
  assert.deepEqual(await found("housing",labels("note")),["acme"]);
  assert.deepEqual(await found("housing",labels("cad/file")),[],"a value under another key");
  const id=hex(bolt), byId={types:["shared.Thing"],fields:["id"]};
  for(const q of [id.slice(0,8),id.slice(-8),id.slice(-8).toUpperCase(),uuid(bolt)])assert((await found(q,byId)).includes("bolt"),q);
  assert.deepEqual(await found(id.slice(-8),byId),["bolt"],"the last digits name one row");

  // TestSearchForANumberFindsNoRowByItsIdentifier (payday#391): a person typing the digits
  // of a number finds the alias that holds them and no row whose identifier does, whether
  // or not the request names `id`; eight digits of an identifier still find its row.
  const holding=at=>{
    const v=Buffer.from(hex(mint(13)));
    v.write("0057",at);
    return Buffer.from(v.toString(),"hex");
  };
  const thingAt=async(id,alias)=>(await things.add({id,alias},as)).id;
  const start=await thingAt(holding(0),"crane-a");
  const inside=await thingAt(holding(24),"crane-b");
  await thingAt(holding(21),"crane-c");
  let motor=mint(13);while(hex(motor).includes("0057"))motor=mint(13);
  await thingAt(motor,"motor-0057");
  for(const match of [UNSPECIFIED,CONTAINS]){
    assert.deepEqual(await found("0057",{match}),["motor-0057"],match+": every type, every field");
    assert.deepEqual(await found("0057",{match,types:["shared.Thing"]}),["motor-0057"]);
    assert.deepEqual(await found("0057",{match,types:["shared.Thing"],fields:["id"]}),[],"the identifier named alone");
    assert.deepEqual(await found(hex(inside).slice(22,29),{match,fields:["id"]}),[],"seven digits");
    assert.deepEqual(await found(hex(inside).slice(22,30),{match}),["crane-b"],"eight digits");
    assert.deepEqual(await found(hex(inside).slice(22,26)+"-"+hex(inside).slice(26,30),{match,fields:["id"]}),["crane-b"]);
    assert.deepEqual(await found(uuid(start).slice(0,8),{match,types:["shared.Thing"]}),["crane-a"],"the first eight");
  }

  // TestSearchMatchesTheRowAsTheCallerReadsIt: what a search with no engine matches is the
  // row as the List answered it, so a field the app's own layer cleared matches nothing,
  // even when the request names it; without the layer it matches.
  await robot("arm-k","Kim Minsu");
  for(const [q,more] of [["minsu",{match:CONTAINS}],["kim",{match:PREFIX,fields:["keeper"]}],["kim minsu",{match:EXACT}],["minsu",{}]]){
    assert.deepEqual((await search(q,more,hiding)).hits,[],q);
  }
  assert.deepEqual(await found("minsu"),["arm-k"]);

  // TestSearchAnswersEachRowAsItsGetDoes: every row a search answers is what that type's
  // Get answers the same caller -- with a field the app's own layer clears cleared -- of
  // every type found.
  await tenant({name:"eq-tenant"});
  await robot("eq-robot","Kim Minsu");
  await things.add({alias:"eq-thing"},as);
  const read={"app.Robot":robots,"app.Tenant":tenants,"shared.Thing":things};
  for(const opts of [as,hiding]){
    const res=await search("eq-",{},opts);
    assert.deepEqual(names(res),["eq-robot","acme","eq-thing"]);
    for(const hit of res.hits){
      const type=hit.value.typeUrl.split("/").at(-1), v=unpack(hit);
      const got=await read[type].get({ref:ref(v.id)},opts);
      assert(equals(registry.getMessage(type),v,got),type);
      if(type==="app.Robot")assert.equal(v.keeper!=="",opts===as);
    }
  }

  // TestSearchServedToAnybodyFindsNothing and TestSearchWithNoFrameFindsNothing: this
  // deployment serves Search to callers with no credential, and each type refuses them --
  // Unauthenticated where the request names it, an empty answer where it does not --
  // global or not; the type's own List refuses them on the way in.
  const anybody={};
  const nothing=await search("bolt",{},anybody);
  assert.deepEqual([nothing.hits,nothing.more,nothing.incomplete],[[],false,[]]);
  for(const type of ["app.Robot","shared.Thing","app.Tenant","app.Reading"]){
    await assert.rejects(search("bolt",{types:[type]},anybody),e=>e.code===Code.Unauthenticated,type);
  }
  await assert.rejects(things.list({},anybody),e=>e.code===Code.Unauthenticated);

  // TestSearchSaysWhatItDidNotRead: a type read to its cap with rows left is said, and so
  // is a type with no List; neither is cut short silently.
  const res=await search("arm");
  assert.deepEqual(reasons(res),{"app.Reading":NO_LIST});
  assert.deepEqual(names(res),["arm-01","arm-k","acme-arm"],"better first, then in the List's order");
  for(let i=0;i<10;i++){
    await robots.addMany({items:Array.from({length:100},(_,j)=>({tenant:ref(searcher.id),alias:`arm-bulk-${i*100+j}`}))},as);
  }
  const capped=await search("arm");
  assert.deepEqual(reasons(capped),{"app.Robot":UNFINISHED,"app.Reading":NO_LIST});
  assert.equal(capped.hits.length,20);
  assert.equal(capped.more,true);

  // And what is asked wrong is said before anything is read.
  for(const [more,says] of [
    [{query:" \t"},"query: nothing to search for"],
    [{query:"x".repeat(257)},"query: at most 256 bytes"],
    [{query:"arm",types:["app.Cell"]},'types[0]: "app.Cell" is no type a search finds; they are app.Reading, app.Robot, app.Tenant, shared.Thing'],
    [{query:"arm",types:["app.Robot"],fields:["name"]},'fields[0]: "name" is declared by none of the types searched'],
    [{query:"arm",match:9},"match: 9 is not a way a search matches"],
  ]){
    await assert.rejects(resources.search(more,anybody),e=>e.code===Code.InvalidArgument&&e.rawMessage===says,says);
  }
}

// A Payday identifier of `domain`, made the way the server makes one.
function mint(domain){
  const id=Buffer.alloc(16);
  for(let i=0;i<16;i++)id[i]=Math.floor(Math.random()*256);
  id[6]=(id[6]&15)|128;id[8]=(id[8]&63)|128;id[9]=domain;
  return id;
}

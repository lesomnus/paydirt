// payday's generated-contract cases (internal/apptest/cmd) against the served
// Fleet app: what a select answers and prints, how deep it goes over the wire,
// a verb an entity did not ask for or an overlay switched off, the page the
// Holder overlay says, and an access record's subjects printed as identifiers.
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {Code} from "@connectrpc/connect";

export async function contractCases({app,workspace,env,baseUrl,robots,holders,own,primary}){
  const tenant=primary.id.toString("hex");
  const run=(args,extra={})=>execFileSync(app,args,{cwd:workspace,env:{...env,...extra},encoding:"utf8",stdio:["pipe","pipe","pipe"]}).trim();
  const tenantRef={key:{case:"id",value:primary.id}};
  const arm=await robots.add({tenant:tenantRef,alias:"select-arm"},own);
  const named="@"+tenant+"/select-arm";

  // list_select_test: a List's select means what a Get's does, over the wire
  // and at the command line, and a select of what the entity does not have is
  // refused.
  const withTenant={alias:true,tenant:{alias:true}};
  const page=await robots.list({select:withTenant},own);
  assert(page.items.length>0);
  for(const v of page.items){
    assert.equal(v.tenant.alias,tenant,"the edge is filled, as the select asked");
    assert.equal(v.dateUpdated,undefined);
  }
  const listed=JSON.parse(run(["robot","list","-o","json",JSON.stringify({select:withTenant})]));
  assert(listed.items.length>0 && listed.items.every(v=>v.tenant.alias===tenant),JSON.stringify(listed));
  assert.throws(()=>run(["robot","list",'{"select":{"nope":true}}']));

  // unselected_test: what a select did not ask for is not printed, a stamp
  // least of all as year one.
  const sel=JSON.stringify({select:{alias:true}});
  const js=run(["robot","get","-o","json",named,sel]);
  assert.equal(JSON.parse(js).alias,"select-arm");
  assert(!js.includes("dateUpdated") && !js.includes("dateCreated"),js);
  assert(!run(["robot","get","-o","protojson",named,sel]).includes("0001-01-01"));
  assert(!run(["robot","get","-o","prototext",named,sel]).includes("-62135596800"));
  assert(!run(["robot","get",named,sel]).includes("0001-01-01"));
  assert.match(run(["robot","get","-o","table",named,sel]),/select-arm\s+-\s*$/,"an AGE of nothing");

  // select_depth_test: eight levels at most over the wire, as in the store.
  const cellsWithin=n=>{let v={alias:true};for(let i=1;i<n;i++)v={alias:true,within:v};return v;};
  await robots.list({select:{alias:true,cell:cellsWithin(7)}},own);
  await assert.rejects(robots.list({select:{alias:true,cell:cellsWithin(8)}},own),
    e=>e.code===Code.InvalidArgument && e.message.includes("8 at most") && e.message.includes("9 levels deep"));
  void arm;

  // verbs_test: a verb nobody asked for, and one an overlay switched off, is no
  // method of the server's and no command; the one an overlay switched on is
  // served and on the trail by its method.
  for(const method of ["/app.CellService/Patch","/app.TenantService/Erase"]){
    const res=await fetch(baseUrl+method,{method:"POST",headers:{...own.headers,"content-type":"application/json"},body:"{}"});
    assert.equal(res.status,404,method);
    assert.equal((await res.json()).code,"unimplemented",method);
  }
  const verbs=run(["completion","tenant"]).split(/\s+/);
  assert(verbs.includes("patch") && !verbs.includes("erase"),verbs.join(" "));
  const ada=await holders.add({tenant:tenantRef,alias:"apply-ada"},own);
  const choice=(name,value)=>({case:name,value});
  const named5={messageType:"app.Holder",delta:{entries:[{scope:choice("targets",{selectors:[{kind:choice("key",{kind:choice("field",{number:5})})}]}),kind:choice("assign",{value:{kind:choice("s","Ada")}})}]}};
  assert.equal((await holders.apply({ref:{key:{case:"id",value:ada.id}},patch:named5},own)).name,"Ada");
  const id=Buffer.from(ada.id).toString("hex").replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/,"$1-$2-$3-$4-$5");
  const trail=JSON.parse(run(["audit","list",JSON.stringify({filters:[{object_id:id}]}),"-o","json"],{PAYDIRT_TOKEN:"audit-review"}));
  assert(trail.items.some(r=>r.action==="/app.HolderService/Apply"),JSON.stringify(trail));

  // holderpage_test: the overlay's page of forty and cap of a hundred and
  // twenty, over the wire and at the command line.
  for(let i=0;i<130;i++)await holders.add({tenant:tenantRef,alias:"page-"+String(i).padStart(3,"0")},own);
  let res=await holders.list({},own);
  assert.equal(res.items.length,40);assert(res.next);
  res=await holders.list({size:1000},own);
  assert.equal(res.items.length,120,"clamped to the overlay's cap");assert(res.next);
  const count=(...args)=>JSON.parse(run(["holder","list","-o","json",...args])).items.length;
  assert.equal(count(),40);
  assert.equal(count("--size","1000"),120);
  assert.equal(count("--size","110"),110);

  // listids_test: an access record's subjects are printed as the identifiers
  // they are.
  const reviewer={PAYDIRT_TOKEN:"audit-review"};
  const records=JSON.parse(run(["access","list",JSON.stringify({size:100}),"-o","json"],reviewer)).items;
  const record=records.find(r=>(r.subjects||[]).length>0);
  assert(record,"no access record names a subject");
  const printed=run(["access","get",record.id],reviewer);
  assert(!printed.includes("16 bytes"),printed);
  assert.match(printed,/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/);
  for(const subject of record.subjects)assert(printed.includes(subject),subject+" in "+printed);
}

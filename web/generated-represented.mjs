// payday's rule for a represented call (docs/guide/representing.md, "Apply both
// parties' permissions"), on the served app with each database: a call made for
// a person by a caller that is not delegated sees the tenants both see. `home`
// names a person of `tenant` and a caller of the same tenant; `away` the same
// person and a caller of `other`. Every read path and a write answer as that
// scope says: `away` reads and writes nothing of `tenant`.
import assert from "node:assert/strict";
import {Code} from "@connectrpc/connect";
import {fromBinary} from "@bufbuild/protobuf";

export async function representedCases({registry,robots,resources,own,home,away,tenant}){
  const alias=any=>fromBinary(registry.getMessage(any.typeUrl.split("/").at(-1)),any.value).alias;
  const ref=id=>({key:{case:"id",value:id}});
  const row=await robots.add({tenant:ref(tenant),alias:"represented-row"},own);
  const aliases=async opts=>(await robots.list({},opts)).items.map(v=>v.alias);
  assert.ok((await aliases(home)).includes("represented-row"),"the caller of the person's tenant lists the row");
  assert.deepEqual(await aliases(away),[],"a caller of another tenant lists nothing");
  assert.equal((await robots.get({ref:ref(row.id)},home)).alias,"represented-row");
  await assert.rejects(robots.get({ref:ref(row.id)},away),e=>e.code===Code.NotFound);
  await assert.rejects(robots.watch({filters:[{ref:ref(row.id)}]},{...away,timeoutMs:5000})[Symbol.asyncIterator]().next(),e=>e.code===Code.NotFound);
  await assert.rejects(robots.add({tenant:ref(tenant),alias:"represented-away"},away),e=>e.code===Code.NotFound);
  const found=await resources.search({query:"represented",types:["app.Robot"]},away);
  assert.equal(found.hits.length,0,"a caller of another tenant finds nothing");
  assert.ok((await resources.search({query:"represented",types:["app.Robot"]},home)).hits.length>0,"the caller of the person's tenant finds the row");

  // The resource stream sends the person's tenant's rows to `home` and not to `away`.
  const open=opts=>{
    const controller=new AbortController();
    let ready;const opened=new Promise(r=>ready=r);
    const reader=resources.watch({filter:""},{...opts,signal:controller.signal,timeoutMs:15000,onHeader:h=>{if(h.get("paydirt-watch-ready")==="1")ready()}})[Symbol.asyncIterator]();
    const got=[];
    const done=(async()=>{try{for(;;){const r=await reader.next();if(r.done)return;got.push(r.value)}}catch(e){if(!controller.signal.aborted)throw e}})();
    return {opened,got,close:async()=>{controller.abort();await done.catch(()=>{})}};
  };
  const near=open(home),far=open(away);
  try{
    await Promise.all([near.opened,far.opened]);
    await robots.add({tenant:ref(tenant),alias:"represented-later"},own);
    const sent=s=>s.got.some(v=>v.value&&alias(v.value)==="represented-later");
    for(let i=0;i<100&&!sent(near);i++)await new Promise(r=>setTimeout(r,50));
    assert.ok(sent(near),"the caller of the person's tenant is sent the row");
    await new Promise(r=>setTimeout(r,500));
    assert.deepEqual(far.got.map(v=>v.value&&alias(v.value)),[],"a caller of another tenant is sent nothing");
  }finally{await near.close();await far.close()}
}

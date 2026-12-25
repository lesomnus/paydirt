export async function notificationCases(service,account,tenant,actor,opts){
  const group={key:{case:"name",value:"jobs"}}, hidden={key:{case:"name",value:"private"}};
  const svc=service, reader=opts("notices"), publisher=opts("publisher");
  const req={tenantId:tenant,topics:[group]};
  const add=async(key,topic=group,source=actor)=>svc.add({tenantId:tenant,topic,kind:"job.done",sourceId:source,idempotencyKey:key},publisher);
  const eq=(a,b,why)=>{if(JSON.stringify(a)!==JSON.stringify(b))throw Error(why+" "+JSON.stringify(a)+" / "+JSON.stringify(b))};
  const rejected=async(call,code)=>{try{await call}catch(e){eq(e.code,code,"unexpected error "+e);return}throw Error("expected RPC failure "+code)};
  const ids=vs=>vs.map(v=>String(v.id));
  const oldest=await add("first");const again=await add("first");eq(String(again.id),String(oldest.id),"publication retry");
  await rejected(add("first",hidden),6);
  const next=await add("second"),other=await add("hidden",hidden);
  eq(String((await svc.get({ref:{id:oldest.id}},opts("manyNotices"))).id),String(oldest.id),"Get must use the full tenant grant");
  await rejected(svc.get({ref:{id:oldest.id}},opts("foreignNotices")),5);
  await rejected(svc.get({ref:{id:other.id}},opts("manyNotices")),5);
  await rejected(svc.get({ref:{id:other.id}},reader),5);
  await rejected(svc.read({...req,topics:[group,hidden]},reader),7);
  const mark=(rows,opt=reader)=>svc.mark({tenantId:tenant,refs:rows.map(v=>({id:v.id}))},opt);
  await rejected(mark([oldest,other]),5);
  eq((await svc.count({...req,filter:{unreadOnly:true}},reader)).count.toString(),"2","failed mark changed receipts");
  const firstPage=await svc.read({...req,size:1},reader);
  if(!firstPage.next)throw Error("missing notification cursor");
  await rejected(svc.read({...req,cursor:firstPage.next,filter:{kinds:["job.done"]}},reader),3);
  const secondPage=await svc.read({...req,cursor:firstPage.next},reader);
  eq(ids(secondPage.items.map(x=>x.notification)),ids([oldest]),"next page");
  const marked=await mark([next]);const retry=await mark([next]);
  eq(String(marked.items[0].id),String(retry.items[0].id),"receipt changed");eq(String(retry.items[0].dateRead.seconds),String(marked.items[0].dateRead.seconds),"first read lost");
  const unread=await svc.read({...req,size:1,filter:{kinds:["job.done"],sourceIds:[actor],unreadOnly:true}},reader);
  eq(ids(unread.items.map(i=>i.notification)),ids([oldest]),"filter before page");eq(unread.next,"","trailing cursor");
  const counts=await svc.count(req,reader);eq([String(counts.count),String(counts.sourceCount)],["2","1"],"distinct sources");
  await rejected(mark([]),3);await rejected(mark([oldest,oldest]),3);
  const control=new AbortController(),stream=svc.listen(req,{...reader,signal:control.signal,timeoutMs:12000})[Symbol.asyncIterator]();
  try{
    eq((await stream.next()).value.event.case,"ready","listen was not ready");
    await add("after-ready");eq((await stream.next()).value.event.case,"invalidated","missing invalidation");
  }finally{control.abort();await stream.return?.()}
  const as=opts("noMember");
  eq((await account.read({topics:[group]},as)).items.length,0,"account read tenant notices");
  await rejected(account.read({topics:[group],tenantId:tenant},as),3);
  await requestCases(svc,tenant,actor,opts);
}

// What payday's `notify` holds a request to: each is told on its own.
async function requestCases(svc,tenant,actor,opts){
  const named=name=>({key:{case:"name",value:name}}),jobs=named("jobs");
  const as=opts("manyTopics"),reader=opts("notices"),service=opts("noReader");
  const same=(a,b,why)=>{if(JSON.stringify(a)!==JSON.stringify(b))throw Error(why+": "+JSON.stringify(a)+", not "+JSON.stringify(b))};
  const refused=async(call,code,why,field)=>{
    let e;try{await call}catch(v){e=v}
    if(!e)throw Error(why+": was taken");
    same(e.code,code,why+": "+e);
    if(field){
      const at=(e.details??[]).filter(d=>d.type==="google.rpc.BadRequest").map(d=>new TextDecoder().decode(d.value));
      if(!at.some(v=>v.includes(field)))throw Error(why+": names no "+field+": "+e);
    }
  };
  const failed=[];
  const holds=async(what,run)=>{try{await run()}catch(e){failed.push(what+": "+(e.message??e))}};
  await holds("a count is of the topic asked for in its place",async()=>{
    const topics=[named("zero"),jobs,named("empty")];
    const got=await svc.count({tenantId:tenant,topics},as);
    same(got.topics.map(t=>t.topic.key.value),["zero","jobs","empty"],"order");
    same(got.topics.map(t=>t.count>0n),[false,true,false],"counts");
  });
  await holds("too many topics are refused at topics",async()=>{
    const topics=Array.from({length:101},(_,i)=>named("t"+i));
    for(const method of ["list","read","count"])await refused(svc[method]({tenantId:tenant,topics},as),3,method,"topics");
    await refused(svc.count({tenantId:tenant,topics:[...topics.slice(1),named("t1")]},reader),3,"twice, and not one's to read");
  });
  await holds("a publisher needs no reader",async()=>{
    const add=()=>svc.add({tenantId:tenant,topic:jobs,kind:"job.done",idempotencyKey:"of-a-service"},service);
    const made=await add();same(String((await add()).id),String(made.id),"published again");
    await refused(svc.read({tenantId:tenant,topics:[jobs]},service),9,"Read");
    await refused(svc.get({ref:{id:made.id}},service),9,"Get");
    await refused(svc.mark({tenantId:tenant,refs:[{id:made.id}]},service),9,"Mark");
  });
  await holds("a filter names each once",async()=>{
    for(const method of ["read","count"])for(const filter of [{kinds:["job.done","job.lost","job.done"]},{sourceIds:[actor,actor]}])
      await refused(svc[method]({tenantId:tenant,topics:[jobs],filter},reader),3,method+" of "+Object.keys(filter));
  });
  await holds("a cursor is its credential's",async()=>{
    const req={tenantId:tenant,topics:[jobs],size:1},few=opts("fewNotices");
    const {next}=await svc.read(req,reader);
    await svc.read({...req,cursor:next},reader);
    await refused(svc.read({...req,cursor:next},few),3,"of one that may call less");
    await svc.read({...req,cursor:(await svc.read(req,few)).next},few);
  });
  if(failed.length)throw Error(failed.length+" of the notification requests:\n"+failed.join("\n"));
}


import assert from "node:assert/strict";
import {Code} from "@connectrpc/connect";

// payday#429 (`reason_test.go`): what a call says it is made for, in
// `payday-reason-bin`, is on every line of the trail its writes make; a call
// that says nothing leaves the column NULL; what cannot be kept is refused
// before anything is written; a layer says it over the caller, or takes it out.
// `reasons(id, action)` reads the column off the table, NULL as null.
export async function reasonCases(robot,own,tenant,reasons) {
  const ref=id=>({key:{case:"id",value:id}});
  const because=(v,extra={})=>({headers:{...own.headers,"payday-reason-bin":Buffer.from(v).toString("base64"),...extra}});
  const add=(alias,o=own)=>robot.add({tenant:ref(tenant),alias},o);
  const patch=(id,alias,o)=>robot.patch({ref:ref(id),alias,dateUpdatedForce:true},o);
  const action=m=>"/app.RobotService/"+m;

  const v=await add("reason-01");
  assert.deepEqual(reasons(v.id,action("Add")),[null],"a write that said nothing said an empty string");
  await patch(v.id,"reason-02",because("10월 정기 점검에서 바뀐 이름"));
  assert.deepEqual(reasons(v.id,action("Patch")),["10월 정기 점검에서 바뀐 이름"]);

  // An Erase, which has nothing else to say.
  const gone=await add("reason-erased");
  await robot.erase(ref(gone.id),because("decommissioned after the flood"));
  assert.deepEqual(reasons(gone.id,action("Erase")),["decommissioned after the flood"]);

  // On every line of one call: an AddMany, and the two writes a layer makes in one call.
  const many=await robot.addMany({items:["reason-11","reason-12","reason-13"].map(alias=>({tenant:ref(tenant),alias}))},because("the second line's arms"));
  assert.equal(many.items.length,3);
  for(const r of many.items)assert.deepEqual(reasons(r.id,action("AddMany")),["the second line's arms"]);
  const [first,second]=[await add("reason-pair-1"),await add("reason-pair-2")];
  await robot.renamePair({first:ref(first.id),second:ref(second.id),firstAlias:"reason-pair-3",secondAlias:"reason-pair-4"},because("the sensor was recalibrated"));
  for(const id of [first.id,second.id])assert.deepEqual(reasons(id,action("RenamePair")),["the sensor was recalibrated"]);

  // Refused whole when it cannot be kept: not text, longer than a row holds.
  const count=id=>reasons(id,action("Add")).length;
  for(const [alias,bad] of [["reason-not-text",Buffer.from([0xff,0xfe])],["reason-too-long","가".repeat(1024/3+1)]]){
    await assert.rejects(add(alias,because(bad)),e=>e.code===Code.InvalidArgument);
    assert.equal((await robot.list({size:200},own)).items.filter(r=>r.alias===alias).length,0,"the write was made");
  }
  // And refused on a read too: it is read of every call.
  await assert.rejects(robot.get({ref:ref(v.id)},because(Buffer.from([0xff]))),e=>e.code===Code.InvalidArgument);
  // One at the limit is kept whole, and the space around one is not kept.
  const at="a".repeat(1024);
  const kept=await add("reason-at-the-limit",because(" "+at+" "));
  assert.equal(count(kept.id),1);
  assert.deepEqual(reasons(kept.id,action("Add")),[at]);

  // A layer that knows why says it over what the caller said, and with nothing takes it out.
  for(const [say,expected] of [["a correction the tenant's operator asked for","a correction the tenant's operator asked for"],["",null]]){
    const r=await add("reason-layer-"+(say?"words":"none"));
    await patch(r.id,"reason-layer-patched-"+(say?"words":"none"),because("what the caller said",{"x-because":say}));
    assert.deepEqual(reasons(r.id,action("Patch")),[expected]);
  }
}

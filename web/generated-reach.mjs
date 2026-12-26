// Start a generated app's processes before their PostgreSQL listens, and where none ever does.
import assert from "node:assert/strict";
import {execFileSync,spawn} from "node:child_process";
import {randomBytes} from "node:crypto";
import {once} from "node:events";
import {mkdtemp,rm,writeFile} from "node:fs/promises";
import {connect,createServer} from "node:net";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {freePorts,reached,started} from "./server-start.mjs";
const app=process.env.GENERATED_APP;
const folder=await mkdtemp(join(tmpdir(),"paydirt-reach-"));
const at=port=>`postgres://postgres@127.0.0.1:${port}/postgres`;
// A process of the app, and what it says on stderr, which is also this one's.
function run(args,env,said=()=>{}){
  const child=spawn(app,args,{cwd:folder,env:{...process.env,...env},stdio:["ignore","ignore","pipe"]});
  const v={child,log:"",done:once(child,"close")};
  child.stderr.setEncoding("utf8").on("data",s=>{process.stderr.write(s);v.log+=s;said(v.log);});
  return v;
}
// An address that begins to hand its connections on to `target` a second after
// `said` is told of the first refusal.
function late(port,target){
  const sockets=new Set();let due;
  const server=createServer(front=>{
    const back=connect(Number(target.port)||5432,target.hostname);
    sockets.add(front);front.pipe(back).pipe(front);
    front.on("error",()=>back.destroy());back.on("error",()=>front.destroy());
    front.on("close",()=>{sockets.delete(front);back.destroy()});back.on("close",()=>front.destroy());
  });
  return {
    said(log){if(!due&&log.includes("cannot be reached; trying again"))due=setTimeout(()=>server.listen(port,"127.0.0.1"),1000);},
    stop(){clearTimeout(due);for(const s of sockets)s.destroy();server.close(()=>{});},
  };
}
const config=watch=>writeFile(join(folder,"app.json"),JSON.stringify({listen:"127.0.0.1:0",service_name:"reach",watch,assets:{dir:"assets"}}));
const [never,first,second,listen]=await freePorts(4);
try{
  await config({broker:"memory"});
  const began=performance.now();
  const gone=run(["migrate"],{DATABASE_URL:at(never)});
  const [code]=await gone.done,took=performance.now()-began;
  assert.notEqual(code,0);
  assert(took>=10_000&&took<20_000,`it stopped after ${took}ms`);
  assert(gone.log.match(/level=WARN msg="db: cannot be reached; trying again"/g).length>=5);
  assert.match(gone.log,/level=ERROR msg="db: cannot be reached; giving up" attempts=\d/);
  assert.match(gone.log,/Error: .*not reached in 10.*Connection refused/);
  console.log("a database that never listens stops migrate after",Math.round(took),"ms");

  if(process.env.DATABASE_URL?.startsWith("postgres")){
    const ddl=sql=>execFileSync("psql",[process.env.DATABASE_URL,"-Xq","-v","ON_ERROR_STOP=1","-c",sql],{stdio:"pipe"});
    const schema="pd_reach_"+randomBytes(8).toString("hex");
    const target=new URL(process.env.DATABASE_URL);
    const through=port=>{const u=new URL(target);u.hostname="127.0.0.1";u.port=String(port);u.searchParams.set("options","-csearch_path="+schema);return u.href;};
    ddl("CREATE SCHEMA "+schema);
    try{
      let slow=late(first,target);
      try{
        const v=run(["migrate"],{DATABASE_URL:through(first)},slow.said);
        assert.equal((await v.done)[0],0,v.log);
        assert.match(v.log,/level=INFO msg="db: reached" attempts=[3-9]/);
      }finally{slow.stop();}
      // The broker's is a server's first contact here, and the store's finds it there.
      await config({broker:"postgres"});
      slow=late(second,target);
      const address="127.0.0.1:"+listen;
      const v=run([],{DATABASE_URL:through(second),PAYDIRT_LISTEN:address,PAYDIRT_PRINCIPALS:"{}"},slow.said);
      try{
        await started(v.child,reached("http://"+address));
        assert.match(v.log,/level=INFO msg="watch.broker: postgres: reached" attempts=[3-9]/);
        assert(!v.log.includes('"db: '),v.log);
      }finally{v.child.kill();await v.done;slow.stop();}
      // What it answers is not waited on.
      const nowhere=new URL(target);nowhere.pathname="/paydirt_nonesuch";
      const no=run(["migrate"],{DATABASE_URL:nowhere.href});
      assert.notEqual((await no.done)[0],0);
      assert.match(no.log,/does not exist/);assert(!no.log.includes("cannot be reached"),no.log);
      console.log("migrate and the server waited for a database that listened late");
    }finally{ddl(`DROP SCHEMA ${schema} CASCADE`);}
  }
}finally{await rm(folder,{recursive:true,force:true});}

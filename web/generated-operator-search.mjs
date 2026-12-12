// payday's internal/apptest/cmd/pdcmd_search_test.go against a generated app's own
// operator CLI: `search` at the top of the tree, run as a person runs it, over the
// wire to a server of the app in a directory and a database of its own -- a tenant
// and the two robots payday's `searchable` makes, and nothing else -- with a memory
// broker and no engine.
//
// Where the fleet differs from payday's test app: its type with no List is
// app.Reading, where payday's says app.Machine; and a server that serves no search
// is one that mounts ResourceService with none (resource::mount's `search`), where
// payday's hands pd.Search to nothing.
import assert from "node:assert/strict";
import {spawn,spawnSync,execFile,execFileSync} from "node:child_process";
import {promisify} from "node:util";
import {createServer} from "node:http";
import {createServer as listener} from "node:net";
import {mkdtemp,rm,writeFile} from "node:fs/promises";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {randomBytes} from "node:crypto";
import {setTimeout as delay} from "node:timers/promises";

const uuid=b64=>Buffer.from(b64,"base64").toString("hex").replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/,"$1-$2-$3-$4-$5");
const fields=line=>line.trim().split(/\s+/);
const freePort=()=>new Promise((resolve,reject)=>{const l=listener();l.once("error",reject);l.listen(0,"127.0.0.1",()=>{const {port}=l.address();l.close(()=>resolve(port));});});

export async function operatorSearchCases(app,env){
  const cwd=await mkdtemp(join(tmpdir(),"operator-search-"));
  const tenant=randomBytes(16);tenant[6]=(tenant[6]&15)|128;tenant[8]=(tenant[8]&63)|128;tenant[9]=1;
  const token=randomBytes(24).toString("hex");
  const port=await freePort();
  const listen="127.0.0.1:"+port;
  await writeFile(join(cwd,"app.json"),JSON.stringify({listen,service_name:"operator-search",watch:{broker:"memory"},assets:{dir:"assets"}}));
  const own={...env,DATABASE_URL:join(cwd,"search.sqlite3"),PAYDIRT_PRINCIPALS:JSON.stringify({[token]:tenant.toString("hex")}),PAYDIRT_LISTEN:listen};
  delete own.PAYDIRT_URL;delete own.PAYDIRT_TOKEN;
  execFileSync(app,["app.Tenant","Add",JSON.stringify({id:tenant.toString("base64"),alias:"acme"})],{cwd,env:own});
  const server=spawn(app,[],{cwd,env:own,stdio:["ignore","inherit","inherit"]});
  const exited=new Promise(resolve=>server.once("exit",resolve));
  const baseUrl="http://127.0.0.1:"+port;
  const run=(...args)=>{
    const r=spawnSync(app,args,{cwd,env:{...own,PAYDIRT_URL:baseUrl,PAYDIRT_TOKEN:token},encoding:"utf8"});
    return {ok:r.status===0,stdout:r.stdout,stderr:r.stderr};
  };
  try{
    let up=false;for(let i=0;i<150&&server.exitCode===null;i++){try{await fetch(baseUrl);up=true;break}catch{await delay(50)}}
    assert(up,"the search server did not start");
    // payday's `searchable`: two robots a search finds by "arm", added as the tenant.
    const arms=[];
    for(const alias of ["arm-01","arm-02"]){
      const res=await fetch(baseUrl+"/app.RobotService/Add",{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer "+token},body:JSON.stringify({tenant:{id:tenant.toString("base64")},alias})});
      const row=await res.json();
      assert.equal(res.status,200,JSON.stringify(row));
      arms.push(uuid(row.id));
    }

    // TestSearchIsACommand: `search` is at the top of the tree, beside the entities,
    // because an entity of this app declares a search; it travels the whole stack, and
    // its table says of each row what it is, what it is called and which row exactly.
    {
      assert(run("completion").stdout.split(/\s+/).includes("search"),"beside the entities");
      const got=run("search","--type","robot","arm");
      assert(got.ok,got.stderr);
      const lines=got.stdout.trim().split("\n");
      assert.equal(lines.length,3,got.stdout);
      assert.deepEqual(fields(lines[0]),["TYPE","NAME","ID"]);
      assert.deepEqual(fields(lines[1]),["app.Robot","arm-01",arms[0]]);
      assert.deepEqual(fields(lines[2]),["app.Robot","arm-02",arms[1]]);
      assert.equal(got.stderr,"","an answer that is the whole of it says nothing more");
    }

    // TestSearchFlagsAreTheRequest: each flag is the field of the request it names, and
    // the trailing protojson is merged over them, as on every command.
    {
      // a type by its full name, a field, a match and a limit
      let got=run("search","-t","app.Robot","-f","alias","--match","exact","-o","name","arm-02");
      assert(got.ok,got.stderr);
      assert.equal(got.stdout.trim(),arms[1]);
      got=run("search","-t","robot","--match","prefix","--limit","1","-o","name","ARM");
      assert(got.ok,got.stderr);
      assert.equal(got.stdout.trim(),arms[0]);
      // a field no type declares is the server's refusal
      got=run("search","-t","robot","-f","serial","arm");
      assert(!got.ok);
      assert(got.stderr.includes("serial"),got.stderr);
      // a type word no entity answers to is refused before the call
      got=run("search","-t","robots","arm");
      assert(!got.ok);
      assert(got.stderr.includes("--type robots"),got.stderr);
      assert(got.stderr.includes("robot"),"it names what there is");
      // the trailing request wins
      got=run("search","-t","robot","-o","name","arm",'{"query":"arm-02"}');
      assert(got.ok,got.stderr);
      assert.equal(got.stdout.trim(),arms[1]);
      // a match that is none is the command line's mistake
      got=run("search","--match","fuzzy","arm");
      assert(!got.ok);
    }

    // TestSearchSaysWhenTheAnswerIsNotTheWholeOfIt: a row matched past the limit is
    // said, and so is each type the search did not read to the end -- here a reading,
    // which has no List for a search with no engine to read -- on stderr, whatever the
    // format, so that what is on stdout is the answer and nothing else.
    for(const o of ["table","json"]){
      const got=run("search","--limit","1","-o",o,"arm");
      assert(got.ok,got.stderr);
      assert(got.stderr.includes("more rows may match than are shown"),o+": "+got.stderr);
      assert(got.stderr.includes("app.Reading was not searched to the end: it has no List"),o+": "+got.stderr);
      assert(!got.stdout.includes("not searched to the end"),o);
    }

    // TestSearchFormats: the structure-writing formats write the answer whole -- the
    // rows, `more` and `incomplete` -- and the table and `pretty`, the default, are the
    // same table.
    {
      // json
      let got=run("search","--limit","1","-o","json","arm");
      assert(got.ok,got.stderr);
      const v=JSON.parse(got.stdout);
      assert.equal(v.hits.length,1);
      assert.equal(v.hits[0].value["@type"],"type.googleapis.com/app.Robot");
      assert.equal(v.hits[0].value.alias,"arm-01");
      assert.equal(v.more,true);
      assert(v.incomplete.some(i=>i.type==="app.Reading"&&i.reason==="REASON_NO_LIST"),got.stdout);
      // prototext
      got=run("search","-t","robot","-o","prototext","arm-01");
      assert(got.ok,got.stderr);
      assert(got.stdout.includes("hits") && got.stdout.includes("arm-01"),got.stdout);
      // a template reads the names json prints
      got=run("search","-t","robot","-o","template={{range .hits}}{{.value.alias}} {{end}}","arm");
      assert(got.ok,got.stderr);
      assert.equal(got.stdout.trim(),"arm-01 arm-02");
      // pretty is the table
      const pretty=run("search","-t","robot","arm"),table=run("search","-t","robot","-o","table","arm");
      assert(pretty.ok && table.ok,pretty.stderr+table.stderr);
      assert.equal(pretty.stdout,table.stdout);
      assert(pretty.stdout.includes(arms[0]));
      // nothing found
      got=run("search","-t","robot","-o","table","nothing-like-it");
      assert(got.ok,got.stderr);
      assert.equal(got.stdout.trim(),"(none)");
    }

    // TestSearchSaysADeploymentServesNone: a server that serves no search answers
    // Unimplemented, and the command says that in words.
    {
      const none=createServer((req,res)=>{
        req.resume();
        res.writeHead(501,{"Content-Type":"application/json"});
        res.end(JSON.stringify({code:"unimplemented",message:"method Search not implemented"}));
      });
      await new Promise(resolve=>none.listen(0,"127.0.0.1",resolve));
      try{
        // Not spawnSync: the server is in this process, and answers only while it waits.
        const url="http://127.0.0.1:"+none.address().port;
        await assert.rejects(promisify(execFile)(app,["search","arm"],{cwd,env:{...own,PAYDIRT_URL:url,PAYDIRT_TOKEN:token}}),e=>{
          assert(e.stderr.includes("this deployment serves no search"),e.stderr);
          assert(e.stderr.includes("resource::mount"),e.stderr);
          return true;
        });
        assert(run("completion").stdout.split(/\s+/).includes("search"),"the command is there all the same");
      }finally{await new Promise(resolve=>none.close(resolve));}
    }
  }finally{
    server.kill();await exited;
    await rm(cwd,{recursive:true,force:true});
  }
}

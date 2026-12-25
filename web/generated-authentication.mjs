// Local discovery, keys and Connect introspection use the same external fleet server as applications.
import {presenceCases} from "./generated-presence.mjs";
import assert from "node:assert/strict";
import {createServer} from "node:http";
import {generateKeyPairSync,randomBytes,sign} from "node:crypto";
import {spawn,execFileSync} from "node:child_process";
import {mkdtemp,readFile,writeFile,rm} from "node:fs/promises";
import {chromium} from "playwright";
import {createServer as viteServer} from "vite";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {setTimeout as delay} from "node:timers/promises";
const tmp=await mkdtemp(join(tmpdir(),"fleet-auth-")),tenant=randomBytes(16);tenant[6]=128;tenant[8]=128;tenant[9]=1;
const device=Buffer.from(tenant), person=Buffer.from(tenant);device[9]=person[9]=2;person[15]^=1;
const revocation=join(tmp,"badge-revoked");
let kid="one",pair=generateKeyPairSync("rsa",{modulusLength:2048}),down=false,child;
const listen=s=>new Promise(resolve=>s.listen(0,"127.0.0.1",resolve));
const stop=s=>new Promise(resolve=>s.close(resolve));
const provider=createServer(async(req,res)=>{
 const send=(status,data)=>{res.writeHead(status,{"Content-Type":"application/json"});res.end(JSON.stringify(data))};
 if(req.url==="/.well-known/openid-configuration")return send(200,{issuer,jwks_uri:issuer+"/keys"});
 if(req.url==="/keys")return send(200,{keys:[{...pair.publicKey.export({format:"jwk"}),kid,alg:"RS256",use:"sig"}]});
 if(req.url==="/payday.TokenService/Introspect"){
   if(down||req.headers.authorization!=="Bearer service-secret")return send(503,{code:"unavailable"});
   let body="";for await(const part of req)body+=part;
   const token=JSON.parse(body).token;if(!["opaque","narrow","expired"].includes(token))return send(404,{code:"not_found"});
   return send(200,{tenant:"fleet",alias:"read",grant:{anyTenant:true,anySet:true,anyAction:token!=="narrow",actions:[]},
       dateExpired:new Date(Date.now()+(token==="expired"?-3600000:3600000)).toISOString()});
 }
 send(404,{})
});
await listen(provider);const issuer="http://127.0.0.1:"+provider.address().port;
const where=createServer();await listen(where);const address="127.0.0.1:"+where.address().port;await stop(where);
const enc=v=>Buffer.from(JSON.stringify(v)).toString("base64url");
function jwt(extra={}){const now=Math.floor(Date.now()/1000);const input=enc({alg:"RS256",kid,typ:"at+jwt"})+"."+enc({iss:issuer,sub:"user",aud:"fleet",client_id:"browser",jti:"local",iat:now,exp:now+120,auth_time:now,...extra});return input+"."+sign("sha256",Buffer.from(input),pair.privateKey).toString("base64url")}
const call=(rpc,token,extra={},body={})=>fetch("http://"+address+"/app.RobotService/"+rpc,{method:"POST",headers:{"content-type":"application/json","connect-protocol-version":"1",...(token?{authorization:"Bearer "+token}:{}),...extra},body:JSON.stringify(body)});
try{
 const config={listen:address,service_name:"auth",watch:{broker:"memory"},assets:{dir:"assets"},authentication:{oidc:{issuer,audience:"fleet"},introspection:{url:issuer,bearer_env:"FLEET_BILLING"},bindings:{"oidc:user":{tenant:tenant.toString("hex"),actor:device.toString("hex")},"remote:fleet/read":tenant.toString("hex")},sessions:true}};
 await writeFile(join(tmp,"app.json"),JSON.stringify(config));const env={...process.env,PAYDIRT_LISTEN:address,DATABASE_URL:join(tmp,"db"),FLEET_BILLING:"service-secret",FLEET_DEVICE:device.toString("hex"),FLEET_BADGE:person.toString("hex"),FLEET_REVOCATION:revocation,PAYDIRT_PRINCIPALS:"{}"};
 execFileSync(process.env.GENERATED_APP,["app.Tenant","Add",JSON.stringify({id:tenant.toString("base64"),alias:"tenant"})],{env,cwd:tmp});
 execFileSync(process.env.GENERATED_APP,["app.Holder","Add",JSON.stringify({id:device.toString("base64"),tenant:{id:tenant.toString("base64")},alias:"device"})],{env,cwd:tmp});
 child=spawn(process.env.GENERATED_APP,[],{env,cwd:tmp,stdio:"inherit"});
 for(let i=0;i<120;i++){try{await fetch("http://"+address);break}catch{await delay(50)}}
 const ok=async(r,n)=>{assert.equal(r.status,200,await r.clone().text());assert.equal((await r.json()).value,n)};
 const denied=async(r,code)=>assert.equal((await r.json()).code,code);
 // payday's Sessions.Handler: a cookie naming a session this server no longer has is refused and
 // cleared with the attributes it was set with; a live session refused for anything else keeps it.
 const cleared="__Host-pd_session=; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=0";
 const clears=(r,why)=>assert.deepEqual(r.headers.getSetCookie(),[cleared],why);
 const keeps=(r,why)=>assert.deepEqual(r.headers.getSetCookie(),[],why);
 const files=(method,headers={},body)=>fetch("http://"+address+"/files/",{method,headers:{"content-type":"application/octet-stream",...headers},body});
 const envelope=v=>{const b=Buffer.from(JSON.stringify(v)),e=Buffer.alloc(5+b.length);e.writeUInt32BE(b.length,1);b.copy(e,5);return e};
 const watch=headers=>fetch("http://"+address+"/app.RobotService/Watch",{method:"POST",headers:{"content-type":"application/connect+json","connect-protocol-version":"1",...headers},body:envelope({})});
 await ok(await call("Who",jwt()),2);
 // The signed credential must resolve consistently when independent requests overlap.
 const concurrentToken=jwt();
 for(const n of [2,4,16]){
   const results=await Promise.all(Array.from({length:n},()=>call("List",concurrentToken)));
   for(const result of results) assert.equal(result.status,200,await result.text());
 }
 await presenceCases({address,call,jwt,tenant,person,device,revocation,url:env.DATABASE_URL});
 await denied(await call("Who",jwt({aud:"wrong"})),"unauthenticated");
 await denied(await call("Who",jwt({exp:5})),"unauthenticated");
 await denied(await call("Who",jwt({sub:"unbound"})),"unauthenticated");
 await delay(1100);kid="two";pair=generateKeyPairSync("rsa",{modulusLength:2048});await ok(await call("Who",jwt()),2);
 await ok(await call("Who","opaque"),3);await denied(await call("Who","narrow"),"permission_denied");
 await denied(await call("Who","expired"),"unauthenticated");await denied(await call("Who","unknown"),"unauthenticated");
 down=true;await denied(await call("Who","opaque"),"unavailable");down=false;
 const login=await call("Login",jwt(),{},{value:15});assert.equal(login.status,200,await login.clone().text());
 const cookie=login.headers.get("set-cookie");for(const a of ["__Host-pd_session=","Secure","HttpOnly","Path=/"])assert(cookie.includes(a));
 const session={cookie:cookie.split(";")[0],"payday-identity":"oidc:user"};
 await ok(await call("Who",null,session),2);
 const uploaded=await files("POST",{cookie:session.cookie},"x");assert.equal(uploaded.status,201,await uploaded.text());keeps(uploaded);
 // payday's portrait route, served as HolderService/Get through the same chain (`webcall`): a session
 // is its credential as it is a call's, and the chain's answer about the cookie reaches the browser.
 const uuid=b=>b.toString("hex").replace(/(.{8})(.{4})(.{4})(.{4})(.{12})/,"$1-$2-$3-$4-$5");
 const portrait=headers=>fetch("http://"+address+"/holders/"+uuid(device)+"/portrait",{headers});
 const pictured=await portrait({cookie:session.cookie,"payday-identity":"oidc:user"});assert.equal(pictured.status,404,await pictured.clone().text());keeps(pictured);await denied(pictured,"not_found");
 const other=await call("Who",null,{...session,"payday-identity":"other"});keeps(other,"a live session was cleared for a page it is not the session of");await denied(other,"unauthenticated");
 const twice=await call("Who",null,{cookie:session.cookie+"; "+session.cookie});keeps(twice,"two cookies of the name are not this server's to clear");await denied(twice,"unauthenticated");
 const exit=await call("Logout",null,session);assert.deepEqual(exit.headers.getSetCookie(),[cleared]);
 const gone=await call("Who",null,session);clears(gone,"the browser was left carrying a key nothing holds");await denied(gone,"unauthenticated");
 const goneFile=await files("POST",{cookie:session.cookie},"x");assert.equal(goneFile.status,401,await goneFile.clone().text());clears(goneFile,"a file request left the dead key in place");await denied(goneFile,"unauthenticated");
 const gonePortrait=await portrait({cookie:session.cookie});assert.equal(gonePortrait.status,401,await gonePortrait.clone().text());clears(gonePortrait,"a portrait left the dead key in place");await denied(gonePortrait,"unauthenticated");
 const goneStream=await watch(session);clears(goneStream,"a stream's opening refusal left the dead key in place");assert.match(await goneStream.text(),/unauthenticated/);
 const short=await call("Login",jwt(),{},{value:1});await delay(1100);
 const expired=await call("Who",null,{cookie:short.headers.get("set-cookie").split(";")[0]});clears(expired,"an expired session's cookie was kept");await denied(expired,"unauthenticated");
 const sdk=await viteServer({server:{port:0,host:"127.0.0.1",proxy:{"/app.":{target:"http://"+address},"/files":{target:"http://"+address}}},logLevel:"error"});
 let browser;
 try{
   await sdk.listen();browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH});
   const page=await browser.newPage();
   await page.route("**/auth-check",route=>route.fulfill({body:"<!doctype html><title>Session test</title>",contentType:"text/html"}));
   await page.goto("http://127.0.0.1:"+sdk.httpServer.address().port+"/auth-check");
   const bytes=Array.from(await readFile(join(process.env.CELL_PROJECT,"generated/storage/descriptors.binpb")));
   const results=await page.evaluate(async({token,bytes})=>{
     const request=(rpc,auth)=>fetch("/app.RobotService/"+rpc,{method:"POST",headers:{"content-type":"application/json",...(auth?{authorization:"Bearer "+auth}:{})},body:'{"value":30}'});
     const login=await request("Login",token);if(!login.ok)throw Error(await login.text());
     const {who}=await import("/generated-auth-sdk.js");
     const ok=await who("oidc:user",bytes);
     async function status(identity){try{await who(identity,bytes);return 0}catch(e){return e.code}}
     const mismatch=await status("other");const visible=document.cookie;
     await request("Logout");return [ok,mismatch,visible,await status("oidc:user")];
   },{token:jwt(),bytes});
   assert.deepEqual(results,[2,16,"",16]);
   // A browser's own jar, signed out from somewhere else: the answer to the next call, file request or
   // stream drops the cookie, and nothing in the page ever named it.
   const jar=async()=>(await page.context().cookies()).filter(c=>c.name==="__Host-pd_session");
   for(const [what,status] of [["call",401],["file",401],["stream",200]]){
     await page.evaluate(async token=>{const r=await fetch("/app.RobotService/Login",{method:"POST",headers:{"content-type":"application/json",authorization:"Bearer "+token},body:'{"value":30}'});if(!r.ok)throw Error(await r.text())},jwt());
     const [held]=await jar();assert(held,what+": the sign-in set no cookie");
     const out=await call("Logout",null,{cookie:held.name+"="+held.value});assert.equal(out.status,200);
     assert.equal((await jar()).length,1,what+": the browser lost the cookie before it was told to");
     const got=await page.evaluate(async({what,body})=>{
       const r=what==="call"?await fetch("/app.RobotService/Who",{method:"POST",headers:{"content-type":"application/json"},body:"{}"})
         :what==="file"?await fetch("/files/",{method:"POST",headers:{"content-type":"application/octet-stream"},body:"x"})
         :await fetch("/app.RobotService/Watch",{method:"POST",headers:{"content-type":"application/connect+json"},body:new Uint8Array(body)});
       await r.arrayBuffer();return r.status;
     },{what,body:Array.from(envelope({}))});
     assert.equal(got,status,what);
     assert.deepEqual(await jar(),[],what+": the browser was told to drop it");
   }
 }finally{await browser?.close();await sdk.close()}
 // `/session`, which the app mounts from one function: a page exchanges the credential it has for a cookie.
 const at=(method,headers={})=>fetch("http://"+address+"/session",{method,headers});
 const begun=await at("POST",{authorization:"Bearer "+jwt()});assert.equal(begun.status,204,await begun.clone().text());
 const [given]=begun.headers.getSetCookie();for(const a of ["__Host-pd_session=","Secure","HttpOnly","Path=/","SameSite=Lax"])assert(given.includes(a),given);
 const signed={cookie:given.split(";")[0]};
 const which=await(await at("GET",signed)).json();assert.match(which.identity,/^[0-9a-f]{16}$/);assert.deepEqual([which.id,which.tenantId],[uuid(device),uuid(tenant)]);
 await ok(await call("Who",null,{...signed,"payday-identity":which.identity}),2);
 await denied(await call("Who",null,{...signed,"payday-identity":"other"}),"unauthenticated");
 // A token that is asked about at each call begins no session: it would go on after the token is revoked.
 for(const headers of [{},{authorization:"Bearer unknown"},{authorization:"Bearer opaque"}]){const r=await at("POST",headers);assert.equal(r.status,401);keeps(r)}
 const foreign=await at("POST",{authorization:"Bearer "+jwt(),origin:"http://elsewhere.example"});assert.equal(foreign.status,403);keeps(foreign);
 const ended=await at("DELETE",signed);assert.equal(ended.status,204);assert.deepEqual(ended.headers.getSetCookie(),[cleared]);
 const asked=await at("GET",signed);assert.equal(asked.status,401);clears(asked);
 await denied(await call("Who",null,signed),"unauthenticated");
 const stale=await call("Login",jwt());const proof=stale.headers.get("set-cookie").split(";")[0];
 execFileSync(process.env.GENERATED_APP,["app.Holder","Erase",JSON.stringify({id:device.toString("base64")})],{env,cwd:tmp});
 const missingHolder=await call("Who",null,{cookie:proof});
 assert.equal(missingHolder.status,401);keeps(missingHolder,"a live session was cleared for naming nobody");await denied(missingHolder,"unauthenticated");
 console.log("Verified OIDC audience, expiry, rotated keys, remote grants and browser cookie sessions end to end.");
}finally{if(child){const ended=new Promise(r=>child.once("exit",r));child.kill();await ended}await stop(provider);await rm(tmp,{recursive:true,force:true})}

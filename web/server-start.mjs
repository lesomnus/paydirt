// What a test that starts a generated server needs around the start.
import {once} from "node:events";
import {createServer} from "node:net";
import {setTimeout as delay} from "node:timers/promises";

// `n` ports nothing listens on, no two the same: all are held until the last is
// had. A server started after another takes a port of its own. `fetch` keeps the
// connections of an origin, and on the same port could send the new server's
// first call down one the old server has closed.
export async function freePorts(n) {
  const held=[];
  for(let i=0;i<n;i++){const s=createServer();s.listen(0,"127.0.0.1");await once(s,"listening");held.push(s);}
  const ports=held.map(s=>s.address().port);
  await Promise.all(held.map(s=>new Promise(r=>s.close(r))));
  return ports;
}

// Asks `url`, whose answer is to have `status` where one is named.
export const reached=(url,status)=>async signal=>{
  const r=await fetch(url,{signal});await r.arrayBuffer();
  return status===undefined||r.status===status;
};

// Waits until `answers(signal)` is true of the server `child`. One that exited is
// not waited for. What the server said is on stderr, which `child` is to inherit.
export async function started(child,answers,within=30000) {
  const signal=AbortSignal.timeout(within);let last;
  while(!signal.aborted&&child.exitCode===null&&child.signalCode===null){
    try{if(await answers(signal))return;last=undefined;}catch(e){last=e;}
    await delay(30);
  }
  const how=child.exitCode===null&&child.signalCode===null?`did not answer within ${within}ms`:`exited with ${child.signalCode??child.exitCode} before it answered`;
  throw Error("the generated server "+how,{cause:last});
}

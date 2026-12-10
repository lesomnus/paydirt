// The app's own sandbox file, which starts the server with `@lesomnus/payday/sandbox` 0.1.10
// from the app's `sandbox/node_modules` -- not the pinned Payday this tree links for the rest.
import { start as open } from "../rust/sandbox.js";
import { app } from "./client.js";

// The SDK reference page expects one seeded Acme tenant and the Plain test credential.
export async function start(_url:string,onProgress?:(value:unknown)=>void) {
    const id="0199c3f42a108abc8a019f2e1c4d5b6a";
    const binary = btoa(String.fromCharCode(...(id.match(/../g) ?? []).map(b=>parseInt(b,16))));
    const box=await open({onProgress,env:{
        PAYDIRT_PRINCIPALS:JSON.stringify({"sdk-admin":id}),
        PAYDIRT_SERVICE_NAME:"sdk",
        PAYDIRT_ALLOW_GENERAL_WRITES:"true",
        PAYDIRT_SEEDS:JSON.stringify([{entity:"app.Tenant",row:{id:binary,alias:"acme"}}]),
    }});
    return Object.assign(box,{app:app(box.transport)});
}

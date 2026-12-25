// The app's own sandbox file, which starts the server with the published
// `@lesomnus/payday/sandbox` from the app's `sandbox/node_modules` -- not the pinned Payday
// this tree links for the rest. The page calls as `Plain @acme/admin`, who the server has.
import { start as open } from "../rust/sandbox.js";
import { app } from "./client.js";

export async function start(_url:string,onProgress?:(value:unknown)=>void) {
    const box=await open({onProgress});
    return Object.assign(box,{app:app(box.transport)});
}

import { start } from "@lesomnus/payday/sandbox";

// The robot fixture's server, started by Payday's page package as an app's is.
export function openSandbox(principals, mode = "tab") {
  return start({
    url: "/pkg/paydirt_robot_bg.wasm",
    worker: "/server.js",
    mode,
    name: "robot",
    env: { PAYDIRT_PRINCIPALS: JSON.stringify(principals) },
  });
}

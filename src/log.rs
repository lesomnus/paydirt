//! The server's log: standard error, where the server's own lines go, and the
//! worker's console in a browser, which has none.
//!
//! A process may also [hear] every line said, which is how a test reads what
//! a server it runs in process logged.
use std::sync::RwLock;

static HEARD: RwLock<Vec<fn(&str)>> = RwLock::new(Vec::new());

/// Says `line` on the log.
pub fn say(line: &str) {
    #[cfg(not(target_arch = "wasm32"))]
    eprintln!("{line}");
    #[cfg(target_arch = "wasm32")]
    {
        use wasm_bindgen::{JsCast, JsValue};
        let g = js_sys::global();
        if let Ok(console) = js_sys::Reflect::get(&g, &JsValue::from_str("console"))
            && let Ok(f) = js_sys::Reflect::get(&console, &JsValue::from_str("log"))
                .and_then(|f| f.dyn_into::<js_sys::Function>())
        {
            let _ = f.call1(&console, &JsValue::from_str(line));
        }
    }
    for f in HEARD.read().unwrap_or_else(|e| e.into_inner()).iter() {
        f(line);
    }
}

/// Hands `f` every line said from now on, in this process.
pub fn hear(f: fn(&str)) {
    HEARD.write().unwrap_or_else(|e| e.into_inner()).push(f);
}

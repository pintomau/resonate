//! Handler request types for module_loop dispatch.
//!
//! `HandlerRequest` is the message type sent over the `handler_req_tx` channel
//! from `CmDispatcher::send` into each module's `module_loop` tokio task.

use base64::Engine as _;
use serde_json::Value;

/// A request injected into a module_loop via its handler_req channel.
#[derive(Debug)]
pub enum HandlerRequest {
    /// Dispatched by CmDispatcher::send when Resonate routes a wasm-cm://{id}
    /// address to us. Carries the Resonate task identity so the workflow
    /// fiber's Ctx can settle fences and tags against it.
    InvokeWorkflow {
        task_id: String,
        task_version: i64,
        workflow_name: String,
        args: Vec<u8>,
        root_id: String, // promise id of the workflow root
    },
}

/// Parse a HandlerRequest from a CmDispatcher payload.
///
/// Payload shape mirrors transport_exec_wasm.rs's task envelope:
/// ```json
/// {
///   "data": {
///     "task":    { "id": "...", "version": 1 },
///     "promise": { "id": "...", "param": { "data": "<base64-json>" } }
///   }
/// }
/// ```
/// where `param.data` is `base64({"func":"name","args":[...],"version":1})`.
pub fn parse_handler_request(payload: &Value) -> Option<HandlerRequest> {
    let task_id = payload.pointer("/data/task/id")?.as_str()?.to_string();
    let task_version = payload.pointer("/data/task/version")?.as_i64()?;
    let root_id = payload.pointer("/data/promise/id")?.as_str()?.to_string();

    // param.data is base64(JSON({func, args, version})) per the existing
    // wasm:// transport's wire format.
    let param_b64 = payload.pointer("/data/promise/param/data")?.as_str()?;
    let param_bytes = base64::engine::general_purpose::STANDARD
        .decode(param_b64)
        .ok()?;
    let param: Value = serde_json::from_slice(&param_bytes).ok()?;

    let workflow_name = param.get("func")?.as_str()?.to_string();
    let args_raw = serde_json::to_vec(param.get("args")?).ok()?;

    Some(HandlerRequest::InvokeWorkflow {
        task_id,
        task_version,
        workflow_name,
        args: args_raw,
        root_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_payload(func: &str, args: &[&str]) -> Value {
        let inner = json!({ "func": func, "args": args, "version": 1 });
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&inner).unwrap());
        json!({
            "data": {
                "task": { "id": "task-123", "version": 2 },
                "promise": {
                    "id": "promise-abc",
                    "param": { "data": encoded }
                }
            }
        })
    }

    #[test]
    fn parses_valid_payload() {
        let payload = make_payload("greet", &["world"]);
        let req = parse_handler_request(&payload).expect("should parse");
        match req {
            HandlerRequest::InvokeWorkflow {
                task_id,
                task_version,
                workflow_name,
                args,
                root_id,
            } => {
                assert_eq!(task_id, "task-123");
                assert_eq!(task_version, 2);
                assert_eq!(workflow_name, "greet");
                assert_eq!(root_id, "promise-abc");
                // args is the JSON array ["world"] serialised
                let v: serde_json::Value = serde_json::from_slice(&args).unwrap();
                assert_eq!(v, json!(["world"]));
            }
        }
    }

    #[test]
    fn returns_none_on_missing_task_id() {
        let payload = json!({ "data": { "promise": { "id": "p" } } });
        assert!(parse_handler_request(&payload).is_none());
    }
}

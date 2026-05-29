pub mod cm;
pub mod transport_cm_wasm;
#[cfg(feature = "server")]
pub mod transport_exec_bash;
pub mod transport_exec_wasm;
#[cfg(feature = "server")]
pub mod transport_gcps;
#[cfg(feature = "server")]
pub mod transport_http_poll;
#[cfg(feature = "server")]
pub mod transport_http_push;

use std::sync::Arc;

use async_trait::async_trait;

// ---- Per-transport traits ----

#[cfg(feature = "server")]
#[async_trait]
pub trait HttpTransport: Send + Sync {
    async fn send(&self, addr: &HttpAddress, payload: &serde_json::Value);
}

#[cfg(feature = "server")]
#[async_trait]
pub trait PollTransport: Send + Sync {
    async fn send(&self, addr: &PollAddress, payload: &str) -> bool;
}

#[cfg(feature = "server")]
#[async_trait]
pub trait GcpsTransport: Send + Sync {
    async fn send(&self, addr: &GcpsAddress, payload: &serde_json::Value);
}

#[cfg(feature = "server")]
#[async_trait]
pub trait BashTransport: Send + Sync {
    async fn send(&self, address: &str, payload: &serde_json::Value);
}

#[async_trait]
pub trait WasmTransport: Send + Sync {
    async fn send(&self, address: &str, payload: &serde_json::Value);
}

#[async_trait]
pub trait CmTransport: Send + Sync {
    async fn send(&self, addr: &WasmCmAddress, payload: &serde_json::Value);
}

// ---- Trait impls for real transport types ----

#[cfg(feature = "server")]
#[async_trait]
impl HttpTransport for transport_http_push::HttpPushTransport {
    async fn send(&self, addr: &HttpAddress, payload: &serde_json::Value) {
        transport_http_push::HttpPushTransport::send(self, addr, payload).await
    }
}

#[cfg(feature = "server")]
#[async_trait]
impl PollTransport for transport_http_poll::PollRegistry {
    async fn send(&self, addr: &PollAddress, payload: &str) -> bool {
        transport_http_poll::PollRegistry::send_poll(self, addr, payload).await
    }
}

#[cfg(feature = "server")]
#[async_trait]
impl GcpsTransport for transport_gcps::GcpsPubSubTransport {
    async fn send(&self, addr: &GcpsAddress, payload: &serde_json::Value) {
        transport_gcps::GcpsPubSubTransport::send(self, addr, payload).await
    }
}

#[cfg(feature = "server")]
#[async_trait]
impl BashTransport for transport_exec_bash::BashExecTransport {
    async fn send(&self, address: &str, payload: &serde_json::Value) {
        transport_exec_bash::BashExecTransport::send(self, address, payload).await
    }
}

#[async_trait]
impl WasmTransport for transport_exec_wasm::WasmExecTransport {
    async fn send(&self, address: &str, payload: &serde_json::Value) {
        transport_exec_wasm::WasmExecTransport::send(self, address, payload).await
    }
}

// ---- Dispatcher ----

/// Dispatches messages to the appropriate transport by parsing the address once.
/// Routes by URL scheme: http/https → push, poll → SSE, gcps → GCP Pub/Sub,
/// bash → bash exec, wasm → WASM exec.
pub struct TransportDispatcher {
    #[cfg(feature = "server")]
    http: Option<Arc<dyn HttpTransport>>,
    #[cfg(feature = "server")]
    poll: Option<Arc<dyn PollTransport>>,
    #[cfg(feature = "server")]
    gcps: Option<Arc<dyn GcpsTransport>>,
    #[cfg(feature = "server")]
    bash: Option<Arc<dyn BashTransport>>,
    wasm: Option<Arc<dyn WasmTransport>>,
    cm: Option<Arc<dyn CmTransport>>,
}

impl TransportDispatcher {
    #[cfg(feature = "server")]
    pub fn new(
        http: Option<Arc<dyn HttpTransport>>,
        poll: Option<Arc<dyn PollTransport>>,
        gcps: Option<Arc<dyn GcpsTransport>>,
        bash: Option<Arc<dyn BashTransport>>,
        wasm: Option<Arc<dyn WasmTransport>>,
        cm: Option<Arc<dyn CmTransport>>,
    ) -> Self {
        Self {
            http,
            poll,
            gcps,
            bash,
            wasm,
            cm,
        }
    }

    /// Create a dispatcher with only the WASM transport (for android/embedded use).
    /// Called by downstream consumers like `resonate-uniffi`.
    #[cfg(not(feature = "server"))]
    #[allow(dead_code)]
    pub fn new_wasm_only(wasm: Option<Arc<dyn WasmTransport>>) -> Self {
        Self { wasm, cm: None }
    }

    /// Create a dispatcher with only the component-model-async (`wasm-cm://`) transport.
    /// Used by tests in this crate.
    #[cfg(test)]
    pub fn new_with_cm(cm: Option<Arc<dyn CmTransport>>) -> Self {
        Self {
            #[cfg(feature = "server")]
            http: None,
            #[cfg(feature = "server")]
            poll: None,
            #[cfg(feature = "server")]
            gcps: None,
            #[cfg(feature = "server")]
            bash: None,
            wasm: None,
            cm,
        }
    }

    /// Parse the address, route to the correct transport, deliver.
    pub async fn send(&self, address: &str, payload: &serde_json::Value) {
        let kind = payload
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        match parse_address(address) {
            #[cfg(feature = "server")]
            Some(Address::Http(addr)) => match &self.http {
                Some(http) => {
                    tracing::debug!(transport = "http", address = %addr.url, kind = kind, "Dispatching message via HTTP push");
                    http.send(&addr, payload).await;
                }
                None => {
                    tracing::warn!(address = %address, "HTTP push transport disabled, message dropped")
                }
            },
            #[cfg(feature = "server")]
            Some(Address::Poll(addr)) => match &self.poll {
                Some(poll) => {
                    tracing::debug!(transport = "poll", group = %addr.group, kind = kind, "Dispatching message via poll/SSE");
                    let sse_data = serde_json::to_string(payload).unwrap_or_default();
                    poll.send(&addr, &sse_data).await;
                }
                None => {
                    tracing::warn!(address = %address, "HTTP poll transport disabled, message dropped")
                }
            },
            #[cfg(feature = "server")]
            Some(Address::Gcps(addr)) => match &self.gcps {
                Some(gcps) => {
                    tracing::debug!(transport = "gcps", project = %addr.project, topic = %addr.topic, kind = kind, "Dispatching message via GCP Pub/Sub");
                    gcps.send(&addr, payload).await;
                }
                None => {
                    tracing::warn!(address = %address, "GCP Pub/Sub transport not configured, message dropped")
                }
            },
            #[cfg(feature = "server")]
            Some(Address::Bash(_)) => match &self.bash {
                Some(bash) => {
                    tracing::debug!(
                        transport = "bash",
                        address,
                        kind,
                        "Dispatching message via bash exec"
                    );
                    bash.send(address, payload).await;
                }
                None => {
                    tracing::warn!(address = %address, "Bash exec transport not configured, message dropped")
                }
            },
            Some(Address::Wasm(_)) => match &self.wasm {
                Some(wasm) => {
                    tracing::debug!(
                        transport = "wasm",
                        address,
                        kind,
                        "Dispatching message via WASM exec"
                    );
                    wasm.send(address, payload).await;
                }
                None => {
                    tracing::warn!(address = %address, "WASM exec transport not configured, message dropped")
                }
            },
            Some(Address::WasmCm(addr)) => match &self.cm {
                Some(cm) => {
                    tracing::debug!(
                        transport = "wasm-cm",
                        module_id = %addr.module_id,
                        kind,
                        "Dispatching message via wasm-cm exec"
                    );
                    cm.send(&addr, payload).await;
                }
                None => {
                    tracing::warn!(
                        address = %address,
                        "wasm-cm transport not configured, message dropped"
                    )
                }
            },
            None => {
                tracing::warn!(address = %address, "Invalid address, message cannot be routed");
            }
        }
    }
}

// ---- Address types ----

/// Parsed address — determines which transport and where to deliver.
#[derive(Debug, Clone)]
pub enum Address {
    /// HTTP/HTTPS webhook delivery
    #[cfg(feature = "server")]
    Http(HttpAddress),
    /// Poll SSE delivery
    #[cfg(feature = "server")]
    Poll(PollAddress),
    /// Google Cloud Pub/Sub delivery
    #[cfg(feature = "server")]
    Gcps(GcpsAddress),
    /// Bash script execution (script is in param.data)
    #[cfg(feature = "server")]
    #[allow(dead_code)]
    Bash(BashAddress),
    /// WASM module execution
    #[allow(dead_code)]
    Wasm(WasmAddress),
    /// Component-model-async WASM dispatch — see resonate-cm-runtime crate.
    /// Address shape: wasm-cm://{module_id}.
    #[allow(dead_code)]
    WasmCm(WasmCmAddress),
}

#[cfg(feature = "server")]
#[derive(Debug, Clone)]
pub struct HttpAddress {
    pub url: String,
}

#[cfg(feature = "server")]
#[derive(Debug, Clone)]
pub struct PollAddress {
    pub cast: PollCast,
    pub group: String,
    pub id: Option<String>,
}

#[cfg(feature = "server")]
#[derive(Debug, Clone, PartialEq)]
pub enum PollCast {
    Uni,
    Any,
}

#[cfg(feature = "server")]
#[derive(Debug, Clone)]
pub struct GcpsAddress {
    pub project: String,
    pub topic: String,
}

#[cfg(feature = "server")]
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct BashAddress;

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct WasmAddress {
    pub path: String,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct WasmCmAddress {
    /// The module id parsed from `wasm-cm://{module_id}`.
    pub module_id: String,
}

/// Returns true if the address is a valid, routable URL.
pub fn is_valid_address(address: &str) -> bool {
    parse_address(address).is_some()
}

/// Parse an address string into a typed Address.
///
/// Supports:
/// - `http://...` / `https://...` — HTTP webhook delivery
/// - `poll://cast@group[/id]` — Poll SSE delivery
/// - `gcps://project/topic` — Google Cloud Pub/Sub delivery
/// - `bash://[path]` — Bash script execution
/// - `wasm:///path/to/module.wasm` — WASM module execution
/// - `wasm-cm://{module_id}` — component-model-async WASM dispatch
pub fn parse_address(address: &str) -> Option<Address> {
    let parsed = url::Url::parse(address).ok()?;

    match parsed.scheme() {
        #[cfg(feature = "server")]
        "http" | "https" => Some(Address::Http(HttpAddress {
            url: address.to_string(),
        })),
        #[cfg(feature = "server")]
        "poll" => {
            let cast = match parsed.username() {
                "uni" => PollCast::Uni,
                "any" => PollCast::Any,
                _ => return None,
            };
            let group = parsed.host_str()?.to_string();
            let path = parsed.path();
            let id = if path.len() > 1 {
                Some(path[1..].to_string())
            } else {
                None
            };
            Some(Address::Poll(PollAddress { cast, group, id }))
        }
        #[cfg(feature = "server")]
        "gcps" => {
            let project = parsed.host_str()?.to_string();
            let path = parsed.path();
            if path.len() <= 1 {
                return None; // need at least /topic
            }
            let topic = path[1..].to_string();
            if topic.is_empty() {
                return None;
            }
            Some(Address::Gcps(GcpsAddress { project, topic }))
        }
        #[cfg(feature = "server")]
        "bash" => Some(Address::Bash(BashAddress)),
        "wasm" => {
            let path = parsed.path().to_string();
            if path.is_empty() || path == "/" {
                return None;
            }
            Some(Address::Wasm(WasmAddress { path }))
        }
        "wasm-cm" => {
            // Shape: wasm-cm://{module_id} — module_id is the URL host.
            let module_id = parsed.host_str()?.to_string();
            Some(Address::WasmCm(WasmCmAddress { module_id }))
        }
        _ => None,
    }
}

// ---- Test stubs ----

#[cfg(all(test, feature = "server"))]
pub mod stubs {
    use super::*;
    use std::sync::Mutex;

    /// Records every (url, payload) pair delivered via HTTP push.
    pub struct RecordingHttpTransport {
        pub calls: Mutex<Vec<(String, serde_json::Value)>>,
    }

    impl RecordingHttpTransport {
        pub fn new() -> Self {
            Self {
                calls: Mutex::new(vec![]),
            }
        }

        pub fn calls(&self) -> Vec<(String, serde_json::Value)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl HttpTransport for RecordingHttpTransport {
        async fn send(&self, addr: &HttpAddress, payload: &serde_json::Value) {
            self.calls
                .lock()
                .unwrap()
                .push((addr.url.clone(), payload.clone()));
        }
    }

    /// Records every (group, payload_str) pair delivered via poll/SSE.
    pub struct RecordingPollTransport {
        pub calls: Mutex<Vec<(String, String)>>,
    }

    impl RecordingPollTransport {
        pub fn new() -> Self {
            Self {
                calls: Mutex::new(vec![]),
            }
        }

        pub fn calls(&self) -> Vec<(String, String)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl PollTransport for RecordingPollTransport {
        async fn send(&self, addr: &PollAddress, payload: &str) -> bool {
            self.calls
                .lock()
                .unwrap()
                .push((addr.group.clone(), payload.to_string()));
            true
        }
    }

    /// Records every (project/topic, payload) pair delivered via GCP Pub/Sub.
    pub struct RecordingGcpsTransport {
        pub calls: Mutex<Vec<(String, serde_json::Value)>>,
    }

    impl RecordingGcpsTransport {
        pub fn new() -> Self {
            Self {
                calls: Mutex::new(vec![]),
            }
        }

        pub fn calls(&self) -> Vec<(String, serde_json::Value)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl GcpsTransport for RecordingGcpsTransport {
        async fn send(&self, addr: &GcpsAddress, payload: &serde_json::Value) {
            let key = format!("{}/{}", addr.project, addr.topic);
            self.calls.lock().unwrap().push((key, payload.clone()));
        }
    }

    /// Records every (address, payload) pair delivered via bash exec.
    pub struct RecordingBashTransport {
        pub calls: Mutex<Vec<(String, serde_json::Value)>>,
    }

    impl RecordingBashTransport {
        pub fn new() -> Self {
            Self {
                calls: Mutex::new(vec![]),
            }
        }

        pub fn calls(&self) -> Vec<(String, serde_json::Value)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl BashTransport for RecordingBashTransport {
        async fn send(&self, address: &str, payload: &serde_json::Value) {
            self.calls
                .lock()
                .unwrap()
                .push((address.to_string(), payload.clone()));
        }
    }

    /// Records every (address, payload) pair delivered via wasm exec.
    pub struct RecordingWasmTransport {
        pub calls: Mutex<Vec<(String, serde_json::Value)>>,
    }

    impl RecordingWasmTransport {
        pub fn new() -> Self {
            Self {
                calls: Mutex::new(vec![]),
            }
        }

        pub fn calls(&self) -> Vec<(String, serde_json::Value)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl WasmTransport for RecordingWasmTransport {
        async fn send(&self, address: &str, payload: &serde_json::Value) {
            self.calls
                .lock()
                .unwrap()
                .push((address.to_string(), payload.clone()));
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::stubs::*;
    use super::*;
    use serde_json::json;

    fn payload(kind: &str) -> serde_json::Value {
        json!({ "kind": kind, "head": {}, "data": {} })
    }

    fn dispatcher_with_http(stub: Arc<RecordingHttpTransport>) -> TransportDispatcher {
        TransportDispatcher::new(
            Some(stub as Arc<dyn HttpTransport>),
            None,
            None,
            None,
            None,
            None,
        )
    }

    fn dispatcher_with_poll(stub: Arc<RecordingPollTransport>) -> TransportDispatcher {
        TransportDispatcher::new(
            None,
            Some(stub as Arc<dyn PollTransport>),
            None,
            None,
            None,
            None,
        )
    }

    fn dispatcher_with_gcps(stub: Arc<RecordingGcpsTransport>) -> TransportDispatcher {
        TransportDispatcher::new(
            None,
            None,
            Some(stub as Arc<dyn GcpsTransport>),
            None,
            None,
            None,
        )
    }

    fn dispatcher_with_bash(stub: Arc<RecordingBashTransport>) -> TransportDispatcher {
        TransportDispatcher::new(
            None,
            None,
            None,
            Some(stub as Arc<dyn BashTransport>),
            None,
            None,
        )
    }

    fn dispatcher_with_wasm(stub: Arc<RecordingWasmTransport>) -> TransportDispatcher {
        TransportDispatcher::new(
            None,
            None,
            None,
            None,
            Some(stub as Arc<dyn WasmTransport>),
            None,
        )
    }

    // ---- http_push ----

    #[tokio::test]
    async fn http_push_enabled_routes_to_stub() {
        let stub = Arc::new(RecordingHttpTransport::new());
        let dispatcher = dispatcher_with_http(stub.clone());
        dispatcher
            .send("http://example.com/callback", &payload("execute"))
            .await;
        let calls = stub.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "http://example.com/callback");
        assert_eq!(calls[0].1["kind"], "execute");
    }

    #[tokio::test]
    async fn http_push_disabled_drops_without_error() {
        let dispatcher = TransportDispatcher::new(None, None, None, None, None, None);
        // Should return without panicking — message silently dropped
        dispatcher
            .send("http://example.com/callback", &payload("execute"))
            .await;
    }

    #[tokio::test]
    async fn https_push_enabled_routes_to_stub() {
        let stub = Arc::new(RecordingHttpTransport::new());
        let dispatcher = dispatcher_with_http(stub.clone());
        dispatcher
            .send("https://example.com/secure", &payload("execute"))
            .await;
        let calls = stub.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "https://example.com/secure");
    }

    // ---- http_poll ----

    #[tokio::test]
    async fn http_poll_enabled_routes_to_stub() {
        let stub = Arc::new(RecordingPollTransport::new());
        let dispatcher = dispatcher_with_poll(stub.clone());
        dispatcher
            .send("poll://any@default", &payload("execute"))
            .await;
        let calls = stub.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "default");
        let body: serde_json::Value = serde_json::from_str(&calls[0].1).unwrap();
        assert_eq!(body["kind"], "execute");
    }

    #[tokio::test]
    async fn http_poll_disabled_drops_without_error() {
        let dispatcher = TransportDispatcher::new(None, None, None, None, None, None);
        dispatcher
            .send("poll://any@default", &payload("execute"))
            .await;
    }

    // ---- gcps ----

    #[tokio::test]
    async fn gcps_enabled_routes_to_stub() {
        let stub = Arc::new(RecordingGcpsTransport::new());
        let dispatcher = dispatcher_with_gcps(stub.clone());
        dispatcher
            .send("gcps://my-project/my-topic", &payload("execute"))
            .await;
        let calls = stub.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "my-project/my-topic");
        assert_eq!(calls[0].1["kind"], "execute");
    }

    #[tokio::test]
    async fn gcps_disabled_drops_without_error() {
        let dispatcher = TransportDispatcher::new(None, None, None, None, None, None);
        dispatcher
            .send("gcps://my-project/my-topic", &payload("execute"))
            .await;
    }

    // ---- bash ----

    #[tokio::test]
    async fn bash_enabled_routes_to_stub() {
        let stub = Arc::new(RecordingBashTransport::new());
        let dispatcher = dispatcher_with_bash(stub.clone());
        // bash:// is the inline-script address scheme
        dispatcher.send("bash://", &payload("execute")).await;
        let calls = stub.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "bash://");
        assert_eq!(calls[0].1["kind"], "execute");
    }

    #[tokio::test]
    async fn bash_disabled_drops_without_error() {
        let dispatcher = TransportDispatcher::new(None, None, None, None, None, None);
        dispatcher.send("bash://", &payload("execute")).await;
    }

    #[test]
    fn bash_address_parses() {
        assert!(matches!(parse_address("bash://"), Some(Address::Bash(_))));
        assert!(matches!(
            parse_address("bash://inline"),
            Some(Address::Bash(_))
        ));
    }

    // ---- wasm ----

    #[tokio::test]
    async fn wasm_enabled_routes_to_stub() {
        let stub = Arc::new(RecordingWasmTransport::new());
        let dispatcher = dispatcher_with_wasm(stub.clone());
        dispatcher
            .send("wasm:///module.wasm", &payload("execute"))
            .await;
        let calls = stub.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "wasm:///module.wasm");
        assert_eq!(calls[0].1["kind"], "execute");
    }

    #[tokio::test]
    async fn wasm_disabled_drops_without_error() {
        let dispatcher = TransportDispatcher::new(None, None, None, None, None, None);
        dispatcher
            .send("wasm:///module.wasm", &payload("execute"))
            .await;
    }

    #[test]
    fn wasm_address_parses() {
        assert!(matches!(
            parse_address("wasm:///module.wasm"),
            Some(Address::Wasm(_))
        ));
        // empty path → invalid
        assert!(parse_address("wasm://").is_none());
        assert!(parse_address("wasm:///").is_none());
    }
}

#[cfg(test)]
mod cm_tests {
    use super::cm::CmDispatcher;
    use super::{CmTransport, TransportDispatcher};
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn parse_address_wasm_cm() {
        use super::{parse_address, Address};
        match parse_address("wasm-cm://trip-computer") {
            Some(Address::WasmCm(addr)) => {
                assert_eq!(addr.module_id, "trip-computer");
            }
            other => panic!("expected Address::WasmCm, got {:?}", other),
        }
    }

    #[test]
    fn parse_address_wasm_cm_rejects_no_module() {
        use super::parse_address;
        assert!(parse_address("wasm-cm://").is_none());
    }

    struct CountingDispatcher {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl CmDispatcher for CountingDispatcher {
        async fn send(&self, _address: &str, _payload: &serde_json::Value) {
            self.calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn cm_dispatcher_trait_is_object_safe_and_dispatches() {
        let calls = Arc::new(AtomicUsize::new(0));
        let d: Arc<dyn CmDispatcher> = Arc::new(CountingDispatcher {
            calls: calls.clone(),
        });
        d.send("wasm-cm://test", &serde_json::json!({})).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dispatcher_routes_wasm_cm() {
        use crate::transport::transport_cm_wasm::WasmCmTransport;

        let calls = Arc::new(AtomicUsize::new(0));
        let cm_dispatcher: Arc<dyn CmDispatcher> = Arc::new(CountingDispatcher {
            calls: calls.clone(),
        });
        let transport: Arc<dyn CmTransport> = Arc::new(WasmCmTransport::new(cm_dispatcher));

        let dispatcher = TransportDispatcher::new_with_cm(Some(transport));

        dispatcher
            .send(
                "wasm-cm://trip-computer",
                &serde_json::json!({"name": "process_trip", "input": []}),
            )
            .await;

        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

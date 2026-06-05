//! OpenEnv protocol conformance tests.
//!
//! These tests assert wire-level HTTP, WebSocket, and MCP JSON-RPC behavior.
//! They are intentionally written against the OpenEnv protocol surface rather
//! than Rust implementation details or Python internals.

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use futures_util::{SinkExt, Stream, StreamExt};
use openenv::{
    CallToolResult, ConcurrencyConfig, Content, Environment, EnvironmentFactory,
    EnvironmentMetadata, McpTool, OpenEnvServer, Result, ServerConfig, ServerMode, StepResult,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Clone)]
struct TestFactory {
    closed: Arc<AtomicUsize>,
    created: Arc<AtomicUsize>,
}

impl TestFactory {
    fn new() -> Self {
        Self {
            closed: Arc::new(AtomicUsize::new(0)),
            created: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[async_trait]
impl EnvironmentFactory for TestFactory {
    type Env = TestEnv;

    async fn create(&self) -> Result<Self::Env> {
        self.created.fetch_add(1, Ordering::SeqCst);
        Ok(TestEnv {
            count: 0,
            episode_id: None,
            step_count: 0,
            closed: Arc::clone(&self.closed),
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
struct ResetInput {
    seed: Option<u64>,
    episode_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct TestAction {
    delta: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct TestObservation {
    count: i64,
    message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct TestState {
    episode_id: Option<String>,
    step_count: u64,
    count: i64,
}

struct TestEnv {
    count: i64,
    episode_id: Option<String>,
    step_count: u64,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl Environment for TestEnv {
    type Reset = ResetInput;
    type Action = TestAction;
    type Observation = TestObservation;
    type State = TestState;

    async fn reset(&mut self, reset: Self::Reset) -> Result<StepResult<Self::Observation>> {
        self.count = reset.seed.map(|seed| seed as i64).unwrap_or_default();
        self.step_count = 0;
        self.episode_id = reset.episode_id;
        Ok(StepResult::new(TestObservation {
            count: self.count,
            message: "reset".to_string(),
        }))
    }

    async fn step(&mut self, action: Self::Action) -> Result<StepResult<Self::Observation>> {
        self.count += action.delta;
        self.step_count += 1;
        Ok(StepResult::new(TestObservation {
            count: self.count,
            message: "step".to_string(),
        })
        .with_reward(self.count))
    }

    async fn state(&mut self) -> Result<Self::State> {
        Ok(TestState {
            episode_id: self.episode_id.clone(),
            step_count: self.step_count,
            count: self.count,
        })
    }

    async fn close(&mut self) -> Result<()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn metadata(&self) -> EnvironmentMetadata {
        EnvironmentMetadata {
            name: "test-env".to_string(),
            description: "OpenEnv compatibility test environment".to_string(),
            readme_content: None,
            version: Some("0.1.0".to_string()),
            author: Some("openenv-rs".to_string()),
            documentation_url: None,
        }
    }

    fn supports_mcp(&self) -> bool {
        true
    }

    async fn list_tools(&mut self) -> Result<Vec<McpTool>> {
        Ok(vec![McpTool::new(
            "echo",
            "Echo arguments as structured content",
            json!({
                "type": "object",
                "properties": {
                    "message": {"type": "string"}
                }
            }),
        )?])
    }

    async fn call_tool(&mut self, name: &str, arguments: Value) -> Result<CallToolResult> {
        match name {
            "echo" => Ok(CallToolResult::structured(json!({
                "tool": "echo",
                "arguments": arguments,
            }))),
            _ => Ok(CallToolResult::error(vec![Content::text(format!(
                "unknown tool: {name}"
            ))])),
        }
    }
}

struct RunningServer {
    base_url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_server<F>(factory: F, config: ServerConfig) -> RunningServer
where
    F: EnvironmentFactory<Env = TestEnv>,
{
    let router = OpenEnvServer::new(factory).with_config(config).router();
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    RunningServer {
        base_url: format!("http://{addr}"),
        handle,
    }
}

fn production_config(max_concurrent_envs: usize) -> ServerConfig {
    ServerConfig {
        mode: ServerMode::Production,
        concurrency: ConcurrencyConfig {
            max_concurrent_envs,
            session_timeout: None,
        },
        enable_mcp: true,
    }
}

#[tokio::test]
async fn production_mode_exposes_only_safe_http_control_routes() {
    let server = spawn_server(TestFactory::new(), production_config(8)).await;
    let client = reqwest::Client::new();

    let health: Value = client
        .get(format!("{}/health", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health, json!({"status": "healthy"}));

    let metadata: Value = client
        .get(format!("{}/metadata", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(metadata["name"], "test-env");
    assert_eq!(metadata["readme_content"], Value::Null);
    assert_eq!(metadata["author"], "openenv-rs");

    let schema: Value = client
        .get(format!("{}/schema", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_object_keys(&schema, &["action", "observation", "state"]);
    assert!(schema["action"].is_object());
    assert!(schema["observation"].is_object());
    assert!(schema["state"].is_object());

    let openapi: Value = client
        .get(format!("{}/openapi.json", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let paths = openapi["paths"].as_object().unwrap();
    assert!(paths.contains_key("/health"));
    assert!(paths.contains_key("/metadata"));
    assert!(paths.contains_key("/schema"));
    assert!(paths.contains_key("/mcp"));
    assert!(!paths.contains_key("/reset"));
    assert!(!paths.contains_key("/step"));
    assert!(!paths.contains_key("/state"));
    assert_eq!(openapi["x-openenv"]["mode"], "production");
    assert_eq!(
        openapi["x-openenv"]["websocket"]["messages"],
        json!(["reset", "step", "state", "close", "mcp"])
    );
    assert_eq!(openapi["x-openenv"]["mcp"]["path"], "/mcp");
    assert!(openapi["x-openenv"]["schemas"]["reset"].is_object());
    assert!(openapi["x-openenv"]["schemas"]["action"].is_object());
    assert!(openapi["x-openenv"]["schemas"]["observation"].is_object());
    assert!(openapi["x-openenv"]["schemas"]["state"].is_object());

    assert_eq!(
        client
            .post(format!("{}/reset", server.base_url))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn simulation_mode_exposes_stateless_http_control_routes() {
    let server = spawn_server(TestFactory::new(), ServerConfig::default()).await;
    let client = reqwest::Client::new();

    let reset: Value = client
        .post(format!("{}/reset", server.base_url))
        .json(&json!({"seed": 7, "episode_id": "ep-http"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_object_keys(&reset, &["done", "observation", "reward"]);
    assert_eq!(reset["observation"]["count"], 7);
    assert_eq!(reset["reward"], Value::Null);
    assert_eq!(reset["done"], false);

    let reset_default: Value = client
        .post(format!("{}/reset", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reset_default["observation"]["count"], 0);
    assert_eq!(reset_default["reward"], Value::Null);

    let step: Value = client
        .post(format!("{}/step", server.base_url))
        .json(&json!({"action": {"delta": 3}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_object_keys(&step, &["done", "observation", "reward"]);
    assert_eq!(step["observation"]["count"], 3);
    assert_eq!(step["reward"], 3);
    assert_eq!(step["done"], false);

    let invalid_step = client
        .post(format!("{}/step", server.base_url))
        .body("{not json")
        .send()
        .await
        .unwrap();
    assert_eq!(
        invalid_step.status(),
        reqwest::StatusCode::UNPROCESSABLE_ENTITY
    );
    let invalid_step: Value = invalid_step.json().await.unwrap();
    assert_eq!(invalid_step["error"]["code"], "VALIDATION_ERROR");
    assert!(invalid_step["error"]["message"].is_string());

    let state: Value = client
        .get(format!("{}/state", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(state["count"], 0);

    let openapi: Value = client
        .get(format!("{}/openapi.json", server.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(openapi["paths"].as_object().unwrap().contains_key("/reset"));
}

#[tokio::test]
async fn websocket_control_api_matches_openenv_envelopes() {
    let factory = TestFactory::new();
    let closed = Arc::clone(&factory.closed);
    let server = spawn_server(factory, production_config(8)).await;
    let ws_url = server.base_url.replace("http://", "ws://") + "/ws";
    let (mut socket, _) = connect_async(ws_url).await.unwrap();

    socket
        .send(Message::Text(
            json!({"type": "reset", "data": {"seed": 2, "episode_id": "ep-ws"}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let reset = next_json(&mut socket).await;
    assert_object_keys(&reset, &["data", "type"]);
    assert_eq!(reset["type"], "observation");
    assert_object_keys(&reset["data"], &["done", "observation", "reward"]);
    assert_eq!(reset["data"]["observation"]["count"], 2);
    assert_eq!(reset["data"]["reward"], Value::Null);
    assert_eq!(reset["data"]["done"], false);

    socket
        .send(Message::Text(
            json!({"type": "step", "data": {"delta": 5}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let step = next_json(&mut socket).await;
    assert_object_keys(&step, &["data", "type"]);
    assert_eq!(step["type"], "observation");
    assert_object_keys(&step["data"], &["done", "observation", "reward"]);
    assert_eq!(step["data"]["observation"]["count"], 7);
    assert_eq!(step["data"]["reward"], 7);

    socket
        .send(Message::Text(json!({"type": "state"}).to_string().into()))
        .await
        .unwrap();
    let state = next_json(&mut socket).await;
    assert_object_keys(&state, &["data", "type"]);
    assert_eq!(state["type"], "state");
    assert_eq!(state["data"]["episode_id"], "ep-ws");
    assert_eq!(state["data"]["step_count"], 1);
    assert_eq!(state["data"]["count"], 7);

    socket
        .send(Message::Text(json!({"type": "close"}).to_string().into()))
        .await
        .unwrap();
    let _ = socket.next().await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn websocket_sessions_are_isolated_by_connection() {
    let server = spawn_server(TestFactory::new(), production_config(2)).await;
    let ws_url = server.base_url.replace("http://", "ws://") + "/ws";
    let (mut first, _) = connect_async(ws_url.clone()).await.unwrap();
    let (mut second, _) = connect_async(ws_url).await.unwrap();

    first
        .send(Message::Text(
            json!({"type": "reset", "data": {"seed": 10, "episode_id": "first"}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        next_json(&mut first).await["data"]["observation"]["count"],
        10
    );

    second
        .send(Message::Text(
            json!({"type": "reset", "data": {"seed": 20, "episode_id": "second"}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        next_json(&mut second).await["data"]["observation"]["count"],
        20
    );

    first
        .send(Message::Text(
            json!({"type": "step", "data": {"delta": 1}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        next_json(&mut first).await["data"]["observation"]["count"],
        11
    );

    second
        .send(Message::Text(json!({"type": "state"}).to_string().into()))
        .await
        .unwrap();
    let second_state = next_json(&mut second).await;
    assert_eq!(second_state["data"]["episode_id"], "second");
    assert_eq!(second_state["data"]["count"], 20);
    assert_eq!(second_state["data"]["step_count"], 0);
}

#[tokio::test]
async fn websocket_control_api_can_carry_mcp_json_rpc_messages() {
    let server = spawn_server(TestFactory::new(), production_config(8)).await;
    let ws_url = server.base_url.replace("http://", "ws://") + "/ws";
    let (mut socket, _) = connect_async(ws_url).await.unwrap();

    socket
        .send(Message::Text(
            json!({
                "type": "mcp",
                "data": {
                    "jsonrpc": "2.0",
                    "method": "openenv/session/create",
                    "id": 1
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let create = next_json(&mut socket).await;
    assert_object_keys(&create, &["data", "type"]);
    assert_eq!(create["type"], "mcp");
    let create_result = assert_jsonrpc_success(&create["data"], json!(1));
    let session_id = create_result["session_id"].as_str().unwrap().to_string();

    socket
        .send(Message::Text(
            json!({
                "type": "mcp",
                "data": {
                    "jsonrpc": "2.0",
                    "method": "tools/call",
                    "params": {
                        "name": "echo",
                        "arguments": {"message": "via /ws"}
                    },
                    "id": 2
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let call = next_json(&mut socket).await;
    assert_object_keys(&call, &["data", "type"]);
    assert_eq!(call["type"], "mcp");
    let call_result = assert_jsonrpc_success(&call["data"], json!(2));
    assert_eq!(
        call_result["structuredContent"],
        json!({"tool": "echo", "arguments": {"message": "via /ws"}})
    );

    socket
        .send(Message::Text(
            json!({
                "type": "mcp",
                "data": {
                    "jsonrpc": "2.0",
                    "method": "openenv/session/close",
                    "params": {"session_id": session_id},
                    "id": 3
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let close_active = next_json(&mut socket).await;
    assert_jsonrpc_error(&close_active["data"], json!(3), -32600);
}

#[tokio::test]
async fn websocket_reports_python_style_errors() {
    let server = spawn_server(TestFactory::new(), production_config(8)).await;
    let ws_url = server.base_url.replace("http://", "ws://") + "/ws";
    let (mut socket, _) = connect_async(ws_url).await.unwrap();

    socket
        .send(Message::Text("{not json".to_string().into()))
        .await
        .unwrap();
    let invalid_json = next_json(&mut socket).await;
    assert_object_keys(&invalid_json, &["data", "type"]);
    assert_eq!(invalid_json["type"], "error");
    assert_eq!(invalid_json["data"]["code"], "INVALID_JSON");
    assert!(invalid_json["data"]["message"].is_string());

    socket
        .send(Message::Text(json!({"type": "bogus"}).to_string().into()))
        .await
        .unwrap();
    let unknown = next_json(&mut socket).await;
    assert_object_keys(&unknown, &["data", "type"]);
    assert_eq!(unknown["type"], "error");
    assert_eq!(unknown["data"]["code"], "UNKNOWN_TYPE");
    assert!(unknown["data"]["message"].is_string());
}

#[tokio::test]
async fn mcp_http_supports_openenv_session_lifecycle_and_tools() {
    let factory = TestFactory::new();
    let closed = Arc::clone(&factory.closed);
    let server = spawn_server(factory, production_config(1)).await;
    let client = reqwest::Client::new();

    let create: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "openenv/session/create",
            "id": 1
        }),
    )
    .await;
    let create_result = assert_jsonrpc_success(&create, json!(1));
    let session_id = create_result["session_id"].as_str().unwrap();
    assert!(!session_id.is_empty());

    let capacity: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "openenv/session/create",
            "params": {},
            "id": 2
        }),
    )
    .await;
    let capacity_error = assert_jsonrpc_error(&capacity, json!(2), -32000);
    assert_eq!(capacity_error["data"]["active_sessions"], 1);
    assert_eq!(capacity_error["data"]["max_sessions"], 1);

    let tools: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "params": {"session_id": session_id},
            "id": "tools"
        }),
    )
    .await;
    let tools_result = assert_jsonrpc_success(&tools, json!("tools"));
    assert_eq!(tools_result["tools"][0]["name"], "echo");
    assert!(tools_result["tools"][0]["inputSchema"].is_object());

    let call: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "session_id": session_id,
                "name": "echo",
                "arguments": {"message": "hello"}
            },
            "id": 3
        }),
    )
    .await;
    let call_result = assert_jsonrpc_success(&call, json!(3));
    assert_eq!(call_result["isError"], false);
    assert_eq!(
        call_result["structuredContent"],
        json!({"tool": "echo", "arguments": {"message": "hello"}})
    );

    let close: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "openenv/session/close",
            "params": {"session_id": session_id},
            "id": 4
        }),
    )
    .await;
    assert_eq!(
        *assert_jsonrpc_success(&close, json!(4)),
        json!({"session_id": session_id, "closed": true})
    );
    assert_eq!(closed.load(Ordering::SeqCst), 1);

    let unknown_session: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "params": {"session_id": session_id},
            "id": 5
        }),
    )
    .await;
    assert_jsonrpc_error(&unknown_session, json!(5), -32602);
}

#[tokio::test]
async fn mcp_http_rejects_non_conformant_json_rpc_requests() {
    let server = spawn_server(TestFactory::new(), production_config(8)).await;
    let client = reqwest::Client::new();

    let parse_error = raw_mcp_post(&client, &server.base_url, "{not json").await;
    assert_jsonrpc_error(&parse_error, Value::Null, -32700);

    let invalid_version = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.1",
            "method": "tools/list",
            "id": "bad-version"
        }),
    )
    .await;
    assert_jsonrpc_error(&invalid_version, json!("bad-version"), -32600);

    let invalid_params = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "params": [],
            "id": 3
        }),
    )
    .await;
    assert_jsonrpc_error(&invalid_params, json!(3), -32602);

    let unknown_method = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/read",
            "id": 4
        }),
    )
    .await;
    assert_jsonrpc_error(&unknown_method, json!(4), -32601);

    let missing_tool_name = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {"arguments": {}},
            "id": 5
        }),
    )
    .await;
    assert_jsonrpc_error(&missing_tool_name, json!(5), -32602);
}

#[tokio::test]
async fn mcp_tool_schema_deserializes_python_and_mcp_field_names() {
    let python_style: McpTool = serde_json::from_value(json!({
        "name": "echo",
        "description": "Echo",
        "input_schema": {"type": "object"},
        "output_schema": {"type": "object"}
    }))
    .unwrap();
    assert_eq!(python_style.input_schema["type"], "object");
    assert_eq!(
        serde_json::to_value(&python_style).unwrap(),
        json!({
            "name": "echo",
            "description": "Echo",
            "inputSchema": {"type": "object"},
            "outputSchema": {"type": "object"}
        })
    );
}

#[tokio::test]
async fn factory_failures_return_protocol_errors_instead_of_panicking() {
    #[derive(Clone)]
    struct FailingFactory;

    #[async_trait]
    impl EnvironmentFactory for FailingFactory {
        type Env = TestEnv;

        async fn create(&self) -> Result<Self::Env> {
            Err(openenv::OpenEnvError::factory("factory unavailable"))
        }
    }

    let server = spawn_server(FailingFactory, production_config(8)).await;
    let client = reqwest::Client::new();

    let metadata = client
        .get(format!("{}/metadata", server.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(
        metadata.status(),
        reqwest::StatusCode::INTERNAL_SERVER_ERROR
    );

    let create = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "openenv/session/create",
            "id": 1
        }),
    )
    .await;
    assert_eq!(create["error"]["code"], -32000);
    assert!(
        create["error"]["message"]
            .as_str()
            .unwrap()
            .contains("factory unavailable")
    );

    let ws_url = server.base_url.replace("http://", "ws://") + "/ws";
    let (mut socket, _) = connect_async(ws_url).await.unwrap();
    let error = next_json(&mut socket).await;
    assert_eq!(error["type"], "error");
    assert_eq!(error["data"]["code"], "FACTORY_ERROR");
}

#[tokio::test]
async fn mcp_http_supports_stateless_tool_calls_without_session_id() {
    let server = spawn_server(TestFactory::new(), production_config(8)).await;
    let client = reqwest::Client::new();

    let response = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "id": 42
        }),
    )
    .await;
    let result = assert_jsonrpc_success(&response, json!(42));
    assert_eq!(result["tools"][0]["name"], "echo");
}

#[tokio::test]
async fn session_timeout_reaps_idle_mcp_sessions() {
    let factory = TestFactory::new();
    let closed = Arc::clone(&factory.closed);
    let server = spawn_server(
        factory,
        ServerConfig {
            mode: ServerMode::Production,
            concurrency: ConcurrencyConfig {
                max_concurrent_envs: 8,
                session_timeout: Some(0.05),
            },
            enable_mcp: true,
        },
    )
    .await;
    let client = reqwest::Client::new();

    let create: Value = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "openenv/session/create",
            "id": 1
        }),
    )
    .await;
    let session_id = create["result"]["session_id"].as_str().unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(140)).await;
    assert_eq!(closed.load(Ordering::SeqCst), 1);

    let response = mcp_post(
        &client,
        &server.base_url,
        json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "params": {"session_id": session_id},
            "id": 2
        }),
    )
    .await;
    assert_jsonrpc_error(&response, json!(2), -32602);
}

#[tokio::test]
async fn mcp_websocket_uses_a_persistent_environment_session() {
    let factory = TestFactory::new();
    let closed = Arc::clone(&factory.closed);
    let server = spawn_server(factory, production_config(8)).await;
    let ws_url = server.base_url.replace("http://", "ws://") + "/mcp";
    let (mut socket, _) = connect_async(ws_url).await.unwrap();

    socket
        .send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "method": "openenv/session/create",
                "id": 1
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let create = next_json(&mut socket).await;
    let session_id = assert_jsonrpc_success(&create, json!(1))["session_id"]
        .as_str()
        .unwrap()
        .to_string();

    socket
        .send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "method": "openenv/session/close",
                "params": {"session_id": session_id},
                "id": 2
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let close_active = next_json(&mut socket).await;
    assert_jsonrpc_error(&close_active, json!(2), -32600);

    socket.close(None).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn mcp_reserved_tool_names_are_rejected() {
    #[derive(Clone)]
    struct BadFactory;

    struct BadEnv;

    #[async_trait]
    impl Environment for BadEnv {
        type Reset = ResetInput;
        type Action = TestAction;
        type Observation = TestObservation;
        type State = TestState;

        async fn reset(&mut self, _: Self::Reset) -> Result<StepResult<Self::Observation>> {
            unreachable!()
        }

        async fn step(&mut self, _: Self::Action) -> Result<StepResult<Self::Observation>> {
            unreachable!()
        }

        async fn state(&mut self) -> Result<Self::State> {
            unreachable!()
        }

        fn supports_mcp(&self) -> bool {
            true
        }

        async fn list_tools(&mut self) -> Result<Vec<McpTool>> {
            Ok(vec![McpTool {
                name: "reset".to_string(),
                description: "reserved".to_string(),
                input_schema: json!({"type": "object"}),
                output_schema: None,
            }])
        }
    }

    #[async_trait]
    impl EnvironmentFactory for BadFactory {
        type Env = BadEnv;

        async fn create(&self) -> Result<Self::Env> {
            Ok(BadEnv)
        }
    }

    let router = OpenEnvServer::new(BadFactory)
        .with_config(production_config(8))
        .router();
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let client = reqwest::Client::new();
    let response = mcp_post(
        &client,
        &format!("http://{addr}"),
        json!({
            "jsonrpc": "2.0",
            "method": "tools/list",
            "id": 1
        }),
    )
    .await;
    handle.abort();

    assert_eq!(response["error"]["code"], -32603);
    assert!(
        response["error"]["message"]
            .as_str()
            .unwrap()
            .contains("reserved")
    );
}

async fn mcp_post(client: &reqwest::Client, base_url: &str, request: Value) -> Value {
    client
        .post(format!("{base_url}/mcp"))
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn raw_mcp_post(client: &reqwest::Client, base_url: &str, body: &str) -> Value {
    client
        .post(format!("{base_url}/mcp"))
        .body(body.to_string())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn next_json<S>(socket: &mut S) -> Value
where
    S: Stream<Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let message = socket.next().await.unwrap().unwrap();
    let Message::Text(text) = message else {
        panic!("expected text websocket message, got {message:?}");
    };
    serde_json::from_str(&text).unwrap()
}

fn assert_object_keys(value: &Value, expected: &[&str]) {
    let object = value
        .as_object()
        .unwrap_or_else(|| panic!("expected object, got {value}"));
    let actual = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = expected.iter().copied().collect::<BTreeSet<_>>();
    assert_eq!(actual, expected, "unexpected keys in {value}");
}

fn assert_jsonrpc_success(response: &Value, expected_id: Value) -> &Value {
    assert_object_keys(response, &["id", "jsonrpc", "result"]);
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["id"], expected_id);
    response.get("result").unwrap()
}

fn assert_jsonrpc_error(response: &Value, expected_id: Value, expected_code: i64) -> &Value {
    assert_object_keys(response, &["error", "id", "jsonrpc"]);
    assert_eq!(response["jsonrpc"], "2.0");
    assert_eq!(response["id"], expected_id);
    assert_eq!(response["error"]["code"], expected_code);
    assert!(response["error"]["message"].is_string());
    response.get("error").unwrap()
}

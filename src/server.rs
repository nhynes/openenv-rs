use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    Environment, EnvironmentFactory, OpenEnvError, Result,
    mcp::{JsonRpcRequest, JsonRpcResponse, McpMethod, validate_tool_name, validate_tools},
    openapi::{openapi, schema_response},
    session::SessionManager,
    types::{
        ConcurrencyConfig, HealthResponse, SchemaResponse, ServerMode, StepHttpRequest, StepResult,
        WSStateResponse, empty_object,
    },
};

#[derive(Clone, Debug)]
/// Server configuration for an [`OpenEnvServer`].
pub struct ServerConfig {
    /// Route mode. Production omits direct HTTP control endpoints.
    pub mode: ServerMode,
    /// Session capacity and timeout configuration.
    pub concurrency: ConcurrencyConfig,
    /// Whether to expose Python OpenEnv-compatible `/mcp` endpoints.
    pub enable_mcp: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            mode: ServerMode::Simulation,
            concurrency: ConcurrencyConfig::default(),
            enable_mcp: true,
        }
    }
}

/// Builder for an OpenEnv-compatible Axum router.
pub struct OpenEnvServer<F: EnvironmentFactory> {
    factory: F,
    config: ServerConfig,
}

impl<F> OpenEnvServer<F>
where
    F: EnvironmentFactory,
{
    /// Create a server builder from an environment factory.
    pub fn new(factory: F) -> Self {
        Self {
            factory,
            config: ServerConfig::default(),
        }
    }

    /// Replace the default server configuration.
    pub fn with_config(mut self, config: ServerConfig) -> Self {
        self.config = config;
        self
    }

    /// Configure the server for production mode.
    pub fn production(mut self) -> Self {
        self.config.mode = ServerMode::Production;
        self
    }

    /// Set the maximum number of persistent environment sessions.
    pub fn max_concurrent_envs(mut self, max_concurrent_envs: usize) -> Self {
        self.config.concurrency.max_concurrent_envs = max_concurrent_envs;
        self
    }

    /// Build an Axum router exposing the configured OpenEnv endpoints.
    pub fn router(self) -> Router {
        let session_timeout = self.config.concurrency.session_timeout;
        let state = AppState {
            manager: Arc::new(SessionManager::new(self.factory, self.config.concurrency)),
            mode: self.config.mode,
            enable_mcp: self.config.enable_mcp,
        };
        start_idle_reaper(&state.manager, session_timeout);

        let mut router = Router::new()
            .route("/health", get(health))
            .route("/metadata", get(metadata::<F>))
            .route("/schema", get(schema::<F>))
            .route("/openapi.json", get(openapi_handler::<F>))
            .route("/ws", get(ws_upgrade::<F>));

        if state.mode == ServerMode::Simulation {
            router = router
                .route("/reset", post(http_reset::<F>))
                .route("/step", post(http_step::<F>))
                .route("/state", get(http_state::<F>));
        }

        if state.enable_mcp {
            router = router.route("/mcp", post(mcp_post::<F>).get(mcp_ws_upgrade::<F>));
        }

        router.with_state(state)
    }
}

fn start_idle_reaper<F: EnvironmentFactory>(
    manager: &Arc<SessionManager<F>>,
    session_timeout: Option<f64>,
) {
    let Some(session_timeout) = session_timeout else {
        return;
    };
    if session_timeout <= 0.0 {
        return;
    }

    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        tracing::warn!("session_timeout configured but no Tokio runtime is active");
        return;
    };

    let manager = Arc::clone(manager);
    handle.spawn(async move {
        let sleep_seconds = session_timeout.clamp(0.05, 30.0);
        let interval = std::time::Duration::from_secs_f64(sleep_seconds);
        loop {
            tokio::time::sleep(interval).await;
            if let Err(error) = manager.destroy_idle_sessions(session_timeout).await {
                tracing::warn!(%error, "failed to reap idle OpenEnv sessions");
            }
        }
    });
}

struct AppState<F: EnvironmentFactory> {
    manager: Arc<SessionManager<F>>,
    mode: ServerMode,
    enable_mcp: bool,
}

impl<F: EnvironmentFactory> Clone for AppState<F> {
    fn clone(&self) -> Self {
        Self {
            manager: Arc::clone(&self.manager),
            mode: self.mode,
            enable_mcp: self.enable_mcp,
        }
    }
}

async fn health() -> axum::Json<HealthResponse> {
    axum::Json(HealthResponse::default())
}

async fn metadata<F: EnvironmentFactory>(State(state): State<AppState<F>>) -> impl IntoResponse {
    let mut env = match state.manager.create_temporary().await {
        Ok(env) => env,
        Err(error) => return http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    };
    let metadata = env.metadata();
    let _ = env.close().await;
    axum::Json(metadata).into_response()
}

async fn schema<F: EnvironmentFactory>() -> axum::Json<SchemaResponse> {
    axum::Json(schema_response::<F::Env>())
}

async fn openapi_handler<F: EnvironmentFactory>(
    State(state): State<AppState<F>>,
) -> axum::Json<Value> {
    axum::Json(openapi::<F>(state.mode, state.enable_mcp))
}

async fn http_reset<F: EnvironmentFactory>(
    State(state): State<AppState<F>>,
    body: Bytes,
) -> impl IntoResponse {
    let reset = match parse_reset_body::<F::Env>(&body) {
        Ok(reset) => reset,
        Err(error) => return http_error_response(error, StatusCode::UNPROCESSABLE_ENTITY),
    };
    let mut env = match state.manager.create_temporary().await {
        Ok(env) => env,
        Err(error) => return http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    };

    let result = env.reset(reset).await.and_then(serialize_result);
    let _ = env.close().await;
    match result {
        Ok(result) => axum::Json(result).into_response(),
        Err(error) => http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn http_step<F: EnvironmentFactory>(
    State(state): State<AppState<F>>,
    body: Bytes,
) -> impl IntoResponse {
    let request =
        match serde_json::from_slice::<StepHttpRequest<<F::Env as Environment>::Action>>(&body) {
            Ok(request) => request,
            Err(error) => {
                return http_error_response(
                    OpenEnvError::validation(error.to_string()),
                    StatusCode::UNPROCESSABLE_ENTITY,
                );
            }
        };
    let mut env = match state.manager.create_temporary().await {
        Ok(env) => env,
        Err(error) => return http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    };

    let result = env.step(request.action).await.and_then(serialize_result);
    let _ = env.close().await;
    match result {
        Ok(result) => axum::Json(result).into_response(),
        Err(error) => http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn http_state<F: EnvironmentFactory>(State(state): State<AppState<F>>) -> impl IntoResponse {
    let mut env = match state.manager.create_temporary().await {
        Ok(env) => env,
        Err(error) => return http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    };

    let result = env.state().await.and_then(serialize_value);
    let _ = env.close().await;
    match result {
        Ok(result) => axum::Json(result).into_response(),
        Err(error) => http_error_response(error, StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn ws_upgrade<F: EnvironmentFactory>(
    State(state): State<AppState<F>>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws(socket, state))
}

async fn handle_ws<F: EnvironmentFactory>(mut socket: WebSocket, state: AppState<F>) {
    let (session_id, env) = match state.manager.create_session().await {
        Ok(session) => session,
        Err(error) => {
            send_json(&mut socket, &ws_error(error)).await;
            let _ = socket.close().await;
            return;
        }
    };

    while let Some(message) = socket.next().await {
        let Ok(message) = message else {
            break;
        };

        let Message::Text(text) = message else {
            if matches!(message, Message::Close(_)) {
                break;
            }
            continue;
        };

        let raw: Value = match serde_json::from_str(&text) {
            Ok(raw) => raw,
            Err(error) => {
                send_json(
                    &mut socket,
                    &ws_error(OpenEnvError::new(
                        crate::ErrorCode::InvalidJson,
                        format!("Invalid JSON: {error}"),
                    )),
                )
                .await;
                continue;
            }
        };

        let response = handle_ws_message(&state, &session_id, &env, raw).await;
        let should_close = matches!(response, WsHandlerResponse::Close);
        match response {
            WsHandlerResponse::Message(value) => {
                send_json(&mut socket, &value).await;
            }
            WsHandlerResponse::Close => break,
        }
        if should_close {
            break;
        }
    }

    let _ = state.manager.destroy_session(&session_id).await;
    let _ = socket.close().await;
}

enum WsHandlerResponse {
    Message(Value),
    Close,
}

async fn handle_ws_message<F: EnvironmentFactory>(
    state: &AppState<F>,
    session_id: &str,
    env: &Arc<tokio::sync::Mutex<F::Env>>,
    raw: Value,
) -> WsHandlerResponse {
    let Some(kind) = raw.get("type").and_then(Value::as_str) else {
        return WsHandlerResponse::Message(ws_error(OpenEnvError::validation(
            "Invalid message: missing string field 'type'",
        )));
    };

    match kind {
        "reset" => {
            let data = raw.get("data").cloned().unwrap_or_else(empty_object);
            let reset = match serde_json::from_value(data) {
                Ok(reset) => reset,
                Err(error) => {
                    return WsHandlerResponse::Message(ws_error(OpenEnvError::validation(
                        error.to_string(),
                    )));
                }
            };
            let result = env
                .lock()
                .await
                .reset(reset)
                .await
                .and_then(serialize_result);
            state.manager.update_activity(session_id, false).await;
            WsHandlerResponse::Message(result.map(ws_observation).unwrap_or_else(ws_error))
        }
        "step" => {
            let Some(data) = raw.get("data").cloned() else {
                return WsHandlerResponse::Message(ws_error(OpenEnvError::validation(
                    "Invalid step message: missing field 'data'",
                )));
            };
            let action = match serde_json::from_value(data) {
                Ok(action) => action,
                Err(error) => {
                    return WsHandlerResponse::Message(ws_error(OpenEnvError::validation(
                        error.to_string(),
                    )));
                }
            };
            let result = env
                .lock()
                .await
                .step(action)
                .await
                .and_then(serialize_result);
            state.manager.update_activity(session_id, true).await;
            WsHandlerResponse::Message(result.map(ws_observation).unwrap_or_else(ws_error))
        }
        "state" => {
            let result = env.lock().await.state().await.and_then(serialize_value);
            state.manager.update_activity(session_id, false).await;
            WsHandlerResponse::Message(
                result
                    .and_then(|state| serialize_value(WSStateResponse::new(state)))
                    .unwrap_or_else(ws_error),
            )
        }
        "mcp" => {
            let Some(data) = raw.get("data").cloned() else {
                let rpc_response = JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::InvalidRequest,
                    Some("Invalid request: missing field 'data'".to_string()),
                    None,
                    None,
                );
                return WsHandlerResponse::Message(ws_mcp_response(rpc_response));
            };
            let request = match serde_json::from_value::<JsonRpcRequest>(data) {
                Ok(request) if request.jsonrpc == "2.0" => request,
                Ok(request) => {
                    let response = JsonRpcResponse::error(
                        crate::JsonRpcErrorCode::InvalidRequest,
                        Some(format!("Unsupported jsonrpc version: {}", request.jsonrpc)),
                        None,
                        request.id.as_ref(),
                    );
                    return WsHandlerResponse::Message(ws_mcp_response(response));
                }
                Err(error) => {
                    let response = JsonRpcResponse::error(
                        crate::JsonRpcErrorCode::InvalidRequest,
                        Some(format!("Invalid request: {error}")),
                        None,
                        None,
                    );
                    return WsHandlerResponse::Message(ws_mcp_response(response));
                }
            };

            let response = handle_mcp_request(state, request, Some(session_id), Some(env)).await;
            WsHandlerResponse::Message(ws_mcp_response(response))
        }
        "close" => WsHandlerResponse::Close,
        other => WsHandlerResponse::Message(ws_error(OpenEnvError::new(
            crate::ErrorCode::UnknownType,
            format!("Unknown message type: {other}"),
        ))),
    }
}

async fn mcp_post<F: EnvironmentFactory>(
    State(state): State<AppState<F>>,
    body: Bytes,
) -> axum::Json<JsonRpcResponse> {
    let request = match serde_json::from_slice::<JsonRpcRequest>(&body) {
        Ok(request) if request.jsonrpc == "2.0" => request,
        Ok(request) => {
            return axum::Json(JsonRpcResponse::error(
                crate::JsonRpcErrorCode::InvalidRequest,
                Some(format!("Unsupported jsonrpc version: {}", request.jsonrpc)),
                None,
                request.id.as_ref(),
            ));
        }
        Err(error) if error.is_syntax() => {
            return axum::Json(JsonRpcResponse::error(
                crate::JsonRpcErrorCode::ParseError,
                Some(format!("Parse error: {error}")),
                None,
                None,
            ));
        }
        Err(error) => {
            return axum::Json(JsonRpcResponse::error(
                crate::JsonRpcErrorCode::InvalidRequest,
                Some(format!("Invalid request: {error}")),
                None,
                None,
            ));
        }
    };

    axum::Json(handle_mcp_request(&state, request, None, None).await)
}

async fn mcp_ws_upgrade<F: EnvironmentFactory>(
    State(state): State<AppState<F>>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_mcp_ws(socket, state))
}

async fn handle_mcp_ws<F: EnvironmentFactory>(mut socket: WebSocket, state: AppState<F>) {
    let (session_id, env) = match state.manager.create_session().await {
        Ok(session) => session,
        Err(error) => {
            let response = JsonRpcResponse::error(
                crate::JsonRpcErrorCode::ServerError,
                Some(error.message),
                error.details,
                None,
            );
            send_json(&mut socket, &response).await;
            let _ = socket.close().await;
            return;
        }
    };

    while let Some(message) = socket.next().await {
        let Ok(message) = message else {
            break;
        };

        let Message::Text(text) = message else {
            if matches!(message, Message::Close(_)) {
                break;
            }
            continue;
        };

        let request = match serde_json::from_str::<JsonRpcRequest>(&text) {
            Ok(request) if request.jsonrpc == "2.0" => request,
            Ok(request) => {
                let response = JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::InvalidRequest,
                    Some(format!("Unsupported jsonrpc version: {}", request.jsonrpc)),
                    None,
                    request.id.as_ref(),
                );
                send_json(&mut socket, &response).await;
                continue;
            }
            Err(error) if error.is_syntax() => {
                let response = JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::ParseError,
                    Some(format!("Parse error: {error}")),
                    None,
                    None,
                );
                send_json(&mut socket, &response).await;
                continue;
            }
            Err(error) => {
                let response = JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::InvalidRequest,
                    Some(format!("Invalid request: {error}")),
                    None,
                    None,
                );
                send_json(&mut socket, &response).await;
                continue;
            }
        };

        let response = handle_mcp_request(&state, request, Some(&session_id), Some(&env)).await;
        send_json(&mut socket, &response).await;
    }

    let _ = state.manager.destroy_session(&session_id).await;
    let _ = socket.close().await;
}

async fn handle_mcp_request<F: EnvironmentFactory>(
    state: &AppState<F>,
    request: JsonRpcRequest,
    websocket_session_id: Option<&str>,
    websocket_env: Option<&Arc<tokio::sync::Mutex<F::Env>>>,
) -> JsonRpcResponse {
    let request_id = request.id.as_ref();
    let params = match request.params {
        Value::Object(params) => params,
        _ => {
            return JsonRpcResponse::error(
                crate::JsonRpcErrorCode::InvalidParams,
                Some("Params must be an object".to_string()),
                None,
                request_id,
            );
        }
    };

    let Some(method) = McpMethod::parse(&request.method) else {
        return JsonRpcResponse::error(
            crate::JsonRpcErrorCode::MethodNotFound,
            Some(format!("Method not found: {}", request.method)),
            None,
            request_id,
        );
    };

    match method {
        McpMethod::OpenEnvSessionCreate => {
            if let Some(session_id) = websocket_session_id {
                return JsonRpcResponse::success(json!({ "session_id": session_id }), request_id);
            }

            match state.manager.create_session().await {
                Ok((session_id, _)) => {
                    JsonRpcResponse::success(json!({ "session_id": session_id }), request_id)
                }
                Err(error) => mcp_error(crate::JsonRpcErrorCode::ServerError, error, request_id),
            }
        }
        McpMethod::OpenEnvSessionClose => {
            let Some(target_session_id) = params.get("session_id").and_then(Value::as_str) else {
                return JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::InvalidParams,
                    Some("Invalid params - 'session_id' is required".to_string()),
                    None,
                    request_id,
                );
            };

            if websocket_session_id.is_some_and(|session_id| session_id == target_session_id) {
                return JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::InvalidRequest,
                    Some(
                        "Cannot close active WebSocket-managed session via MCP method".to_string(),
                    ),
                    None,
                    request_id,
                );
            }

            match state.manager.destroy_session(target_session_id).await {
                Ok(true) => JsonRpcResponse::success(
                    json!({ "session_id": target_session_id, "closed": true }),
                    request_id,
                ),
                Ok(false) => JsonRpcResponse::error(
                    crate::JsonRpcErrorCode::InvalidParams,
                    Some(format!("Unknown session_id: {target_session_id}")),
                    None,
                    request_id,
                ),
                Err(error) => mcp_error(crate::JsonRpcErrorCode::InternalError, error, request_id),
            }
        }
        McpMethod::ToolsList | McpMethod::ToolsCall => {
            handle_mcp_tool_request(
                state,
                method,
                params,
                request_id,
                websocket_session_id,
                websocket_env,
            )
            .await
        }
    }
}

async fn handle_mcp_tool_request<F: EnvironmentFactory>(
    state: &AppState<F>,
    method: McpMethod,
    params: serde_json::Map<String, Value>,
    request_id: Option<&crate::mcp::JsonRpcId>,
    websocket_session_id: Option<&str>,
    websocket_env: Option<&Arc<tokio::sync::Mutex<F::Env>>>,
) -> JsonRpcResponse {
    if let Some(error) = validate_mcp_tool_params(method, &params, request_id) {
        return error;
    }

    if let Some(env) = websocket_env {
        let response = invoke_mcp_on_env(method, params, env, request_id).await;
        if let Some(session_id) = websocket_session_id {
            state
                .manager
                .update_activity(session_id, method == McpMethod::ToolsCall)
                .await;
        }
        return response.unwrap_or_else(|error| {
            mcp_error(crate::JsonRpcErrorCode::InternalError, error, request_id)
        });
    }

    if let Some(session_id) = params
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
    {
        let Some(env) = state.manager.get_session(&session_id).await else {
            return JsonRpcResponse::error(
                crate::JsonRpcErrorCode::InvalidParams,
                Some(format!("Unknown session_id: {session_id}")),
                None,
                request_id,
            );
        };

        let response = invoke_mcp_on_env(method, params, &env, request_id).await;
        state
            .manager
            .update_activity(&session_id, method == McpMethod::ToolsCall)
            .await;
        return response.unwrap_or_else(|error| {
            mcp_error(crate::JsonRpcErrorCode::InternalError, error, request_id)
        });
    }

    let mut env = match state.manager.create_temporary().await {
        Ok(env) => env,
        Err(error) => return mcp_error(crate::JsonRpcErrorCode::ServerError, error, request_id),
    };
    let response = invoke_mcp_on_temp_env(method, params, &mut env, request_id).await;
    let _ = env.close().await;
    response.unwrap_or_else(|error| {
        mcp_error(crate::JsonRpcErrorCode::InternalError, error, request_id)
    })
}

fn validate_mcp_tool_params(
    method: McpMethod,
    params: &serde_json::Map<String, Value>,
    request_id: Option<&crate::mcp::JsonRpcId>,
) -> Option<JsonRpcResponse> {
    if method != McpMethod::ToolsCall {
        return None;
    }

    let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
        return Some(JsonRpcResponse::error(
            crate::JsonRpcErrorCode::InvalidParams,
            Some("Missing 'name' in params".to_string()),
            None,
            request_id,
        ));
    };

    validate_tool_name(tool_name).err().map(|error| {
        JsonRpcResponse::error(
            crate::JsonRpcErrorCode::InvalidParams,
            Some(error.message),
            error.details,
            request_id,
        )
    })
}

async fn invoke_mcp_on_env<E: Environment>(
    method: McpMethod,
    params: serde_json::Map<String, Value>,
    env: &Arc<tokio::sync::Mutex<E>>,
    request_id: Option<&crate::mcp::JsonRpcId>,
) -> Result<JsonRpcResponse> {
    let mut env = env.lock().await;
    invoke_mcp_on_locked_env(method, params, &mut *env, request_id).await
}

async fn invoke_mcp_on_temp_env<E: Environment>(
    method: McpMethod,
    params: serde_json::Map<String, Value>,
    env: &mut E,
    request_id: Option<&crate::mcp::JsonRpcId>,
) -> Result<JsonRpcResponse> {
    invoke_mcp_on_locked_env(method, params, env, request_id).await
}

async fn invoke_mcp_on_locked_env<E: Environment>(
    method: McpMethod,
    params: serde_json::Map<String, Value>,
    env: &mut E,
    request_id: Option<&crate::mcp::JsonRpcId>,
) -> Result<JsonRpcResponse> {
    if !env.supports_mcp() {
        return Err(OpenEnvError::mcp_unsupported());
    }

    match method {
        McpMethod::ToolsList => {
            let tools = env.list_tools().await?;
            validate_tools(&tools)?;
            serialize_value(json!({ "tools": tools }))
                .map(|value| JsonRpcResponse::success(value, request_id))
        }
        McpMethod::ToolsCall => {
            let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
                return Err(OpenEnvError::validation("Missing 'name' in params"));
            };
            validate_tool_name(tool_name)?;
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(empty_object);
            let result = env.call_tool(tool_name, arguments).await?;
            serialize_value(result).map(|value| JsonRpcResponse::success(value, request_id))
        }
        McpMethod::OpenEnvSessionCreate | McpMethod::OpenEnvSessionClose => {
            unreachable!("session lifecycle methods are handled before tool dispatch")
        }
    }
}

fn serialize_result<O: Serialize>(result: StepResult<O>) -> Result<Value> {
    serialize_value(result)
}

fn serialize_value<T: Serialize>(value: T) -> Result<Value> {
    serde_json::to_value(value).map_err(|error| OpenEnvError::execution(error.to_string()))
}

fn parse_reset_body<E: Environment>(body: &[u8]) -> Result<E::Reset> {
    if body.is_empty() {
        return Ok(E::Reset::default());
    }
    serde_json::from_slice(body).map_err(|error| OpenEnvError::validation(error.to_string()))
}

fn ws_observation(data: Value) -> Value {
    json!({
        "type": "observation",
        "data": data,
    })
}

fn ws_mcp_response(response: JsonRpcResponse) -> Value {
    json!({
        "type": "mcp",
        "data": response,
    })
}

fn ws_error(error: OpenEnvError) -> Value {
    json!({
        "type": "error",
        "data": {
            "message": error.message,
            "code": error.code.as_ws_str(),
            "details": error.details,
        }
    })
}

fn error_response_value(error: OpenEnvError) -> Value {
    json!({
        "error": {
            "message": error.message,
            "code": error.code.as_ws_str(),
            "details": error.details,
        }
    })
}

fn http_error_response(error: OpenEnvError, status: StatusCode) -> axum::response::Response {
    (status, axum::Json(error_response_value(error))).into_response()
}

fn mcp_error(
    code: crate::JsonRpcErrorCode,
    error: OpenEnvError,
    request_id: Option<&crate::mcp::JsonRpcId>,
) -> JsonRpcResponse {
    JsonRpcResponse::error(code, Some(error.message), error.details, request_id)
}

async fn send_json(socket: &mut WebSocket, value: &impl Serialize) {
    let text = match serde_json::to_string(value) {
        Ok(text) => text,
        Err(error) => {
            tracing::warn!(%error, "failed to serialize OpenEnv websocket response");
            return;
        }
    };
    if let Err(error) = socket.send(Message::Text(text.into())).await {
        tracing::warn!(%error, "failed to send OpenEnv websocket response");
    }
}

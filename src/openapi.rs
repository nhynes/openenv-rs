use serde_json::{Value, json};

use crate::{
    Environment, EnvironmentFactory,
    types::{SchemaResponse, ServerMode},
};

pub(crate) fn schema_response<E: Environment>() -> SchemaResponse {
    SchemaResponse {
        action: schema_for::<E::Action>(),
        observation: schema_for::<E::Observation>(),
        state: schema_for::<E::State>(),
    }
}

pub(crate) fn openapi<F: EnvironmentFactory>(mode: ServerMode, mcp_enabled: bool) -> Value {
    let mut paths = serde_json::Map::new();
    paths.insert(
        "/health".to_string(),
        json!({
            "get": {
                "tags": ["Health"],
                "summary": "Health check",
                "responses": {"200": {"description": "Server health"}}
            }
        }),
    );
    paths.insert(
        "/metadata".to_string(),
        json!({
            "get": {
                "tags": ["Environment Info"],
                "summary": "Get environment metadata",
                "responses": {"200": {"description": "Environment metadata"}}
            }
        }),
    );
    paths.insert(
        "/schema".to_string(),
        json!({
            "get": {
                "tags": ["Schema"],
                "summary": "Get action, observation, and state schemas",
                "responses": {"200": {"description": "Schemas"}}
            }
        }),
    );

    if mode == ServerMode::Simulation {
        paths.insert(
            "/reset".to_string(),
            json!({
                "post": {
                    "tags": ["Environment Control"],
                    "summary": "Reset the environment",
                    "responses": {"200": {"description": "Initial observation"}}
                }
            }),
        );
        paths.insert(
            "/step".to_string(),
            json!({
                "post": {
                    "tags": ["Environment Control"],
                    "summary": "Execute an action",
                    "responses": {"200": {"description": "Resulting observation"}}
                }
            }),
        );
        paths.insert(
            "/state".to_string(),
            json!({
                "get": {
                    "tags": ["State Management"],
                    "summary": "Get current state",
                    "responses": {"200": {"description": "Environment state"}}
                }
            }),
        );
    }

    if mcp_enabled {
        paths.insert(
            "/mcp".to_string(),
            json!({
                "post": {
                    "tags": ["MCP"],
                    "summary": "OpenEnv MCP JSON-RPC endpoint",
                    "responses": {"200": {"description": "JSON-RPC response"}}
                }
            }),
        );
    }

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "OpenEnv Environment HTTP API",
            "version": env!("CARGO_PKG_VERSION")
        },
        "paths": paths,
        "x-openenv": {
            "mode": mode,
            "websocket": {
                "path": "/ws",
                "messages": ["reset", "step", "state", "close", "mcp"]
            },
            "mcp": if mcp_enabled { json!({"path": "/mcp"}) } else { Value::Null },
            "schemas": {
                "reset": schema_for::<<<F as EnvironmentFactory>::Env as Environment>::Reset>(),
                "action": schema_for::<<<F as EnvironmentFactory>::Env as Environment>::Action>(),
                "observation": schema_for::<<<F as EnvironmentFactory>::Env as Environment>::Observation>(),
                "state": schema_for::<<<F as EnvironmentFactory>::Env as Environment>::State>()
            }
        }
    })
}

fn schema_for<T: schemars::JsonSchema>() -> Value {
    serde_json::to_value(schemars::schema_for!(T)).expect("JSON schema should serialize")
}

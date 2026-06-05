//! Rust server scaffolding for OpenEnv-compatible environments.
//!
//! The crate provides the server-side protocol surfaces used by Python OpenEnv:
//! health, metadata, schema, OpenAPI, websocket control sessions, and MCP
//! JSON-RPC endpoints. Environment authors implement [`Environment`] and pass a
//! factory into [`OpenEnvServer`].

mod environment;
mod error;
mod mcp;
mod openapi;
mod server;
mod session;
mod types;

pub use environment::{Environment, EnvironmentFactory};
pub use error::{ErrorCode, OpenEnvError, Result};
pub use mcp::{
    CallToolResult, Content, JsonRpcError, JsonRpcErrorCode, JsonRpcRequest, JsonRpcResponse,
    McpMethod, McpTool, RESERVED_TOOL_NAMES,
};
pub use server::{OpenEnvServer, ServerConfig};
pub use types::{
    ConcurrencyConfig, EnvironmentMetadata, HealthResponse, HealthStatus, Scalar, SchemaResponse,
    ServerMode, SessionInfo, StepHttpRequest, StepResult, WSErrorCode, WSObservationResponse,
    WSStateResponse,
};

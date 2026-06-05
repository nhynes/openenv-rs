use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, OpenEnvError>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidJson,
    UnknownType,
    ValidationError,
    ExecutionError,
    CapacityReached,
    FactoryError,
    SessionError,
    McpUnsupported,
    McpToolNotFound,
}

impl ErrorCode {
    pub(crate) fn as_ws_str(&self) -> &'static str {
        match self {
            Self::InvalidJson => "INVALID_JSON",
            Self::UnknownType => "UNKNOWN_TYPE",
            Self::ValidationError => "VALIDATION_ERROR",
            Self::ExecutionError => "EXECUTION_ERROR",
            Self::CapacityReached => "CAPACITY_REACHED",
            Self::FactoryError => "FACTORY_ERROR",
            Self::SessionError => "SESSION_ERROR",
            Self::McpUnsupported => "MCP_UNSUPPORTED",
            Self::McpToolNotFound => "MCP_TOOL_NOT_FOUND",
        }
    }
}

#[derive(Clone, Debug, Error, Serialize, Deserialize, JsonSchema)]
#[error("{message}")]
pub struct OpenEnvError {
    pub code: ErrorCode,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl OpenEnvError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: impl Into<Value>) -> Self {
        self.details = Some(details.into());
        self
    }

    pub fn validation(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ValidationError, message)
    }

    pub fn execution(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::ExecutionError, message)
    }

    pub fn capacity(active_sessions: usize, max_sessions: usize) -> Self {
        Self::new(
            ErrorCode::CapacityReached,
            format!("maximum concurrent sessions reached: {active_sessions}/{max_sessions}"),
        )
        .with_details(serde_json::json!({
            "active_sessions": active_sessions,
            "max_sessions": max_sessions,
        }))
    }

    pub fn session(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::SessionError, message)
    }

    pub fn factory(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::FactoryError, message)
    }

    pub fn mcp_unsupported() -> Self {
        Self::new(
            ErrorCode::McpUnsupported,
            "Environment does not support MCP",
        )
    }

    pub fn mcp_tool_not_found(name: &str) -> Self {
        Self::new(
            ErrorCode::McpToolNotFound,
            format!("Tool not found: {name}"),
        )
    }
}

impl From<serde_json::Error> for OpenEnvError {
    fn from(error: serde_json::Error) -> Self {
        Self::validation(error.to_string())
    }
}

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{OpenEnvError, Result};

pub use rmcp::model::{CallToolResult, Content};

/// Tool names reserved by OpenEnv orchestration controls.
pub const RESERVED_TOOL_NAMES: &[&str] = &["reset", "step", "state", "close"];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// JSON-RPC method names supported by the OpenEnv MCP compatibility layer.
pub enum McpMethod {
    ToolsList,
    ToolsCall,
    OpenEnvSessionCreate,
    OpenEnvSessionClose,
}

impl McpMethod {
    pub fn parse(method: &str) -> Option<Self> {
        match method {
            "tools/list" => Some(Self::ToolsList),
            "tools/call" => Some(Self::ToolsCall),
            "openenv/session/create" => Some(Self::OpenEnvSessionCreate),
            "openenv/session/close" => Some(Self::OpenEnvSessionClose),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
/// MCP tool descriptor returned by `tools/list`.
pub struct McpTool {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema", alias = "input_schema")]
    pub input_schema: Value,
    #[serde(
        rename = "outputSchema",
        alias = "output_schema",
        skip_serializing_if = "Option::is_none"
    )]
    pub output_schema: Option<Value>,
}

impl McpTool {
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
    ) -> Result<Self> {
        let name = name.into();
        validate_tool_name(&name)?;
        Ok(Self {
            name,
            description: description.into(),
            input_schema,
            output_schema: None,
        })
    }

    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }
}

/// Validate that a tool name does not collide with OpenEnv controls.
pub fn validate_tool_name(name: &str) -> Result<()> {
    if RESERVED_TOOL_NAMES.contains(&name) {
        return Err(OpenEnvError::validation(format!(
            "MCP tool name '{name}' is reserved by OpenEnv"
        )));
    }
    Ok(())
}

pub(crate) fn validate_tools(tools: &[McpTool]) -> Result<()> {
    for tool in tools {
        validate_tool_name(&tool.name)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(i32)]
/// JSON-RPC error codes used by the MCP compatibility layer.
pub enum JsonRpcErrorCode {
    ParseError = -32700,
    InvalidRequest = -32600,
    MethodNotFound = -32601,
    InvalidParams = -32602,
    InternalError = -32603,
    ServerError = -32000,
}

impl JsonRpcErrorCode {
    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn default_message(self) -> &'static str {
        match self {
            Self::ParseError => "Parse error",
            Self::InvalidRequest => "Invalid Request",
            Self::MethodNotFound => "Method not found",
            Self::InvalidParams => "Invalid params",
            Self::InternalError => "Internal error",
            Self::ServerError => "Server error",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
/// JSON-RPC request identifier.
pub enum JsonRpcId {
    String(String),
    Number(i64),
    Null,
}

impl JsonRpcId {
    pub(crate) fn as_json(&self) -> Value {
        match self {
            Self::String(value) => Value::String(value.clone()),
            Self::Number(value) => Value::Number((*value).into()),
            Self::Null => Value::Null,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// JSON-RPC request accepted by `/mcp` and websocket `mcp` messages.
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default = "crate::types::empty_object")]
    pub params: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<JsonRpcId>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// JSON-RPC error object.
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// JSON-RPC response emitted by MCP endpoints.
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
    pub id: Value,
}

impl JsonRpcResponse {
    pub fn success(result: Value, id: Option<&JsonRpcId>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            result: Some(result),
            error: None,
            id: id.map(JsonRpcId::as_json).unwrap_or(Value::Null),
        }
    }

    pub fn error(
        code: JsonRpcErrorCode,
        message: Option<String>,
        data: Option<Value>,
        id: Option<&JsonRpcId>,
    ) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            result: None,
            error: Some(JsonRpcError {
                code: code.as_i32(),
                message: message.unwrap_or_else(|| code.default_message().to_string()),
                data,
            }),
            id: id.map(JsonRpcId::as_json).unwrap_or(Value::Null),
        }
    }
}

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::{
    Result,
    mcp::{CallToolResult, McpTool, validate_tool_name},
    types::{EnvironmentMetadata, StepResult},
};

#[async_trait]
/// An OpenEnv environment instance.
///
/// A fresh instance is created for every persistent websocket or MCP session.
/// Stateless simulation HTTP routes create a temporary instance per request,
/// matching the Python OpenEnv server behavior.
pub trait Environment: Send + 'static {
    /// Parameters accepted by `reset`.
    type Reset: DeserializeOwned + Serialize + JsonSchema + Default + Send + 'static;
    /// Action payload accepted by `step`.
    type Action: DeserializeOwned + Serialize + JsonSchema + Send + 'static;
    /// Observation returned inside [`StepResult`].
    type Observation: Serialize + JsonSchema + Send + 'static;
    /// State returned by `state`.
    type State: Serialize + JsonSchema + Send + 'static;

    /// Reset the environment and return an initial observation.
    async fn reset(&mut self, reset: Self::Reset) -> Result<StepResult<Self::Observation>>;

    /// Execute an action and return the resulting observation.
    async fn step(&mut self, action: Self::Action) -> Result<StepResult<Self::Observation>>;

    /// Return the current internal environment state.
    async fn state(&mut self) -> Result<Self::State>;

    /// Release any resources held by this environment instance.
    async fn close(&mut self) -> Result<()> {
        Ok(())
    }

    /// Return metadata exposed through `GET /metadata`.
    fn metadata(&self) -> EnvironmentMetadata {
        EnvironmentMetadata::new(
            std::any::type_name::<Self>(),
            format!("{} environment", std::any::type_name::<Self>()),
        )
    }

    /// Whether this environment exposes MCP tools.
    fn supports_mcp(&self) -> bool {
        false
    }

    /// List MCP tools exposed by this environment.
    async fn list_tools(&mut self) -> Result<Vec<McpTool>> {
        Err(crate::OpenEnvError::mcp_unsupported())
    }

    /// Call an MCP tool and return an RMCP-compatible tool result.
    async fn call_tool(&mut self, name: &str, _arguments: Value) -> Result<CallToolResult> {
        validate_tool_name(name)?;
        Err(crate::OpenEnvError::mcp_tool_not_found(name))
    }
}

#[async_trait]
/// Factory for creating independent environment instances.
pub trait EnvironmentFactory: Clone + Send + Sync + 'static {
    /// Environment type created by this factory.
    type Env: Environment;

    /// Create a new environment instance.
    async fn create(&self) -> Result<Self::Env>;
}

#[async_trait]
impl<F, Env> EnvironmentFactory for F
where
    F: Fn() -> Env + Clone + Send + Sync + 'static,
    Env: Environment,
{
    type Env = Env;

    async fn create(&self) -> Result<Self::Env> {
        Ok((self)())
    }
}

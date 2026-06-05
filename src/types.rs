use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
/// Server route mode.
pub enum ServerMode {
    #[default]
    Simulation,
    Production,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
/// Health status values returned by `GET /health`.
pub enum HealthStatus {
    #[default]
    Healthy,
    Unhealthy,
    Degraded,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Response returned by `GET /health`.
pub struct HealthResponse {
    pub status: HealthStatus,
}

impl Default for HealthResponse {
    fn default() -> Self {
        Self {
            status: HealthStatus::Healthy,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Metadata returned by `GET /metadata`.
pub struct EnvironmentMetadata {
    pub name: String,
    pub description: String,
    pub readme_content: Option<String>,
    pub version: Option<String>,
    pub author: Option<String>,
    pub documentation_url: Option<String>,
}

impl EnvironmentMetadata {
    pub fn new(name: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            readme_content: None,
            version: Some(env!("CARGO_PKG_VERSION").to_string()),
            author: None,
            documentation_url: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
/// OpenEnv reward scalar.
pub enum Scalar {
    Bool(bool),
    Integer(i64),
    Float(f64),
}

impl From<bool> for Scalar {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for Scalar {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<i32> for Scalar {
    fn from(value: i32) -> Self {
        Self::Integer(i64::from(value))
    }
}

impl From<u32> for Scalar {
    fn from(value: u32) -> Self {
        Self::Integer(i64::from(value))
    }
}

impl From<u64> for Scalar {
    fn from(value: u64) -> Self {
        Self::Integer(value.try_into().unwrap_or(i64::MAX))
    }
}

impl From<f64> for Scalar {
    fn from(value: f64) -> Self {
        Self::Float(value)
    }
}

impl From<f32> for Scalar {
    fn from(value: f32) -> Self {
        Self::Float(f64::from(value))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Result returned by `reset` and `step`.
pub struct StepResult<O> {
    pub observation: O,
    pub reward: Option<Scalar>,
    pub done: bool,
}

impl<O> StepResult<O> {
    pub fn new(observation: O) -> Self {
        Self {
            observation,
            reward: None,
            done: false,
        }
    }

    pub fn with_reward(mut self, reward: impl Into<Scalar>) -> Self {
        self.reward = Some(reward.into());
        self
    }

    pub fn done(mut self, done: bool) -> Self {
        self.done = done;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Request body accepted by simulation-mode `POST /step`.
pub struct StepHttpRequest<A> {
    pub action: A,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Response returned by `GET /schema`.
pub struct SchemaResponse {
    pub action: Value,
    pub observation: Value,
    pub state: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Persistent session capacity and idle-timeout configuration.
pub struct ConcurrencyConfig {
    pub max_concurrent_envs: usize,
    pub session_timeout: Option<f64>,
}

impl Default for ConcurrencyConfig {
    fn default() -> Self {
        Self {
            max_concurrent_envs: 1,
            session_timeout: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Information tracked for a persistent session.
pub struct SessionInfo {
    pub session_id: String,
    pub created_at: f64,
    pub last_activity_at: f64,
    pub step_count: u64,
    pub environment_type: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
/// Error codes used in websocket error envelopes.
pub enum WSErrorCode {
    InvalidJson,
    UnknownType,
    ValidationError,
    ExecutionError,
    CapacityReached,
    FactoryError,
    SessionError,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Websocket observation response envelope.
pub struct WSObservationResponse {
    #[serde(rename = "type")]
    pub kind: String,
    pub data: Value,
}

impl WSObservationResponse {
    pub fn new(data: Value) -> Self {
        Self {
            kind: "observation".to_string(),
            data,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
/// Websocket state response envelope.
pub struct WSStateResponse {
    #[serde(rename = "type")]
    pub kind: String,
    pub data: Value,
}

impl WSStateResponse {
    pub fn new(data: Value) -> Self {
        Self {
            kind: "state".to_string(),
            data,
        }
    }
}

pub(crate) fn empty_object() -> Value {
    Value::Object(Map::new())
}

use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    Environment, EnvironmentFactory, OpenEnvError, Result,
    types::{ConcurrencyConfig, SessionInfo},
};

pub(crate) struct ManagedSession<E: Environment> {
    pub env: Arc<Mutex<E>>,
    pub info: SessionInfo,
}

pub(crate) struct SessionManager<F: EnvironmentFactory> {
    factory: F,
    config: ConcurrencyConfig,
    inner: Mutex<SessionManagerInner<F::Env>>,
}

pub(crate) struct SessionManagerInner<E: Environment> {
    sessions: HashMap<String, ManagedSession<E>>,
    pending_sessions: usize,
}

impl<F> SessionManager<F>
where
    F: EnvironmentFactory,
{
    pub fn new(factory: F, config: ConcurrencyConfig) -> Self {
        Self {
            factory,
            config,
            inner: Mutex::new(SessionManagerInner {
                sessions: HashMap::new(),
                pending_sessions: 0,
            }),
        }
    }

    pub async fn create_session(&self) -> Result<(String, Arc<Mutex<F::Env>>)> {
        {
            let mut inner = self.inner.lock().await;
            let active_or_pending = inner.sessions.len() + inner.pending_sessions;
            if active_or_pending >= self.config.max_concurrent_envs {
                return Err(OpenEnvError::capacity(
                    active_or_pending,
                    self.config.max_concurrent_envs,
                ));
            }
            inner.pending_sessions += 1;
        }

        let env = match self.factory.create().await {
            Ok(env) => env,
            Err(error) => {
                self.inner.lock().await.pending_sessions -= 1;
                return Err(OpenEnvError::factory(error.to_string()));
            }
        };
        let env_type = std::any::type_name::<F::Env>().to_string();
        let env = Arc::new(Mutex::new(env));
        let session_id = Uuid::new_v4().to_string();
        let now = unix_seconds();

        let mut inner = self.inner.lock().await;
        inner.pending_sessions -= 1;
        inner.sessions.insert(
            session_id.clone(),
            ManagedSession {
                env: Arc::clone(&env),
                info: SessionInfo {
                    session_id: session_id.clone(),
                    created_at: now,
                    last_activity_at: now,
                    step_count: 0,
                    environment_type: env_type,
                },
            },
        );

        Ok((session_id, env))
    }

    pub async fn create_temporary(&self) -> Result<F::Env> {
        self.factory
            .create()
            .await
            .map_err(|error| OpenEnvError::factory(error.to_string()))
    }

    pub async fn get_session(&self, session_id: &str) -> Option<Arc<Mutex<F::Env>>> {
        self.inner
            .lock()
            .await
            .sessions
            .get(session_id)
            .map(|session| Arc::clone(&session.env))
    }

    pub async fn destroy_session(&self, session_id: &str) -> Result<bool> {
        let session = self.inner.lock().await.sessions.remove(session_id);
        let Some(session) = session else {
            return Ok(false);
        };

        session.env.lock().await.close().await?;
        Ok(true)
    }

    pub async fn destroy_idle_sessions(&self, idle_seconds: f64) -> Result<usize> {
        let now = unix_seconds();
        let expired = {
            let mut inner = self.inner.lock().await;
            let expired_ids = inner
                .sessions
                .iter()
                .filter_map(|(session_id, session)| {
                    let idle_for = now - session.info.last_activity_at;
                    (idle_for >= idle_seconds).then(|| session_id.clone())
                })
                .collect::<Vec<_>>();

            expired_ids
                .into_iter()
                .filter_map(|session_id| inner.sessions.remove(&session_id))
                .collect::<Vec<_>>()
        };

        let expired_count = expired.len();
        for session in expired {
            session.env.lock().await.close().await?;
        }
        Ok(expired_count)
    }

    pub async fn update_activity(&self, session_id: &str, increment_step: bool) {
        let mut inner = self.inner.lock().await;
        if let Some(session) = inner.sessions.get_mut(session_id) {
            session.info.last_activity_at = unix_seconds();
            if increment_step {
                session.info.step_count += 1;
            }
        }
    }
}

fn unix_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or_default()
}

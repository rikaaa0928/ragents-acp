use crate::config::BridgeConfig;
use crate::session_state::map_client_error;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::Error;
use ragents_client::RagentsClient;
use std::sync::{Arc, RwLock};

#[derive(Clone, Debug)]
pub struct AuthManager {
    server_url: String,
    default_token: Option<String>,
    require_auth: bool,
    active_token: Arc<RwLock<Option<String>>>,
}

impl AuthManager {
    pub fn new(config: &BridgeConfig) -> Self {
        Self {
            server_url: config.server_url.clone(),
            default_token: config.auth_token.clone(),
            require_auth: config.require_auth,
            active_token: Arc::new(RwLock::new(config.auth_token.clone())),
        }
    }

    pub fn current_token(&self) -> Option<String> {
        self.active_token
            .read()
            .expect("auth token lock poisoned")
            .clone()
    }

    pub fn require_client(&self) -> Result<RagentsClient, Error> {
        let token = self.current_token();
        if self.require_auth && token.is_none() {
            return Err(Error::auth_required());
        }
        Ok(RagentsClient::new(self.server_url.clone()).with_auth_token(token))
    }

    pub fn auth_methods(&self) -> Vec<v1::AuthMethod> {
        if self.require_auth || self.default_token.is_some() {
            vec![v1::AuthMethod::Agent(
                v1::AuthMethodAgent::new("bearer-token", "ragents Bearer Token").description(
                    "Authenticate to ragents-apiserver using a token supplied via _meta.token",
                ),
            )]
        } else {
            vec![]
        }
    }

    pub async fn authenticate(
        &self,
        req: v1::AuthenticateRequest,
    ) -> Result<v1::AuthenticateResponse, Error> {
        let method = req.method_id.0.as_ref();
        if method != "bearer-token" && method != "token" {
            return Err(Error::invalid_params().data(format!(
                "unsupported auth method '{method}'; expected 'bearer-token'"
            )));
        }

        let meta_token = req.meta.as_ref().and_then(|meta| {
            ["token", "authToken", "bearerToken", "apiKey"]
                .iter()
                .find_map(|key| meta.get(*key).and_then(|v| v.as_str()))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

        let candidate = meta_token.or_else(|| self.default_token.clone());
        if self.require_auth && candidate.is_none() {
            return Err(Error::invalid_params()
                .data("missing _meta.token for 'bearer-token' authentication"));
        }

        let client = RagentsClient::new(self.server_url.clone()).with_auth_token(candidate.clone());
        client.get_cluster().await.map_err(map_client_error)?;

        *self.active_token.write().expect("auth token lock poisoned") = candidate;
        Ok(v1::AuthenticateResponse::new())
    }

    pub fn status(&self) -> v1::AuthStatusResponse {
        let token = self.current_token();
        let state = match (self.require_auth, &token) {
            (_, Some(_)) => v1::AuthState::Authenticated,
            (true, None) => v1::AuthState::Unauthenticated,
            (false, None) => v1::AuthState::NotRequired,
        };
        let mut resp = v1::AuthStatusResponse::new(state);
        if token.is_some() {
            resp = resp.accounts(vec![v1::AuthAccount::new("bearer-token")
                .description("ragents-apiserver client token")
                .active(true)]);
        }
        resp
    }

    pub fn logout(&self) -> v1::LogoutResponse {
        *self.active_token.write().expect("auth token lock poisoned") = None;
        v1::LogoutResponse::new()
    }
}

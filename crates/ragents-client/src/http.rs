use crate::ClientError;
use chrono::Utc;
use eventsource_stream::Eventsource;
use futures::{Stream, StreamExt};
use ragents_protocol::*;
use reqwest::{Client, StatusCode};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;

#[derive(Clone)]
pub struct RagentsClient {
    base_url: String,
    unix_socket: Option<PathBuf>,
    auth_token: Option<String>,
    http: Client,
}

fn build_http_client(unix_socket: Option<&Path>, auth_token: Option<&str>) -> Client {
    let mut builder = Client::builder();
    #[cfg(unix)]
    if let Some(sock_path) = unix_socket {
        builder = builder.unix_socket(sock_path);
    }
    #[cfg(not(unix))]
    let _ = unix_socket;

    if let Some(tok) = auth_token {
        let mut headers = reqwest::header::HeaderMap::new();
        if let Ok(val) = reqwest::header::HeaderValue::from_str(&format!("Bearer {tok}")) {
            headers.insert(reqwest::header::AUTHORIZATION, val);
            builder = builder.default_headers(headers);
        }
    }
    builder.build().unwrap_or_else(|_| Client::new())
}

impl RagentsClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        crate::ensure_rustls_crypto_provider();
        let raw = base_url.into();
        let trimmed = raw.trim().trim_end_matches('/');
        if let Some(sock) = trimmed.strip_prefix("unix://") {
            return Self::new_unix(PathBuf::from(sock));
        }
        Self {
            base_url: trimmed.to_string(),
            unix_socket: None,
            auth_token: None,
            http: build_http_client(None, None),
        }
    }

    pub fn new_unix(socket_path: impl Into<PathBuf>) -> Self {
        crate::ensure_rustls_crypto_provider();
        let sock = socket_path.into();
        let http = build_http_client(Some(&sock), None);
        Self {
            base_url: "http://localhost".to_string(),
            unix_socket: Some(sock),
            auth_token: None,
            http,
        }
    }

    pub fn with_auth_token(mut self, auth_token: Option<String>) -> Self {
        self.auth_token = auth_token;
        self.http = build_http_client(self.unix_socket.as_deref(), self.auth_token.as_deref());
        self
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn unix_socket_path(&self) -> Option<&Path> {
        self.unix_socket.as_deref()
    }

    pub fn ws_tunnel_url(&self) -> String {
        if let Some(ref sock) = self.unix_socket {
            return format!("ws+unix://{}|/api/v1/daemon/tunnel", sock.to_string_lossy());
        }
        let ws_base = if let Some(rest) = self.base_url.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = self.base_url.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            format!("ws://{}", self.base_url)
        };
        format!("{ws_base}/api/v1/daemon/tunnel")
    }

    async fn parse_response<T: serde::de::DeserializeOwned>(
        resp: reqwest::Response,
    ) -> Result<T, ClientError> {
        let status = resp.status();
        if !status.is_success() {
            let status_code = status.as_u16();
            let text = resp.text().await.unwrap_or_default();
            let message = serde_json::from_str::<serde_json::Value>(&text)
                .ok()
                .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
                .unwrap_or(text);
            return Err(ClientError::Api {
                status: status_code,
                message,
            });
        }
        Ok(resp.json::<T>().await?)
    }

    pub async fn get_cluster(&self) -> Result<Cluster, ClientError> {
        let url = format!("{}/api/v1/cluster", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn patch_cluster(&self, patch: PatchClusterRequest) -> Result<Cluster, ClientError> {
        let url = format!("{}/api/v1/cluster", self.base_url);
        let resp = self.http.patch(url).json(&patch).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_nodes(&self) -> Result<Vec<Node>, ClientError> {
        let url = format!("{}/api/v1/nodes", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_models(&self) -> Result<ClusterModelsResponse, ClientError> {
        let url = format!("{}/api/v1/models", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn refresh_models(&self) -> Result<ClusterModelsResponse, ClientError> {
        let url = format!("{}/api/v1/models/refresh", self.base_url);
        let resp = self.http.post(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn get_node(&self, node_id: &NodeId) -> Result<Option<Node>, ClientError> {
        let url = format!("{}/api/v1/nodes/{}", self.base_url, node_id);
        let resp = self.http.get(url).send().await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Self::parse_response(resp).await.map(Some)
    }

    pub async fn patch_node(
        &self,
        node_id: &NodeId,
        patch: PatchNodeRequest,
    ) -> Result<Node, ClientError> {
        let url = format!("{}/api/v1/nodes/{}", self.base_url, node_id);
        let resp = self.http.patch(url).json(&patch).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn delete_node(&self, node_id: &NodeId) -> Result<serde_json::Value, ClientError> {
        let url = format!("{}/api/v1/nodes/{}", self.base_url, node_id);
        let resp = self.http.delete(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn create_session(
        &self,
        req: CreateSessionRequest,
    ) -> Result<CreateSessionResponse, ClientError> {
        let url = format!("{}/api/v1/sessions", self.base_url);
        let resp = self.http.post(url).json(&req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_sessions(&self) -> Result<Vec<Session>, ClientError> {
        let url = format!("{}/api/v1/sessions", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn get_session(
        &self,
        session_id: &SessionId,
    ) -> Result<Option<Session>, ClientError> {
        let url = format!("{}/api/v1/sessions/{}", self.base_url, session_id);
        let resp = self.http.get(url).send().await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Self::parse_response(resp).await.map(Some)
    }

    pub async fn patch_session(
        &self,
        session_id: &SessionId,
        patch: PatchSessionRequest,
    ) -> Result<Session, ClientError> {
        let url = format!("{}/api/v1/sessions/{}", self.base_url, session_id);
        let resp = self.http.patch(url).json(&patch).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_public_extensions(
        &self,
    ) -> Result<Vec<ClusterExtensionPublicInfo>, ClientError> {
        let url = format!("{}/api/v1/extensions", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn get_cluster_extensions(&self) -> Result<ClusterExtensionsSnapshot, ClientError> {
        let url = format!("{}/api/v1/cluster/extensions", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn install_cluster_extension(
        &self,
        req: &InstallClusterExtensionRequest,
    ) -> Result<InstallClusterExtensionResponse, ClientError> {
        let url = format!("{}/api/v1/cluster/extensions/install", self.base_url);
        let resp = self.http.post(url).json(req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn upgrade_cluster_extensions(
        &self,
        req: &UpgradeClusterExtensionRequest,
    ) -> Result<UpgradeClusterExtensionResponse, ClientError> {
        let url = format!("{}/api/v1/cluster/extensions/upgrade", self.base_url);
        let resp = self.http.post(url).json(req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn patch_cluster_extension(
        &self,
        id: &CanonicalExtensionId,
        patch: &PatchClusterExtensionRequest,
    ) -> Result<ClusterExtensionSpec, ClientError> {
        let url = format!(
            "{}/api/v1/cluster/extensions/{}",
            self.base_url,
            id.canonical_full()
        );
        let resp = self.http.patch(url).json(patch).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn delete_cluster_extension(
        &self,
        id: &CanonicalExtensionId,
    ) -> Result<serde_json::Value, ClientError> {
        let url = format!(
            "{}/api/v1/cluster/extensions/{}",
            self.base_url,
            id.canonical_full()
        );
        let resp = self.http.delete(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_extension_repos(&self) -> Result<Vec<ExtensionRepoEntry>, ClientError> {
        let url = format!("{}/api/v1/cluster/extensions/repositories", self.base_url);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn upsert_extension_repo(
        &self,
        req: &UpsertExtensionRepoRequest,
    ) -> Result<Vec<ExtensionRepoEntry>, ClientError> {
        let url = format!("{}/api/v1/cluster/extensions/repositories", self.base_url);
        let resp = self.http.post(url).json(req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn rename_extension_repo(
        &self,
        name: &str,
        new_name: &str,
    ) -> Result<Vec<ExtensionRepoEntry>, ClientError> {
        let url = format!(
            "{}/api/v1/cluster/extensions/repositories/{}",
            self.base_url, name
        );
        let resp = self
            .http
            .patch(url)
            .json(&RenameExtensionRepoRequest {
                new_name: new_name.to_string(),
            })
            .send()
            .await?;
        Self::parse_response(resp).await
    }

    pub async fn delete_extension_repo(
        &self,
        name: &str,
    ) -> Result<serde_json::Value, ClientError> {
        let url = format!(
            "{}/api/v1/cluster/extensions/repositories/{}",
            self.base_url, name
        );
        let resp = self.http.delete(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn import_repo_collection(
        &self,
        req: &ImportRepoCollectionRequest,
    ) -> Result<Vec<ExtensionRepoEntry>, ClientError> {
        let url = format!(
            "{}/api/v1/cluster/extensions/repositories/import-collection",
            self.base_url
        );
        let resp = self.http.post(url).json(req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn upsert_cluster_interceptor(
        &self,
        req: &UpsertClusterInterceptorRequest,
    ) -> Result<serde_json::Value, ClientError> {
        let url = format!("{}/api/v1/cluster/interceptors", self.base_url);
        let resp = self.http.post(url).json(req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn delete_cluster_interceptor(
        &self,
        id: &str,
    ) -> Result<serde_json::Value, ClientError> {
        let url = format!("{}/api/v1/cluster/interceptors/{}", self.base_url, id);
        let resp = self.http.delete(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn get_session_context(
        &self,
        session_id: &SessionId,
    ) -> Result<SessionContextResponse, ClientError> {
        self.get_session_context_with_options(session_id, ContentFetchMode::Full, true)
            .await
    }

    pub async fn get_session_context_with_options(
        &self,
        session_id: &SessionId,
        mode: ContentFetchMode,
        include_batches: bool,
    ) -> Result<SessionContextResponse, ClientError> {
        let mode_str = match mode {
            ContentFetchMode::Full => "full",
            ContentFetchMode::View => "view",
        };
        let url = format!(
            "{}/api/v1/sessions/{}/context?mode={}&include_batches={}",
            self.base_url, session_id, mode_str, include_batches
        );
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn get_daemon_session_context(
        &self,
        session_id: &SessionId,
    ) -> Result<SessionContextResponse, ClientError> {
        let url = format!(
            "{}/api/v1/daemon/sessions/{}/context?mode=full&include_batches=false",
            self.base_url, session_id
        );
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn query_workspace_session_history(
        &self,
        session_id: &SessionId,
        req: SessionHistoryQueryRequest,
    ) -> Result<SessionHistoryQueryResponse, ClientError> {
        let url = format!(
            "{}/api/v1/sessions/{}/workspace-history",
            self.base_url, session_id
        );
        let resp = self.http.post(url).json(&req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_session_activations(
        &self,
        session_id: &SessionId,
    ) -> Result<Vec<Activation>, ClientError> {
        let url = format!(
            "{}/api/v1/sessions/{}/activations",
            self.base_url, session_id
        );
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn enqueue_session_message(
        &self,
        session_id: &SessionId,
        queue_kind: QueueKind,
        req: EnqueueSessionMessageRequest,
    ) -> Result<EnqueueSessionMessageResponse, ClientError> {
        let url = format!(
            "{}/api/v1/sessions/{}/queues/{}",
            self.base_url,
            session_id,
            queue_kind.as_str()
        );
        let resp = self.http.post(url).json(&req).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn list_session_queues(
        &self,
        session_id: &SessionId,
    ) -> Result<SessionQueuesResponse, ClientError> {
        let url = format!("{}/api/v1/sessions/{}/queues", self.base_url, session_id);
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn withdraw_session_queue_message(
        &self,
        session_id: &SessionId,
        message_id: i64,
    ) -> Result<WithdrawSessionQueueMessageResponse, ClientError> {
        let url = format!(
            "{}/api/v1/sessions/{}/queues/{}",
            self.base_url, session_id, message_id
        );
        let resp = self.http.delete(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn resume_session(
        &self,
        session_id: &SessionId,
    ) -> Result<ResumeSessionResponse, ClientError> {
        let url = format!("{}/api/v1/sessions/{}/resume", self.base_url, session_id);
        let resp = self.http.post(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn get_activation(
        &self,
        activation_id: &ActivationId,
    ) -> Result<Option<Activation>, ClientError> {
        let url = format!("{}/api/v1/activations/{}", self.base_url, activation_id);
        let resp = self.http.get(url).send().await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Self::parse_response(resp).await.map(Some)
    }

    pub async fn patch_activation(
        &self,
        activation_id: &ActivationId,
        patch: PatchActivationRequest,
    ) -> Result<Activation, ClientError> {
        let url = format!("{}/api/v1/activations/{}", self.base_url, activation_id);
        let resp = self.http.patch(url).json(&patch).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn cancel_activation(
        &self,
        activation_id: &ActivationId,
    ) -> Result<Activation, ClientError> {
        self.patch_activation(
            activation_id,
            PatchActivationRequest {
                metadata: None,
                mut_spec: Some(ActivationMutSpecPatch {
                    desired_phase: Some(DesiredActivationPhase::Cancelled),
                    interaction_responses: BTreeMap::new(),
                }),
            },
        )
        .await
    }

    pub async fn respond_permission(
        &self,
        activation_id: &ActivationId,
        request_id: PermissionRequestId,
        decision: PermissionDecision,
    ) -> Result<Activation, ClientError> {
        self.respond_permission_with_path(activation_id, request_id, decision, None)
            .await
    }

    pub async fn respond_permission_with_path(
        &self,
        activation_id: &ActivationId,
        request_id: PermissionRequestId,
        decision: PermissionDecision,
        override_path: Option<std::path::PathBuf>,
    ) -> Result<Activation, ClientError> {
        self.respond_permission_with_options(
            activation_id,
            request_id,
            decision,
            override_path,
            None,
        )
        .await
    }

    pub async fn respond_permission_with_options(
        &self,
        activation_id: &ActivationId,
        request_id: PermissionRequestId,
        decision: PermissionDecision,
        override_path: Option<std::path::PathBuf>,
        message: Option<String>,
    ) -> Result<Activation, ClientError> {
        let mut interaction_responses = BTreeMap::new();
        interaction_responses.insert(
            request_id,
            PermissionResolutionSpec {
                decision,
                override_path,
                message: message
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                responded_at: Utc::now(),
            },
        );
        self.patch_activation(
            activation_id,
            PatchActivationRequest {
                metadata: None,
                mut_spec: Some(ActivationMutSpecPatch {
                    desired_phase: None,
                    interaction_responses,
                }),
            },
        )
        .await
    }

    pub async fn read_events(
        &self,
        session_id: Option<&SessionId>,
        after_rv: u64,
    ) -> Result<Vec<SessionEventEnvelope>, ClientError> {
        self.read_events_with_mode(session_id, after_rv, ContentFetchMode::Full)
            .await
    }

    pub async fn read_events_with_mode(
        &self,
        session_id: Option<&SessionId>,
        after_rv: u64,
        mode: ContentFetchMode,
    ) -> Result<Vec<SessionEventEnvelope>, ClientError> {
        let mode_str = match mode {
            ContentFetchMode::Full => "full",
            ContentFetchMode::View => "view",
        };
        let mut url = format!(
            "{}/api/v1/events?after_rv={}&mode={}",
            self.base_url, after_rv, mode_str
        );
        if let Some(sess_id) = session_id {
            url.push_str(&format!("&session_id={sess_id}"));
        }
        let resp = self.http.get(url).send().await?;
        Self::parse_response(resp).await
    }

    pub async fn watch_events(
        &self,
        session_id: Option<&SessionId>,
        after_rv: u64,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<SessionEventEnvelope, ClientError>> + Send>>,
        ClientError,
    > {
        self.watch_events_with_mode(session_id, after_rv, ContentFetchMode::Full)
            .await
    }

    pub async fn watch_events_with_mode(
        &self,
        session_id: Option<&SessionId>,
        after_rv: u64,
        mode: ContentFetchMode,
    ) -> Result<
        Pin<Box<dyn Stream<Item = Result<SessionEventEnvelope, ClientError>> + Send>>,
        ClientError,
    > {
        let mode_str = match mode {
            ContentFetchMode::Full => "full",
            ContentFetchMode::View => "view",
        };
        let mut url = format!(
            "{}/api/v1/watch?after_rv={}&mode={}",
            self.base_url, after_rv, mode_str
        );
        if let Some(sess_id) = session_id {
            url.push_str(&format!("&session_id={sess_id}"));
        }
        let resp = self.http.get(url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(ClientError::Api {
                status: status.as_u16(),
                message: text,
            });
        }

        let byte_stream = resp.bytes_stream().eventsource();
        let mapped = byte_stream.filter_map(|item| async move {
            match item {
                Ok(ev) => {
                    if ev.data.trim().is_empty() {
                        None
                    } else {
                        Some(
                            serde_json::from_str::<SessionEventEnvelope>(&ev.data)
                                .map_err(ClientError::Json),
                        )
                    }
                }
                Err(e) => Some(Err(ClientError::Tunnel(format!("sse stream error: {e}")))),
            }
        });

        Ok(Box::pin(mapped))
    }

    pub async fn node_extension_call(
        &self,
        node_id: &NodeId,
        request: &NodeExtensionCallRequest,
    ) -> Result<NodeExtensionCallResponse, ClientError> {
        let resp = self
            .http
            .post(format!(
                "{}/api/v1/nodes/{}/extensions/call",
                self.base_url,
                node_id.as_str()
            ))
            .json(request)
            .send()
            .await?;
        Self::parse_response(resp).await
    }

    pub async fn list_session_processes(
        &self,
        session_id: &SessionId,
    ) -> Result<ListSessionProcessesResponse, ClientError> {
        let resp = self
            .http
            .get(format!(
                "{}/api/v1/sessions/{}/processes",
                self.base_url,
                session_id.as_str()
            ))
            .send()
            .await?;
        Self::parse_response(resp).await
    }

    pub async fn stop_session_process(
        &self,
        session_id: &SessionId,
        process_id: &str,
    ) -> Result<StopSessionProcessResponse, ClientError> {
        let resp = self
            .http
            .post(format!(
                "{}/api/v1/sessions/{}/processes/{}/stop",
                self.base_url,
                session_id.as_str(),
                process_id
            ))
            .send()
            .await?;
        Self::parse_response(resp).await
    }
}

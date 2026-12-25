use super::{DaemonTunnelHandle, NodeRegistrationReply, PreparedSingleCall};
use crate::ClientError;
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use tokio::sync::oneshot;
use uuid::Uuid;

impl DaemonTunnelHandle {
    #[allow(clippy::too_many_arguments)]
    pub async fn register_node(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        supported_models: Vec<String>,
        default_model: Option<String>,
        installed_extensions: Vec<NodeExtensionStatus>,
        max_concurrent_runners: u32,
    ) -> Result<(u64, ResourceVersion), ClientError> {
        let mut default_dirs = vec!["/tmp".to_string()];
        let sys_tmp = std::env::temp_dir().to_string_lossy().to_string();
        if !default_dirs.contains(&sys_tmp) {
            default_dirs.push(sys_tmp);
        }
        self.register_node_with_workspace_dirs(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            installed_extensions,
            default_dirs,
            max_concurrent_runners,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_workspace_dirs(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        supported_models: Vec<String>,
        default_model: Option<String>,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
    ) -> Result<(u64, ResourceVersion), ClientError> {
        self.register_node_with_seed(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            None,
            PermissionPolicyLayer::default(),
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
        )
        .await
        .map(|(ttl, rv, _)| (ttl, rv))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_seed(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        supported_models: Vec<String>,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
    ) -> Result<(u64, ResourceVersion, NodeSpec), ClientError> {
        self.register_node_with_running_activations(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            default_system_prompt,
            default_permissions,
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_running_activations(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        local_models: Vec<String>,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(u64, ResourceVersion, NodeSpec), ClientError> {
        self.register_node_with_models_and_running_activations(
            node_id,
            hostname,
            os,
            arch,
            labels,
            local_models,
            true,
            default_model,
            default_system_prompt,
            default_permissions,
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            running_activation_ids,
        )
        .await
        .map(|(ttl, rv, spec, _)| (ttl, rv, spec))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_models_and_running_activations(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        local_models: Vec<String>,
        use_cluster_models: bool,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(u64, ResourceVersion, NodeSpec, Option<String>), ClientError> {
        self.register_node_with_models_taints_and_running_activations(
            node_id,
            hostname,
            os,
            arch,
            labels,
            Vec::new(),
            local_models,
            use_cluster_models,
            default_model,
            default_system_prompt,
            default_permissions,
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            running_activation_ids,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_models_taints_and_running_activations(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        taints: Vec<Taint>,
        local_models: Vec<String>,
        use_cluster_models: bool,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(u64, ResourceVersion, NodeSpec, Option<String>), ClientError> {
        let reply = self
            .register_node_full(
                node_id,
                hostname,
                os,
                arch,
                labels,
                taints,
                local_models,
                use_cluster_models,
                default_model,
                default_system_prompt,
                default_permissions,
                installed_extensions,
                allowed_workspace_dirs,
                max_concurrent_runners,
                running_activation_ids,
            )
            .await?;
        Ok((
            reply.lease_ttl_ms,
            reply.resource_version,
            reply.node_spec,
            reply.cluster_default_model,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_full(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        taints: Vec<Taint>,
        local_models: Vec<String>,
        use_cluster_models: bool,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<NodeRegistrationReply, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::RegisterNode {
                request_id,
                node_id,
                hostname,
                os,
                arch,
                labels,
                taints,
                local_models,
                use_cluster_models,
                default_model,
                default_system_prompt,
                default_permissions,
                installed_extensions,
                allowed_workspace_dirs,
                max_concurrent_runners,
                running_activation_ids,
            })
            .await?;

        match resp {
            ServerToDaemonMessage::Registered {
                lease_ttl_ms,
                resource_version,
                node_spec,
                cluster_default_model,
                extension_revision,
                effective_interceptors,
                cluster_artifacts,
                ..
            } => Ok(NodeRegistrationReply {
                lease_ttl_ms,
                resource_version,
                node_spec,
                cluster_default_model,
                extension_revision,
                effective_interceptors,
                cluster_artifacts,
            }),
            ServerToDaemonMessage::Ack {
                ok: false, error, ..
            } => Err(ClientError::Tunnel(
                error.unwrap_or_else(|| "register node failed".into()),
            )),
            other => Err(ClientError::Tunnel(format!(
                "unexpected register response: {other:?}"
            ))),
        }
    }

    pub async fn resolve_model_provider(
        &self,
        model: Option<String>,
    ) -> Result<ResolvedModelProvider, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::ResolveModelProvider { request_id, model })
            .await?;
        match resp {
            ServerToDaemonMessage::ModelProviderReply {
                ok: true,
                provider: Some(provider),
                ..
            } => Ok(provider),
            ServerToDaemonMessage::ModelProviderReply {
                ok: false, error, ..
            } => Err(ClientError::Tunnel(
                error.unwrap_or_else(|| "resolve model provider failed".into()),
            )),
            other => Err(ClientError::Tunnel(format!(
                "unexpected resolve model provider reply: {other:?}"
            ))),
        }
    }

    pub async fn heartbeat(
        &self,
        node_id: NodeId,
        active_runners: u32,
    ) -> Result<ResourceVersion, ClientError> {
        self.heartbeat_with_activations(node_id, active_runners, None)
            .await
    }

    pub async fn heartbeat_with_activations(
        &self,
        node_id: NodeId,
        active_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<ResourceVersion, ClientError> {
        self.heartbeat_with_activations_timeout(
            node_id,
            active_runners,
            running_activation_ids,
            std::time::Duration::from_secs(45),
        )
        .await
    }

    /// Synchronously registers the pending reply waiter and pushes a single-attempt RPC
    /// into the active connection's `out_tx`, without awaiting. Callers can hold an external lock
    /// (such as `active_tasks`) across this synchronous step before `.await`ing `await_single_call`.
    fn enqueue_single_call(
        &self,
        request_id: String,
        msg: DaemonToServerMessage,
    ) -> Result<PreparedSingleCall, ClientError> {
        let (is_disc, out_tx, pending, conn_disc) = {
            let guard = self.inner.lock().expect("tunnel mutex poisoned");
            (
                guard.disconnected.load(Ordering::Acquire),
                guard.out_tx.clone(),
                guard.pending.clone(),
                guard.disconnected.clone(),
            )
        };
        if is_disc {
            return Err(ClientError::Tunnel("tunnel disconnected".into()));
        }
        let (tx, rx) = oneshot::channel();
        pending
            .lock()
            .expect("pending mutex poisoned")
            .insert(request_id.clone(), tx);
        if conn_disc.load(Ordering::Acquire) || out_tx.send(msg).is_err() {
            pending
                .lock()
                .expect("pending mutex poisoned")
                .remove(&request_id);
            return Err(ClientError::Tunnel("tunnel write channel closed".into()));
        }
        Ok((request_id, pending, rx))
    }

    async fn await_single_call(
        prepared: Result<PreparedSingleCall, ClientError>,
        timeout: std::time::Duration,
    ) -> Result<ServerToDaemonMessage, ClientError> {
        let (request_id, pending, rx) = prepared?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(resp)) => Ok(resp),
            Ok(Err(_)) => Err(ClientError::Tunnel(
                "tunnel response channel dropped".into(),
            )),
            Err(_) => {
                pending
                    .lock()
                    .expect("pending mutex poisoned")
                    .remove(&request_id);
                Err(ClientError::Tunnel("tunnel call timed out".into()))
            }
        }
    }

    /// Synchronously enqueues a `Heartbeat` with the given snapshot and returns a future for its reply.
    pub fn start_heartbeat_with_activations_timeout(
        &self,
        node_id: NodeId,
        active_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
        timeout: std::time::Duration,
    ) -> impl std::future::Future<Output = Result<ResourceVersion, ClientError>> + Send {
        self.start_heartbeat_with_extensions_timeout(
            node_id,
            active_runners,
            running_activation_ids,
            None,
            timeout,
        )
    }

    pub fn start_heartbeat_with_extensions_timeout(
        &self,
        node_id: NodeId,
        active_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
        installed_extensions: Option<Vec<NodeExtensionStatus>>,
        timeout: std::time::Duration,
    ) -> impl std::future::Future<Output = Result<ResourceVersion, ClientError>> + Send {
        let request_id = format!("req_{}", Uuid::now_v7());
        let prepared = self.enqueue_single_call(
            request_id.clone(),
            DaemonToServerMessage::Heartbeat {
                request_id,
                node_id,
                active_runners,
                running_activation_ids,
                installed_extensions,
            },
        );
        async move {
            let resp = Self::await_single_call(prepared, timeout).await?;
            Self::expect_ack(resp).map(|(rv, _, _, _)| rv.unwrap_or_default())
        }
    }

    pub async fn heartbeat_with_activations_timeout(
        &self,
        node_id: NodeId,
        active_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
        timeout: std::time::Duration,
    ) -> Result<ResourceVersion, ClientError> {
        self.start_heartbeat_with_activations_timeout(
            node_id,
            active_runners,
            running_activation_ids,
            timeout,
        )
        .await
    }
}

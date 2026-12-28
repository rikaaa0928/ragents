use super::protocol::{BoxedReader, BoxedWriter, WorkerStreamPair, WorkerToParentMessage};
use crate::error::CoreError;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

enum IpcListener {
    #[cfg(unix)]
    Unix {
        listener: tokio::net::UnixListener,
        socket_path: PathBuf,
    },
    Tcp {
        listener: TcpListener,
    },
}

impl IpcListener {
    async fn bind(
        prefer_uds: bool,
        require_uds: bool,
        ipc_dir: Option<&Path>,
    ) -> Result<(Self, String), CoreError> {
        #[cfg(unix)]
        if prefer_uds || require_uds {
            use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
            use std::sync::atomic::{AtomicU64, Ordering};
            static HUB_SEQ: AtomicU64 = AtomicU64::new(1);

            let dir = ipc_dir
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/tmp/ragents-ipc"));
            let mut dir_builder = std::fs::DirBuilder::new();
            dir_builder.recursive(true).mode(0o700);
            match dir_builder.create(&dir) {
                Ok(()) => {
                    let seq = HUB_SEQ.fetch_add(1, Ordering::Relaxed);
                    let sock_path = dir.join(format!("d_{}_{}.sock", std::process::id(), seq));
                    if sock_path.to_string_lossy().len() > 100 {
                        if require_uds {
                            return Err(CoreError::HostError(format!(
                                "uds ipc socket path exceeds 100-byte sun_path safety limit: {}",
                                sock_path.display()
                            )));
                        }
                    } else {
                        let _ = std::fs::remove_file(&sock_path);
                        match tokio::net::UnixListener::bind(&sock_path) {
                            Ok(listener) => {
                                let _ = std::fs::set_permissions(
                                    &sock_path,
                                    std::fs::Permissions::from_mode(0o600),
                                );
                                let addr_str = format!("unix:{}", sock_path.to_string_lossy());
                                return Ok((
                                    Self::Unix {
                                        listener,
                                        socket_path: sock_path,
                                    },
                                    addr_str,
                                ));
                            }
                            Err(e) if require_uds => {
                                return Err(CoreError::HostError(format!(
                                    "failed to bind uds ipc listener '{}': {e}",
                                    sock_path.display()
                                )));
                            }
                            Err(_) => {}
                        }
                    }
                }
                Err(e) if require_uds => {
                    return Err(CoreError::HostError(format!(
                        "failed to create uds ipc directory '{}': {e}",
                        dir.display()
                    )));
                }
                Err(_) => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (prefer_uds, ipc_dir);
            if require_uds {
                return Err(CoreError::HostError(
                    "uds-only subprocess ipc is only supported on Unix platforms".into(),
                ));
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| CoreError::HostError(format!("failed to bind tcp ipc listener: {e}")))?;
        let addr = listener
            .local_addr()
            .map_err(|e| CoreError::HostError(format!("failed to read tcp ipc local_addr: {e}")))?;
        Ok((Self::Tcp { listener }, format!("tcp:{addr}")))
    }

    async fn accept(&self) -> Result<(BoxedReader, BoxedWriter), CoreError> {
        match self {
            #[cfg(unix)]
            Self::Unix { listener, .. } => {
                let (stream, _) = listener
                    .accept()
                    .await
                    .map_err(|e| CoreError::HostError(format!("uds ipc accept error: {e}")))?;
                let (r, w) = tokio::io::split(stream);
                Ok((Box::new(r), Box::new(w)))
            }
            Self::Tcp { listener } => {
                let (stream, _) = listener
                    .accept()
                    .await
                    .map_err(|e| CoreError::HostError(format!("tcp ipc accept error: {e}")))?;
                let (r, w) = tokio::io::split(stream);
                Ok((Box::new(r), Box::new(w)))
            }
        }
    }
}

/// Shared IPC Hub bound once per `SubprocessExecutor` (i.e. once per `agent-daemon`).
/// All worker subprocesses connect to the same UDS (or TCP loopback) endpoint and are
/// demultiplexed to their owning activation task via `Hello { ipc_token }`.
pub(super) struct SharedIpcHub {
    pub(super) ipc_addr: String,
    #[cfg(unix)]
    socket_path: Option<PathBuf>,
    pending_workers: Arc<std::sync::Mutex<HashMap<String, oneshot::Sender<WorkerStreamPair>>>>,
    accept_task: JoinHandle<()>,
}

impl SharedIpcHub {
    pub(super) async fn start(
        prefer_uds: bool,
        require_uds: bool,
        ipc_dir: Option<PathBuf>,
    ) -> Result<Arc<Self>, CoreError> {
        let (listener, ipc_addr) =
            IpcListener::bind(prefer_uds, require_uds, ipc_dir.as_deref()).await?;
        #[cfg(unix)]
        let socket_path = match &listener {
            IpcListener::Unix { socket_path, .. } => Some(socket_path.clone()),
            IpcListener::Tcp { .. } => None,
        };

        let pending_workers: Arc<
            std::sync::Mutex<HashMap<String, oneshot::Sender<WorkerStreamPair>>>,
        > = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let pending_for_loop = pending_workers.clone();

        let accept_task = tokio::spawn(async move {
            loop {
                let (reader, writer) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
                let pending_map = pending_for_loop.clone();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(reader).lines();
                    if let Ok(Some(first_line)) = lines.next_line().await {
                        if let Ok(WorkerToParentMessage::Hello { ipc_token }) =
                            serde_json::from_str::<WorkerToParentMessage>(&first_line)
                        {
                            let maybe_tx = pending_map
                                .lock()
                                .expect("pending_workers mutex poisoned")
                                .remove(&ipc_token);
                            if let Some(tx) = maybe_tx {
                                let _ = tx.send((lines, writer));
                            }
                        }
                    }
                });
            }
        });

        Ok(Arc::new(Self {
            ipc_addr,
            #[cfg(unix)]
            socket_path,
            pending_workers,
            accept_task,
        }))
    }

    pub(super) fn register_token(&self, token: String) -> oneshot::Receiver<WorkerStreamPair> {
        let (tx, rx) = oneshot::channel();
        self.pending_workers
            .lock()
            .expect("pending_workers mutex poisoned")
            .insert(token, tx);
        rx
    }

    pub(super) fn remove_token(&self, token: &str) {
        self.pending_workers
            .lock()
            .expect("pending_workers mutex poisoned")
            .remove(token);
    }
}

impl Drop for SharedIpcHub {
    fn drop(&mut self) {
        self.accept_task.abort();
        #[cfg(unix)]
        if let Some(ref path) = self.socket_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

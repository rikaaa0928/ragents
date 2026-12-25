use clap::{Parser, Subcommand, ValueEnum};
use ragents_apiserver::DEFAULT_LEASE_TTL_MS;
use ragents_protocol::{DesiredSessionPhase, PermissionDecision};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "ragents",
    version,
    about = "Declarative cross-machine AI agent cluster management system"
)]
pub struct Cli {
    /// API server base URL (overrides RAGENTS_SERVER_URL env var)
    #[arg(long, global = true)]
    pub server: Option<String>,

    /// Optional Bearer auth token for API server authentication (overrides RAGENTS_AUTH_TOKEN env var)
    #[arg(long, global = true)]
    pub auth_token: Option<String>,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start embedded api-server + local agent-daemon in a single process (All-in-One mode)
    Up {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: String,
        #[arg(long, default_value = ".ragents/control.sqlite3")]
        db: PathBuf,
        #[arg(long, default_value = "node_local")]
        node_id: String,
        #[arg(long)]
        apiserver_config: Option<PathBuf>,
        #[arg(long)]
        daemon_config: Option<PathBuf>,
        /// Optional working directory for Pinned one-shot run
        #[arg(long)]
        workdir: Option<PathBuf>,
        /// Optional one-shot prompt to run immediately after starting `up`
        #[arg(long)]
        prompt: Option<String>,
        #[arg(long)]
        model: Option<String>,
        /// Override automatic `/v1/models` discovery on the local daemon (default: true)
        #[arg(long)]
        auto_discover_models: Option<bool>,
        /// Comma-separated allowed parent directories for session `workspace_path` (e.g. `/a/b/c,/a/b/d`, `/tmp` is always included)
        #[arg(long)]
        allowed_workspace_dirs: Option<String>,
    },
    /// Run standalone control-plane api-server
    Apiserver {
        #[arg(long, default_value = "0.0.0.0:8080")]
        bind: String,
        #[arg(long, default_value = ".ragents/control.sqlite3")]
        db: PathBuf,
        #[arg(long, default_value_t = DEFAULT_LEASE_TTL_MS)]
        lease_ttl_ms: u64,
        /// Optional path to api-server TOML config (overrides RAGENTS_APISERVER_CONFIG)
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Run standalone node agent-daemon (kubelet)
    Daemon {
        #[arg(long)]
        config: Option<PathBuf>,
        /// Override node_id from daemon config (defaults to config's node_id, or 'node_local' if no config is loaded)
        #[arg(long)]
        node_id: Option<String>,
        /// Override automatic `/v1/models` discovery on the daemon (default: true)
        #[arg(long)]
        auto_discover_models: Option<bool>,
        /// Comma-separated allowed parent directories for session `workspace_path` (e.g. `/a/b/c,/a/b/d`, `/tmp` is always included)
        #[arg(long)]
        allowed_workspace_dirs: Option<String>,
        /// Additional node labels (`key=value`, repeatable)
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Additional node taints (`key[=value][:no_schedule|prefer_no_schedule|no_execute]`, repeatable)
        #[arg(long = "taint")]
        taints: Vec<String>,
    },
    /// Manage main-daemon-supervised process-only parallel daemon profiles
    Parallel {
        #[command(subcommand)]
        cmd: ParallelSubcommand,
    },
    /// Inspect cluster nodes and their supported models
    Node {
        #[command(subcommand)]
        cmd: NodeSubcommand,
    },
    /// Inspect or refresh cluster models managed by api-server
    Model {
        #[command(subcommand)]
        cmd: ModelSubcommand,
    },
    /// Declarative extension and repository management (pip/npm-style)
    Ext {
        #[command(subcommand)]
        cmd: ExtSubcommand,
    },
    /// Declarative session management (Pinned & Floating modes, lineage fork)
    Session {
        #[command(subcommand)]
        cmd: SessionSubcommand,
    },
    /// Submit a declarative user prompt activation and watch progress
    Run {
        /// Existing session ID (if omitted, creates a new session automatically)
        #[arg(long)]
        session: Option<String>,
        /// Target node ID (required together with --workdir for Pinned mode)
        #[arg(long)]
        node: Option<String>,
        /// Target workspace directory path on the node (required together with --node for Pinned mode)
        #[arg(long)]
        workdir: Option<PathBuf>,
        /// Explicitly mark session as Floating (no node/workdir binding)
        #[arg(long, default_value_t = false)]
        floating: bool,
        /// Floating node selector label filter (`key=value`, repeatable)
        #[arg(long = "node-selector")]
        node_selectors: Vec<String>,
        /// Session toleration for tainted nodes (`key[=value][:effect]`, `key:exists`, or `*`, repeatable)
        #[arg(long = "toleration")]
        tolerations: Vec<String>,
        /// Session label (`key=value`, repeatable)
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Non-interactive guard: convert any Ask permission result directly into Deny
        #[arg(long, default_value_t = false)]
        deny_on_ask: bool,
        /// Model name (must be in target node's supported_models)
        #[arg(long)]
        model: Option<String>,
        /// System prompt override
        #[arg(long)]
        system_prompt: Option<String>,
        /// Session extension overrides in `<id>[=on|off][#{json_config}]` format
        #[arg(long = "extension")]
        extensions: Vec<String>,
        /// Local hot-debug extensions in `<name>=<dir>` format (Pinned sessions only)
        #[arg(long = "dev-extension")]
        dev_extensions: Vec<String>,
        /// Wait and stream events until activation finishes
        #[arg(long, default_value_t = true)]
        wait: bool,
        /// User prompt text
        prompt: String,
    },
    /// Push one or more real-time message blocks into a session's in-turn Realtime Queue
    Steer {
        session_id: String,
        /// One or more text blocks to enqueue into the session's Realtime Queue
        #[arg(required = true)]
        messages: Vec<String>,
    },
    /// Declaratively cancel an active or queued activation (`desired_phase = Cancelled`)
    Cancel { activation_id: String },
    /// Declaratively respond to a permission request on an activation
    Approve {
        activation_id: String,
        request_id: String,
        #[arg(long, value_enum, default_value_t = CliPermissionDecision::AllowOnce)]
        decision: CliPermissionDecision,
        /// Optional custom directory/file path to approve instead of the suggested directory
        #[arg(long)]
        path: Option<PathBuf>,
        /// Optional suggestion or question attached when responding (typically when denying)
        #[arg(long, short = 'm')]
        message: Option<String>,
    },
    /// Watch real-time cluster or session events via SSE
    Watch {
        #[arg(long)]
        session: Option<String>,
        #[arg(long, default_value_t = 0)]
        after_rv: u64,
    },
    /// Internal subprocess worker entrypoint for SubprocessExecutor (single-binary re-exec)
    #[command(hide = true, name = "internal-core-worker")]
    InternalCoreWorker {
        #[arg(long)]
        ipc_addr: String,
        #[arg(long)]
        ipc_token: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum NodeSubcommand {
    List,
    Get {
        node_id: String,
    },
    #[command(alias = "rm", alias = "remove")]
    Delete {
        node_id: String,
    },
    /// Update control-plane taints on a node
    Taint {
        node_id: String,
        /// Taints in `key[=value][:no_schedule|prefer_no_schedule|no_execute]` format
        #[arg(value_name = "TAINT")]
        taints: Vec<String>,
        /// Replace all existing control-plane taints instead of merging by key+effect
        #[arg(long, default_value_t = false)]
        replace: bool,
        /// Clear all control-plane taints
        #[arg(long, default_value_t = false)]
        clear: bool,
        /// Remove control-plane taints matching a key (repeatable)
        #[arg(long = "remove")]
        remove_keys: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ParallelSubcommand {
    /// Scaffold a new isolated parallel daemon profile under a trusted root
    Init {
        profile: String,
        /// Parent directory for parallel profiles (defaults to main config's first trusted root or ~/.config/ragents-daemon)
        #[arg(long)]
        root: Option<PathBuf>,
        /// Explicit node_id for the parallel profile (defaults to `<main_node_id>-<profile>` or `parallel-<profile>`)
        #[arg(long)]
        node_id: Option<String>,
        /// Initial taint(s) (`key[=value][:effect]`, defaults to `ragents.io/parallel=<profile>:no_schedule`)
        #[arg(long = "taint")]
        taints: Vec<String>,
        /// Additional allowed workspace directories for this profile
        #[arg(long = "workdir")]
        workdirs: Vec<PathBuf>,
        /// Node labels (`key=value`, repeatable)
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Optional default model name
        #[arg(long)]
        model: Option<String>,
        /// Optional main daemon config path used for inheriting server_url / trusted_roots
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// List discovered parallel profiles and their live supervisor status
    List {
        #[arg(long)]
        socket: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Show detailed status from the main daemon's parallel supervisor
    Status {
        #[arg(long)]
        socket: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Ask the main daemon's parallel supervisor to start a trusted parallel profile
    Start {
        profile: String,
        #[arg(long)]
        socket: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Ask the main daemon's parallel supervisor to stop a running parallel profile
    Stop {
        profile: String,
        #[arg(long)]
        socket: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// View the log file of a parallel profile
    Logs {
        profile: String,
        #[arg(long, default_value_t = 100)]
        tail: usize,
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ExtSubcommand {
    /// Manage cluster extension repositories
    Repo {
        #[command(subcommand)]
        cmd: ExtRepoSubcommand,
    },
    /// Search available extensions across configured repositories
    Search {
        #[arg(default_value = "")]
        query: String,
        #[arg(long)]
        repo: Option<String>,
    },
    /// Inspect package versions, defaults, and permissions_hint from static registry
    Info { id: String },
    /// Install (resolve & pin) an extension into the cluster catalog
    Install {
        id: String,
        #[arg(long)]
        version: Option<String>,
        #[arg(long)]
        wasm_url: Option<String>,
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        config: Option<String>,
        #[arg(long = "allow-dir")]
        allowed_dirs: Vec<String>,
        #[arg(long = "filter-env")]
        filter_env: Vec<String>,
        #[arg(long, default_value_t = false)]
        disabled: bool,
    },
    /// Scaffold a new extension crate (`Cargo.toml`, `ragent-ext.toml`, `wit/`, `src/lib.rs`)
    #[command(visible_alias = "add")]
    New {
        /// Extension name (`[a-z0-9][a-z0-9_-]*`)
        name: String,
        /// Extensions repository root directory (defaults to current dir)
        #[arg(long, default_value = ".")]
        dir: PathBuf,
        /// Extension kind: `session_wasm` or `daemon_interceptor`
        #[arg(long, default_value = "session_wasm")]
        kind: String,
        /// Initial SemVer version
        #[arg(long, default_value = "0.1.0")]
        version: String,
        /// Short package description
        #[arg(long, default_value = "")]
        description: String,
    },
    /// Compile extension crate(s) to wasm32-wasip2 and emit 4-layer static registry artifacts
    Build {
        /// Extensions repository root containing `ragents-repo.toml`
        #[arg(long, default_value = ".")]
        extensions_root: PathBuf,
        /// Output directory for generated static registry (`index.json`, `packages/`, `blobs/`, `collection.toml`)
        #[arg(long, default_value = "dist-registry")]
        out_dir: PathBuf,
        /// Optional public base URL for `collection.toml` (and `wasm_url` when `--absolute-urls`)
        #[arg(long, default_value = "")]
        base_url: String,
        /// Emit absolute `{base_url}/blobs/...` URLs instead of relative `blobs/...` URLs
        #[arg(long, default_value_t = false)]
        absolute_urls: bool,
        /// External base URL hosting `.wasm` assets (e.g. GitHub Release download URL); skips copying blobs to `out_dir`
        #[arg(long)]
        wasm_base_url: Option<String>,
        /// Optional directory to stage `<name>-<version>.wasm` and `.sha256` files for Release upload
        #[arg(long)]
        artifacts_dir: Option<PathBuf>,
        /// Only stage `.wasm` and `.sha256` into `--artifacts-dir` without emitting registry metadata
        #[arg(long, default_value_t = false)]
        stage_only: bool,
        /// Force copying `.wasm`/`.sha256` into `<out_dir>/blobs` even when `--wasm-base-url` is set
        #[arg(long, default_value_t = false)]
        copy_blobs: bool,
        /// Remove files in `<out_dir>/blobs` not referenced by any package version in `<out_dir>/packages/*.json`
        #[arg(long, default_value_t = false)]
        prune_unreferenced_blobs: bool,
        /// Build/publish only the named extension subdirectory
        #[arg(long)]
        only: Option<String>,
        /// Optional SemVer override
        #[arg(long)]
        version_override: Option<String>,
        /// Skip running `cargo build --target wasm32-wasip2 --release` (package prebuilt wasm files)
        #[arg(long, default_value_t = false)]
        skip_cargo: bool,
    },
    /// Upgrade installed cluster extensions (Go-style SemVer compatibility by default)
    Upgrade {
        id: Option<String>,
        #[arg(long)]
        allow_major: Option<u64>,
        #[arg(long, default_value_t = false)]
        to_latest: bool,
    },
    /// List installed cluster extensions, interceptors, and node sync status
    List,
    /// Uninstall an extension from the cluster catalog
    #[command(alias = "uninstall", alias = "rm")]
    Remove { id: String },
    /// Enable an installed cluster extension
    Enable { id: String },
    /// Disable an installed cluster extension
    Disable { id: String },
    /// Update cluster extension JSON config via RFC 7396 Merge Patch
    Config { id: String, json_patch: String },
    /// Manage node-level extension overrides or local hot-debug extensions
    Dev {
        #[arg(long)]
        node: Option<String>,
        #[arg(long)]
        session: Option<String>,
        /// `<name>=<dir>` specs (can be repeated)
        specs: Vec<String>,
        #[arg(long, default_value_t = false)]
        clear: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ExtRepoSubcommand {
    /// Initialize a new extension repository (`ragents-repo.toml`)
    Init {
        /// Target repository directory (created if missing)
        #[arg(default_value = ".")]
        dir: PathBuf,
        /// Repository name (`[a-z0-9][a-z0-9_-]*`, cannot be `local`)
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "")]
        description: String,
        #[arg(long)]
        homepage: Option<String>,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    Add {
        name: String,
        index_url: String,
        #[arg(long, default_value_t = false)]
        disabled: bool,
        /// Optional allowlist patterns of extension package names (repeatable, supports `*` and `?`)
        #[arg(long = "allow")]
        allow: Vec<String>,
        /// Optional blocklist patterns of extension package names (repeatable, takes precedence over `--allow`)
        #[arg(long = "deny")]
        deny: Vec<String>,
    },
    List,
    Rename {
        old_name: String,
        new_name: String,
    },
    #[command(alias = "rm")]
    Remove {
        name: String,
    },
    ImportCollection {
        source: String,
        #[arg(long, default_value_t = false)]
        replace: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ModelSubcommand {
    List,
    Refresh,
}

#[derive(Debug, Subcommand)]
pub enum SessionSubcommand {
    Create {
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        node: Option<String>,
        #[arg(long)]
        workdir: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        floating: bool,
        #[arg(long = "node-selector")]
        node_selectors: Vec<String>,
        #[arg(long = "toleration")]
        tolerations: Vec<String>,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long, default_value_t = false)]
        deny_on_ask: bool,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        system_prompt: Option<String>,
        /// Session extension overrides in `<id>[=on|off][#{json_config}]` format
        #[arg(long = "extension")]
        extensions: Vec<String>,
        /// Local hot-debug extensions in `<name>=<dir>` format (Pinned sessions only)
        #[arg(long = "dev-extension")]
        dev_extensions: Vec<String>,
        /// Inherit context slice in `session_id:from..through` format
        #[arg(long = "source")]
        sources: Vec<String>,
        /// Optional initial user prompt
        #[arg(long)]
        prompt: Option<String>,
        #[arg(long, default_value_t = true)]
        wait: bool,
    },
    List,
    Get {
        session_id: String,
    },
    Context {
        session_id: String,
    },
    Patch {
        session_id: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        system_prompt: Option<String>,
        #[arg(long, value_enum)]
        phase: Option<CliDesiredSessionPhase>,
        #[arg(long = "toleration")]
        tolerations: Vec<String>,
        #[arg(long, default_value_t = false)]
        clear_tolerations: bool,
        #[arg(long)]
        deny_on_ask: Option<bool>,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliPermissionDecision {
    Deny,
    AllowOnce,
    AllowActivation,
    AllowSession,
    #[value(alias = "allow-project")]
    AllowWorkspace,
    #[value(alias = "allow-always")]
    AllowNode,
}

impl From<CliPermissionDecision> for PermissionDecision {
    fn from(value: CliPermissionDecision) -> Self {
        match value {
            CliPermissionDecision::Deny => PermissionDecision::Deny,
            CliPermissionDecision::AllowOnce => PermissionDecision::AllowOnce,
            CliPermissionDecision::AllowActivation => PermissionDecision::AllowActivation,
            CliPermissionDecision::AllowSession => PermissionDecision::AllowSession,
            CliPermissionDecision::AllowWorkspace => PermissionDecision::AllowWorkspace,
            CliPermissionDecision::AllowNode => PermissionDecision::AllowNode,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliDesiredSessionPhase {
    Open,
    Closed,
    Archived,
}

impl From<CliDesiredSessionPhase> for DesiredSessionPhase {
    fn from(value: CliDesiredSessionPhase) -> Self {
        match value {
            CliDesiredSessionPhase::Open => DesiredSessionPhase::Open,
            CliDesiredSessionPhase::Closed => DesiredSessionPhase::Closed,
            CliDesiredSessionPhase::Archived => DesiredSessionPhase::Archived,
        }
    }
}

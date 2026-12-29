use clap::Subcommand;
use std::path::PathBuf;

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
        #[arg(long, conflicts_with = "disabled", default_value_t = false)]
        enabled: bool,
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
    /// Manage node-level local hot-debug extensions (`local:<name>`)
    Dev {
        #[arg(long)]
        node: String,
        /// `<name>=<dir>` specs (can be repeated)
        specs: Vec<String>,
        #[arg(long, default_value_t = false)]
        clear: bool,
    },
    /// Reset cluster `mut_spec` extensions/repositories/interceptors back to `apiserver.toml` `spec`
    Reset {
        #[arg(long, default_value_t = false)]
        extensions: bool,
        #[arg(long, default_value_t = false)]
        repositories: bool,
        #[arg(long, default_value_t = false)]
        interceptors: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum ClusterSubcommand {
    /// Fetch the full 4-segment Cluster resource
    Get,
    /// Patch Cluster `metadata` or `mut_spec`
    Patch {
        #[arg(long)]
        system_prompt: Option<String>,
        #[arg(long, default_value_t = false)]
        reset_system_prompt: bool,
        #[arg(long)]
        default_model: Option<String>,
        #[arg(long, default_value_t = false)]
        reset_default_model: bool,
        #[arg(long)]
        auto_discover_models: Option<bool>,
        #[arg(long, default_value_t = false)]
        reset_auto_discover_models: bool,
        /// Optional JSON object mapping model_id -> ClusterModelMutSpec
        #[arg(long)]
        models_json: Option<String>,
        #[arg(long, default_value_t = false)]
        reset_models: bool,
        #[arg(long, default_value_t = false)]
        reset_repositories: bool,
        #[arg(long, default_value_t = false)]
        reset_extensions: bool,
        #[arg(long, default_value_t = false)]
        reset_interceptors: bool,
        /// Replace `metadata.labels` (`key=value`, repeatable)
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Replace `metadata.annotations` (`key=value`, repeatable)
        #[arg(long = "annotation")]
        annotations: Vec<String>,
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

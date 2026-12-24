#!/usr/bin/env bash
set -euo pipefail

# Generic launcher that downloads the latest (or specified) ragents GitHub Release
# (CLI + core worker binaries and all built-in WASM extensions), verifies SHA-256
# checksums, generates a full-extension configuration, and runs `ragents up` either
# directly on the host or inside a Docker/Podman container.

DEFAULT_REPO="rikaaa0928/ragents"
DEFAULT_VERSION="latest"
DEFAULT_BIND="127.0.0.1:8080"
DEFAULT_IMAGE_BASE="debian:bookworm-slim"
DEFAULT_PREPARED_IMAGE="ragents-full-runtime:bookworm-1"
DEFAULT_CONTAINER_NAME="ragents-full"
DEFAULT_COMPACTION_TRIGGER=510000
DEFAULT_COMPACTION_KEEP=64000
DEFAULT_SHELL_TIMEOUT=600
DEFAULT_PERMISSION_MODE="allow"

RUNTIME_EXTENSIONS=(
  "shell"
  "file_editor"
  "image_viewer"
  "agents_md"
  "skills"
  "compaction"
  "session_history"
  "permissions"
)

ALL_RELEASE_WASMS=(
  "ragent_shell_extension.wasm"
  "ragent_file_editor_extension.wasm"
  "ragent_image_viewer_extension.wasm"
  "ragent_agents_md_extension.wasm"
  "ragent_skills_extension.wasm"
  "ragent_compaction_extension.wasm"
  "ragent_session_history_extension.wasm"
  "ragent_permissions_extension.wasm"
  "ragent_authn_extension.wasm"
)

log_info() {
  printf '[up-full] %s\n' "$*" >&2
}

log_warn() {
  printf '[up-full][warn] %s\n' "$*" >&2
}

die() {
  printf '[up-full][error] %s\n' "$*" >&2
  exit 1
}

usage() {
  local self_name
  self_name=$(basename -- "${0:-up-full.sh}")
  if [ "$self_name" = "bash" ] || [ "$self_name" = "sh" ] || [ -z "$self_name" ]; then
    self_name="up-full.sh"
  fi
  cat <<EOF
Usage: $self_name [OPTIONS]

Download a ragents GitHub Release (binaries + all WASM extensions), verify SHA-256
checksums, generate a full-extension configuration, and start \`ragents up\` natively
or inside a Linux container.

Release & Cache Options:
  --version <tag>                 Release tag or "latest" (env: RAGENTS_VERSION, default: latest)
  --repo <owner/repo>             GitHub repository (env: RAGENTS_GITHUB_REPO, default: $DEFAULT_REPO)
  --data-dir <dir>                Cache/config/DB root directory
                                  (env: RAGENTS_DATA_DIR, default: \${XDG_DATA_HOME:-\$HOME/.local/share}/ragents-full)
  --force-download                Re-download and re-verify release assets even if cached
  --download-only                 Download, verify, and generate configs, then exit without starting
  --print-config                  Print generated config paths and contents (secrets stay in env vars)

LLM Provider & Cluster Options:
  --base-url <url[,url2]>         OpenResponses /v1 base URL(s) (env: RAGENTS_BASE_URL)
  --api-key <key>                 Model API key (env: RAGENTS_API_KEY; never written to disk)
  --api-key-env <ENV_NAME>        Env var name holding API key (default: RAGENTS_API_KEY)
  --model <name>                  Default model name (env: RAGENTS_MODEL)
  --provider-name <name>          Provider label in apiserver.toml (default: default)
  --extra-header <Key=Value>      Extra HTTP header for model requests (repeatable)
  --temperature <float>           Default temperature for provider/model
  --max-output-tokens <int>       Default max_output_tokens for provider/model
  --auto-discover-models <bool>   Query /v1/models on startup: true|false (default: true)
  --auth-token <token>            Bearer auth token for apiserver/daemon (env: RAGENTS_AUTH_TOKEN)
  --system-prompt <text>          Cluster-wide system prompt (env: RAGENTS_SYSTEM_PROMPT)

Server, Node & Extension Options:
  --bind <host:port|port>         Listen address (default: $DEFAULT_BIND)
  --db <path>                     SQLite database path (native mode; container uses <data-dir>/data)
  --node-id <id>                  Node ID (default: node-local, or node-container in --container)
  --max-runners <int>             max_concurrent_runners in daemon.toml (default: 4)
  --max-turns <int>               Optional max_turns limit in daemon.toml
  --workdir <dir>                 Working directory for one-shot --prompt / Pinned sessions
                                  (mounted to /workspace in --container mode)
  --prompt <text>                 Execute a single one-shot prompt via \`ragents up --prompt\` and exit
  --allowed-workspace-dirs <csv>  Comma-separated allowed workspace parent dirs
  --skills-dir <dir>              Additional skills root directory (repeatable; mounted ro in container)
  --include-global-skills <bool>  Scan \$HOME/.agents/skills: true|false
                                  (default: true native, false container unless --mount-global-skills)
  --compaction-trigger <tokens>   compaction trigger_tokens (default: $DEFAULT_COMPACTION_TRIGGER)
  --compaction-keep <tokens>      compaction keep_recent_tokens (default: $DEFAULT_COMPACTION_KEEP)
  --shell-timeout <secs>          shell default_timeout_seconds (default: $DEFAULT_SHELL_TIMEOUT)
  --apiserver-config <path>       Use an existing apiserver.toml instead of auto-generating
  --daemon-config <path>          Use an existing daemon.toml instead of auto-generating

Permission Options (default: unrestricted / allow):
  --permission-mode <mode>        Preset: allow (unrestricted, default) | ask | strict
                                  (aliases: unrestricted, permissive -> allow; env: RAGENTS_PERMISSION_MODE)
  --file-read-default <dec>       Default for file_read: allow | ask | deny
  --file-write-default <dec>      Default for file_write: allow | ask | deny
  --command-work-dir-default <d>  Default for command_work_dir: allow | ask | deny
  --http-hosts-default <dec>      Default for http_hosts: allow | ask | deny
  --allow-read <path[,path2]>     Add file_read.allow path(s) (repeatable)
  --deny-read <path[,path2]>      Add file_read.deny path(s) (repeatable)
  --allow-write <path[,path2]>    Add file_write.allow path(s) (repeatable)
  --deny-write <path[,path2]>     Add file_write.deny path(s) (repeatable)
  --allow-work-dir <path[,path2]> Add command_work_dir.allow path(s) (repeatable)
  --deny-work-dir <path[,path2]>  Add command_work_dir.deny path(s) (repeatable)
  --allow-http <host[,host2]>     Add http_hosts.allow host rule(s) (repeatable; e.g. *.example.com)
  --deny-http <host[,host2]>      Add http_hosts.deny host rule(s) (repeatable)

Container Mode Options:
  --container                     Run inside a Docker/Podman container
  --container-runtime <mode>      auto|docker|podman (default: auto)
  --container-platform <plat>     linux/amd64|linux/arm64 (default: auto-detected)
  --container-image <image>       Base or custom container image (default: auto-prepared Debian image)
  --no-container-prep             Run --container-image directly without installing runtime tools
  --container-name <name>         Container name (default: $DEFAULT_CONTAINER_NAME)
  --container-port <port>         Container listen port (default: port from --bind, or 8080)
  --container-network <net>       Optional container --network (e.g. host)
  --container-sandbox-caps <bool> Add SYS_ADMIN + unconfined seccomp/apparmor for bwrap (default: true)
  --mount <host:ctr[:opts]>       Extra bind mount for container mode (repeatable)
  --mount-global-skills           Bind-mount \$HOME/.agents/skills read-only into container if present
  -d, --detach                    Run container in background (detached) mode

  -h, --help                      Show this help message and exit

Examples:
  # Native host run with OpenResponses provider
  $self_name \\
    --base-url https://api.openai.com/v1 \\
    --api-key "\$OPENAI_API_KEY" \\
    --model gpt-4.1

  # Native one-shot run inside current project directory
  $self_name \\
    --base-url https://api.openai.com/v1 \\
    --api-key "\$OPENAI_API_KEY" \\
    --model gpt-4.1 \\
    --workdir "\$PWD" \\
    --prompt "Summarize this repository structure"

  # Containerized run (pulls Linux musl release + all WASM extensions automatically)
  $self_name --container \\
    --base-url https://api.openai.com/v1 \\
    --api-key "\$OPENAI_API_KEY" \\
    --model gpt-4.1 \\
    --workdir "\$PWD"
EOF
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "Required command not found: $1"
}

normalize_bool() {
  local raw
  raw=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')
  case "$raw" in
    true|1|yes|on) printf 'true' ;;
    false|0|no|off) printf 'false' ;;
    *) die "Invalid boolean value '$1' (expected true or false)" ;;
  esac
}

normalize_permission_mode() {
  local raw
  raw=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')
  case "$raw" in
    allow|unrestricted|permissive|none) printf 'allow' ;;
    ask) printf 'ask' ;;
    strict) printf 'strict' ;;
    *) die "Invalid --permission-mode '$1' (expected allow, unrestricted, ask, or strict)" ;;
  esac
}

normalize_permission_decision() {
  local raw
  raw=$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')
  case "$raw" in
    allow|ask|deny) printf '%s' "$raw" ;;
    *) die "Invalid permission decision '$1' (expected allow, ask, or deny)" ;;
  esac
}

append_csv_items() {
  local current="$1"
  local addition="$2"
  if [ -z "$addition" ]; then
    printf '%s' "$current"
  elif [ -z "$current" ]; then
    printf '%s' "$addition"
  else
    printf '%s,%s' "$current" "$addition"
  fi
}

print_toml_rule_section() {
  local section="$1"
  local eff_default="$2"
  local allow_csv="$3"
  local deny_csv="$4"

  local deny_arr=()
  if [ -n "$deny_csv" ]; then
    local old_ifs="$IFS"
    IFS=','
    for part in $deny_csv; do
      part=$(printf '%s' "$part" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
      if [ -n "$part" ]; then
        deny_arr+=("$part")
      fi
    done
    IFS="$old_ifs"
  fi

  local allow_arr=()
  if [ -n "$allow_csv" ]; then
    local old_ifs="$IFS"
    IFS=','
    for part in $allow_csv; do
      part=$(printf '%s' "$part" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
      if [ -n "$part" ]; then
        allow_arr+=("$part")
      fi
    done
    IFS="$old_ifs"
  elif [ "$eff_default" = "allow" ]; then
    allow_arr=("*")
  fi

  printf '\n[default_permissions.%s]\n' "$section"
  if [ ${#deny_arr[@]} -gt 0 ]; then
    printf 'deny = %s\n' "$(format_toml_string_array "${deny_arr[@]}")"
  else
    printf 'deny = []\n'
  fi
  if [ ${#allow_arr[@]} -gt 0 ]; then
    printf 'allow = %s\n' "$(format_toml_string_array "${allow_arr[@]}")"
  else
    printf 'allow = []\n'
  fi
  printf 'default = "%s"\n' "$eff_default"
}

toml_escape() {
  local val="$1"
  val=${val//\\/\\\\}
  val=${val//\"/\\\"}
  val=${val//$'\r'/\\r}
  val=${val//$'\n'/\\n}
  val=${val//$'\t'/\\t}
  printf '%s' "$val"
}

abs_dir_path() {
  local p="$1"
  if [ -d "$p" ]; then
    (CDPATH= cd -- "$p" && pwd)
  else
    local parent base
    parent=$(dirname -- "$p")
    base=$(basename -- "$p")
    mkdir -p "$parent"
    printf '%s/%s' "$(CDPATH= cd -- "$parent" && pwd)" "$base"
  fi
}

abs_file_path() {
  local p="$1"
  [ -e "$p" ] || die "File not found: $p"
  local parent base
  parent=$(dirname -- "$p")
  base=$(basename -- "$p")
  printf '%s/%s' "$(CDPATH= cd -- "$parent" && pwd)" "$base"
}

compute_sha256() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file" | awk '{print $1}'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$file" | awk '{print $NF}'
  else
    die "No SHA-256 tool found (install sha256sum, shasum, or openssl)"
  fi
}

verify_sha256_file() {
  local archive="$1"
  local sha_file="$2"
  [ -f "$archive" ] || die "Archive missing for checksum verification: $archive"
  [ -f "$sha_file" ] || die "Checksum file missing: $sha_file"

  local expected actual
  expected=$(awk 'NR==1 {print tolower($1)}' "$sha_file")
  [ -n "$expected" ] || die "Failed to parse expected SHA-256 from $sha_file"
  actual=$(compute_sha256 "$archive" | tr '[:upper:]' '[:lower:]')
  if [ "$expected" != "$actual" ]; then
    die "SHA-256 mismatch for $(basename -- "$archive"): expected $expected, got $actual"
  fi
}

resolve_latest_tag() {
  local repo="$1"
  local effective_url=""
  local tag=""

  # Prefer HTTP redirect resolution to avoid anonymous GitHub API rate limits.
  if effective_url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${repo}/releases/latest" 2>/dev/null); then
    case "$effective_url" in
      */releases/tag/*)
        tag="${effective_url##*/releases/tag/}"
        tag="${tag%%[\?#]*}"
        ;;
    esac
  fi

  if [ -z "$tag" ] || [ "$tag" = "latest" ]; then
    local api_json=""
    local token="${GITHUB_TOKEN:-${GH_TOKEN:-}}"
    if [ -n "$token" ]; then
      api_json=$(curl -fsSL \
        -H "Accept: application/vnd.github+json" \
        -H "Authorization: Bearer ${token}" \
        "https://api.github.com/repos/${repo}/releases/latest") || die "Failed to query GitHub releases API for ${repo}"
    else
      api_json=$(curl -fsSL \
        -H "Accept: application/vnd.github+json" \
        "https://api.github.com/repos/${repo}/releases/latest") || die "Failed to query GitHub releases API for ${repo}"
    fi
    tag=$(printf '%s\n' "$api_json" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
  fi

  [ -n "$tag" ] && [ "$tag" != "latest" ] || die "Could not determine latest release tag for repository '${repo}'. Pass --version <tag> explicitly."
  printf '%s' "$tag"
}

detect_container_runtime() {
  local requested="$1"
  case "$requested" in
    auto)
      if command -v docker >/dev/null 2>&1; then
        printf 'docker'
      elif command -v podman >/dev/null 2>&1; then
        printf 'podman'
      else
        die "Container mode requested, but neither 'docker' nor 'podman' was found in PATH"
      fi
      ;;
    docker|podman)
      require_cmd "$requested"
      printf '%s' "$requested"
      ;;
    *)
      die "Unsupported --container-runtime '$requested' (expected auto, docker, or podman)"
      ;;
  esac
}

detect_container_platform() {
  local runtime="$1"
  local requested="$2"
  if [ -n "$requested" ]; then
    case "$requested" in
      linux/amd64|linux/x86_64) printf 'linux/amd64' ;;
      linux/arm64|linux/aarch64) printf 'linux/arm64' ;;
      *) die "Unsupported --container-platform '$requested' (expected linux/amd64 or linux/arm64)" ;;
    esac
    return 0
  fi

  local engine_arch=""
  if [ "$runtime" = "docker" ]; then
    engine_arch=$(docker info --format '{{.Architecture}}' 2>/dev/null || true)
  elif [ "$runtime" = "podman" ]; then
    engine_arch=$(podman info --format '{{.Host.Arch}}' 2>/dev/null || true)
  fi
  if [ -z "$engine_arch" ]; then
    engine_arch=$(uname -m)
  fi

  case "$(printf '%s' "$engine_arch" | tr '[:upper:]' '[:lower:]')" in
    x86_64|amd64) printf 'linux/amd64' ;;
    aarch64|arm64) printf 'linux/arm64' ;;
    *) die "Unsupported container host architecture '${engine_arch}' (supported: amd64, arm64)" ;;
  esac
}

resolve_binary_archive_name() {
  local use_container="$1"
  local container_platform="$2"
  if [ "$use_container" = "true" ]; then
    case "$container_platform" in
      linux/amd64) printf 'ragents-linux-x86_64-musl.tar.gz' ;;
      linux/arm64) printf 'ragents-linux-aarch64-musl.tar.gz' ;;
      *) die "Unsupported container platform: $container_platform" ;;
    esac
    return 0
  fi

  local os_name arch_name
  os_name=$(uname -s)
  arch_name=$(uname -m)
  case "${os_name}:${arch_name}" in
    Linux:x86_64|Linux:amd64)
      printf 'ragents-linux-x86_64-musl.tar.gz'
      ;;
    Linux:aarch64|Linux:arm64)
      printf 'ragents-linux-aarch64-musl.tar.gz'
      ;;
    Darwin:arm64|Darwin:aarch64)
      printf 'ragents-darwin-aarch64.tar.gz'
      ;;
    Darwin:x86_64)
      die "No native darwin-x86_64 binary is published in GitHub Releases. Use --container --container-platform linux/amd64 or build from source."
      ;;
    *)
      die "Unsupported host OS/architecture '${os_name}/${arch_name}'. Supported native targets: Linux x86_64, Linux aarch64, macOS arm64; or use --container."
      ;;
  esac
}

download_and_verify_asset() {
  local repo="$1"
  local tag="$2"
  local asset_name="$3"
  local download_dir="$4"
  local force_dl="$5"

  local base_url="https://github.com/${repo}/releases/download/${tag}"
  local archive_path="${download_dir}/${asset_name}"
  local sha_path="${download_dir}/${asset_name}.sha256"
  local auth_args=()
  local token="${GITHUB_TOKEN:-${GH_TOKEN:-}}"
  if [ -n "$token" ]; then
    auth_args=(-H "Authorization: Bearer ${token}")
  fi

  if [ "$force_dl" != "true" ] && [ -f "$archive_path" ] && [ -f "$sha_path" ]; then
    local expected actual
    expected=$(awk 'NR==1 {print tolower($1)}' "$sha_path")
    actual=$(compute_sha256 "$archive_path" | tr '[:upper:]' '[:lower:]')
    if [ -n "$expected" ] && [ "$expected" = "$actual" ]; then
      log_info "Using cached verified asset: $asset_name ($tag)"
      return 0
    fi
    log_warn "Cached asset checksum mismatch for $asset_name; re-downloading"
  fi

  log_info "Downloading ${asset_name} (${tag})..."
  local tmp_archive tmp_sha
  tmp_archive="${archive_path}.tmp.$$"
  tmp_sha="${sha_path}.tmp.$$"

  if [ ${#auth_args[@]} -gt 0 ]; then
    curl -fL --retry 3 --retry-delay 2 "${auth_args[@]}" -o "$tmp_sha" "${base_url}/${asset_name}.sha256" \
      || { rm -f "$tmp_sha"; die "Failed to download ${base_url}/${asset_name}.sha256"; }
    curl -fL --retry 3 --retry-delay 2 "${auth_args[@]}" -o "$tmp_archive" "${base_url}/${asset_name}" \
      || { rm -f "$tmp_archive" "$tmp_sha"; die "Failed to download ${base_url}/${asset_name}"; }
  else
    curl -fL --retry 3 --retry-delay 2 -o "$tmp_sha" "${base_url}/${asset_name}.sha256" \
      || { rm -f "$tmp_sha"; die "Failed to download ${base_url}/${asset_name}.sha256"; }
    curl -fL --retry 3 --retry-delay 2 -o "$tmp_archive" "${base_url}/${asset_name}" \
      || { rm -f "$tmp_archive" "$tmp_sha"; die "Failed to download ${base_url}/${asset_name}"; }
  fi

  verify_sha256_file "$tmp_archive" "$tmp_sha"
  mv -f "$tmp_sha" "$sha_path"
  mv -f "$tmp_archive" "$archive_path"
  log_info "Verified SHA-256 for ${asset_name}"
}

extract_release_assets() {
  local download_dir="$1"
  local bin_archive="$2"
  local wasm_archive="$3"
  local bin_dir="$4"
  local wasm_dir="$5"
  local force_dl="$6"

  local bin_marker="${bin_dir}/.extracted.sha256"
  local bin_sha
  bin_sha=$(awk 'NR==1 {print tolower($1)}' "${download_dir}/${bin_archive}.sha256")
  if [ "$force_dl" = "true" ] || [ ! -x "${bin_dir}/ragents" ] || [ ! -x "${bin_dir}/ragents-core-worker" ] || [ ! -f "$bin_marker" ] || [ "$(cat "$bin_marker" 2>/dev/null || true)" != "$bin_sha" ]; then
    rm -rf "$bin_dir"
    mkdir -p "$bin_dir"
    tar -xzf "${download_dir}/${bin_archive}" -C "$bin_dir"
    [ -x "${bin_dir}/ragents" ] || chmod 0755 "${bin_dir}/ragents"
    [ -x "${bin_dir}/ragents-core-worker" ] || chmod 0755 "${bin_dir}/ragents-core-worker"
    printf '%s\n' "$bin_sha" > "$bin_marker"
  fi

  local wasm_marker="${wasm_dir}/.extracted.sha256"
  local wasm_sha
  wasm_sha=$(awk 'NR==1 {print tolower($1)}' "${download_dir}/${wasm_archive}.sha256")
  local need_wasm="false"
  if [ "$force_dl" = "true" ] || [ ! -f "$wasm_marker" ] || [ "$(cat "$wasm_marker" 2>/dev/null || true)" != "$wasm_sha" ]; then
    need_wasm="true"
  else
    local wasm_file
    for wasm_file in "${ALL_RELEASE_WASMS[@]}"; do
      if [ ! -f "${wasm_dir}/${wasm_file}" ]; then
        need_wasm="true"
        break
      fi
    done
  fi

  if [ "$need_wasm" = "true" ]; then
    rm -rf "$wasm_dir"
    mkdir -p "$wasm_dir"
    tar -xzf "${download_dir}/${wasm_archive}" -C "$wasm_dir"
    chmod 0644 "${wasm_dir}"/*.wasm 2>/dev/null || true
    local ext_name
    for ext_name in "${RUNTIME_EXTENSIONS[@]}"; do
      [ -f "${wasm_dir}/ragent_${ext_name}_extension.wasm" ] \
        || die "Expected WASM extension missing after extract: ${wasm_dir}/ragent_${ext_name}_extension.wasm"
    done
    printf '%s\n' "$wasm_sha" > "$wasm_marker"
  fi
}

ensure_container_image() {
  local runtime="$1"
  local platform="$2"
  local custom_image="$3"
  local no_prep="$4"

  if [ -n "$custom_image" ]; then
    if [ "$no_prep" = "true" ]; then
      printf '%s' "$custom_image"
      return 0
    fi
  fi

  local base_image="${custom_image:-$DEFAULT_IMAGE_BASE}"
  local target_image
  if [ -z "$custom_image" ]; then
    target_image="$DEFAULT_PREPARED_IMAGE"
  else
    local sanitized
    sanitized=$(printf '%s' "$custom_image" | tr ':/@' '---')
    target_image="ragents-full-runtime:${sanitized}-1"
  fi

  if [ "$no_prep" = "true" ]; then
    printf '%s' "$base_image"
    return 0
  fi

  if "$runtime" image inspect "$target_image" >/dev/null 2>&1; then
    printf '%s' "$target_image"
    return 0
  fi

  log_info "Building container runtime image '${target_image}' from '${base_image}' (one-time setup)..."
  local build_ctx
  build_ctx=$(mktemp -d)
  cat > "${build_ctx}/Dockerfile" <<EOF
FROM ${base_image}
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \\
    ca-certificates \\
    bubblewrap \\
    curl \\
    git \\
    jq \\
    procps \\
    ripgrep \\
 && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
EOF

  "$runtime" build --platform "$platform" -t "$target_image" "$build_ctx" >/dev/null \
    || { rm -rf "$build_ctx"; die "Failed to build container runtime image '${target_image}'"; }
  rm -rf "$build_ctx"
  printf '%s' "$target_image"
}

write_apiserver_toml() {
  local out_path="$1"
  local auto_discover="$2"
  local model_name="$3"
  local provider_name="$4"
  local base_urls_csv="$5"
  local api_key_env="$6"
  local temperature="$7"
  local max_output_tokens="$8"
  shift 8
  local headers=("$@")

  {
    printf 'auto_discover_models = %s\n' "$auto_discover"
    if [ -n "$model_name" ]; then
      printf 'default_model = "%s"\n' "$(toml_escape "$model_name")"
    fi

    local raw_urls=()
    local old_ifs="$IFS"
    IFS=','
    for part in $base_urls_csv; do
      part=$(printf '%s' "$part" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//;s:/*$::')
      if [ -n "$part" ]; then
        raw_urls+=("$part")
      fi
    done
    IFS="$old_ifs"

    local idx=0
    local primary_url=""
    local u
    if [ ${#raw_urls[@]} -gt 0 ]; then
      for u in "${raw_urls[@]}"; do
        if [ -z "$primary_url" ]; then
          primary_url="$u"
        fi
        idx=$((idx + 1))
        local pname="$provider_name"
        if [ ${#raw_urls[@]} -gt 1 ]; then
          pname="${provider_name}-${idx}"
        fi
        printf '\n[[providers]]\n'
        printf 'name = "%s"\n' "$(toml_escape "$pname")"
        printf 'base_url = "%s"\n' "$(toml_escape "$u")"
        printf 'api_key_env = "%s"\n' "$(toml_escape "$api_key_env")"
        if [ -n "$temperature" ]; then
          printf 'default_temperature = %s\n' "$temperature"
        fi
        if [ -n "$max_output_tokens" ]; then
          printf 'default_max_output_tokens = %s\n' "$max_output_tokens"
        fi
        if [ ${#headers[@]} -gt 0 ]; then
          printf '\n[providers.extra_headers]\n'
          local kv hk hv
          for kv in "${headers[@]}"; do
            hk="${kv%%=*}"
            hv="${kv#*=}"
            printf '"%s" = "%s"\n' "$(toml_escape "$hk")" "$(toml_escape "$hv")"
          done
        fi
      done
    fi

    if [ -n "$model_name" ] && [ -n "$primary_url" ]; then
      printf '\n[models."%s"]\n' "$(toml_escape "$model_name")"
      printf 'base_url = "%s"\n' "$(toml_escape "$primary_url")"
      printf 'api_key_env = "%s"\n' "$(toml_escape "$api_key_env")"
      if [ -n "$temperature" ]; then
        printf 'default_temperature = %s\n' "$temperature"
      fi
      if [ -n "$max_output_tokens" ]; then
        printf 'default_max_output_tokens = %s\n' "$max_output_tokens"
      fi
      if [ ${#headers[@]} -gt 0 ]; then
        printf '\n[models."%s".extra_headers]\n' "$(toml_escape "$model_name")"
        local kv hk hv
        for kv in "${headers[@]}"; do
          hk="${kv%%=*}"
          hv="${kv#*=}"
          printf '"%s" = "%s"\n' "$(toml_escape "$hk")" "$(toml_escape "$hv")"
        done
      fi
    fi

    printf '\n[[extensions.repositories]]\n'
    printf 'name = "default"\n'
    printf 'index_url = "https://rikaaa0928.github.io/ragents/index.json"\n'
    printf 'enabled = true\n'

    local ext wasm_local wasm_source_url sha
    for ext in "${RUNTIME_EXTENSIONS[@]}"; do
      wasm_local="${wasm_dir_host}/ragent_${ext}_extension.wasm"
      wasm_source_url="file://${wasm_dir_runtime}/ragent_${ext}_extension.wasm"
      sha=$(sha256_of_file "$wasm_local")
      printf '\n[[extensions.install]]\n'
      printf 'id = "%s"\n' "$ext"
      printf 'version = "0.1.0"\n'
      printf 'wasm_url = "%s"\n' "$(toml_escape "$wasm_source_url")"
      printf 'sha256 = "%s"\n' "$sha"
      printf 'enabled = true\n'
      case "$ext" in
        shell)
          printf 'config = { default_timeout_seconds = %s, max_output_lines = 2000, max_output_bytes = 51200 }\n' "$shell_timeout"
          ;;
        image_viewer)
          printf 'config = { max_file_size_bytes = 20971520, max_decode_pixels = 64000000, max_output_bytes = 5242880, max_images_per_turn = 16 }\n'
          ;;
        agents_md)
          printf 'config = { filenames = ["AGENTS.md", "CLAUDE.md"] }\n'
          ;;
        skills)
          if [ ${#skills_allowed_arr[@]} -gt 0 ]; then
            printf 'allowed_dirs = %s\n' "$(format_toml_string_array "${skills_allowed_arr[@]}")"
          fi
          if [ ${#skills_dirs_arr[@]} -gt 0 ]; then
            printf 'config = { include_workspace = true, include_global = %s, skill_dirs = %s }\n' \
              "$include_global_skills" "$(format_toml_string_array "${skills_dirs_arr[@]}")"
          else
            printf 'config = { include_workspace = true, include_global = %s }\n' "$include_global_skills"
          fi
          ;;
        compaction)
          printf 'config = { enabled = true, trigger_tokens = %s, keep_recent_tokens = %s, reserve_tokens = 8192 }\n' \
            "$compaction_trigger" "$compaction_keep"
          ;;
        *)
          printf 'config = {}\n'
          ;;
      esac
    done
  } > "$out_path"
  chmod 0600 "$out_path"
}

sha256_of_file() {
  local f="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$f" | awk '{print $1}'
  else
    shasum -a 256 "$f" | awk '{print $1}'
  fi
}

format_toml_string_array() {
  if [ "$#" -eq 0 ]; then
    printf '[]'
    return 0
  fi
  local first="true"
  local item
  printf '['
  for item in "$@"; do
    if [ "$first" = "true" ]; then
      first="false"
    else
      printf ', '
    fi
    printf '"%s"' "$(toml_escape "$item")"
  done
  printf ']'
}

write_daemon_toml() {
  local out_path="$1"
  local node_id="$2"
  local server_url="$3"
  local max_runners="$4"
  local max_turns="$5"
  local default_model="$6"
  local temp_root_dir="$7"
  local extensions_dir="$8"
  local auto_discover="$9"
  local include_global_skills="${10}"
  local compaction_trigger="${11}"
  local compaction_keep="${12}"
  local shell_timeout="${13}"
  local is_container="${14}"
  local allowed_ws_csv="${15}"
  local skills_dirs_csv="${16}"
  local perm_mode="${17}"
  local fr_default="${18}"
  local fr_allow_csv="${19}"
  local fr_deny_csv="${20}"
  local fw_default="${21}"
  local fw_allow_csv="${22}"
  local fw_deny_csv="${23}"
  local cwd_default="${24}"
  local cwd_allow_csv="${25}"
  local cwd_deny_csv="${26}"
  local http_default="${27}"
  local http_allow_csv="${28}"
  local http_deny_csv="${29}"

  local allowed_ws_arr=()
  if [ -n "$allowed_ws_csv" ]; then
    local old_ifs="$IFS"
    IFS=','
    for part in $allowed_ws_csv; do
      part=$(printf '%s' "$part" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
      if [ -n "$part" ]; then
        allowed_ws_arr+=("$part")
      fi
    done
    IFS="$old_ifs"
  fi
  if [ ${#allowed_ws_arr[@]} -eq 0 ]; then
    allowed_ws_arr=("/tmp")
  fi

  local skills_dirs_arr=()
  if [ -n "$skills_dirs_csv" ]; then
    local old_ifs="$IFS"
    IFS=','
    for part in $skills_dirs_csv; do
      part=$(printf '%s' "$part" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
      if [ -n "$part" ]; then
        skills_dirs_arr+=("$part")
      fi
    done
    IFS="$old_ifs"
  fi

  local skills_allowed_arr=()
  if [ "$include_global_skills" = "true" ]; then
    if [ "$is_container" = "true" ]; then
      skills_allowed_arr+=("/root/.agents/skills")
    else
      skills_allowed_arr+=("~/.agents/skills")
    fi
  fi
  if [ ${#skills_dirs_arr[@]} -gt 0 ]; then
    local sd
    for sd in "${skills_dirs_arr[@]}"; do
      skills_allowed_arr+=("$sd")
    done
  fi

  local base_decision="ask"
  if [ "$perm_mode" = "allow" ]; then
    base_decision="allow"
  fi
  local eff_fr_default="${fr_default:-$base_decision}"
  local eff_fw_default="${fw_default:-$base_decision}"
  local eff_cwd_default="${cwd_default:-$base_decision}"
  local eff_http_default="${http_default:-$base_decision}"

  local eff_fr_deny="$fr_deny_csv"
  local eff_fw_deny="$fw_deny_csv"
  if [ "$perm_mode" = "strict" ]; then
    if [ "$is_container" = "true" ]; then
      eff_fr_deny=$(append_csv_items "/root/.ssh,/root/.aws,/root/.gnupg" "$eff_fr_deny")
    elif [ -n "${HOME:-}" ]; then
      eff_fr_deny=$(append_csv_items "${HOME}/.ssh,${HOME}/.aws,${HOME}/.gnupg" "$eff_fr_deny")
    fi
    eff_fw_deny=$(append_csv_items "/etc,/usr" "$eff_fw_deny")
  fi

  {
    printf 'node_id = "%s"\n' "$(toml_escape "$node_id")"
    printf 'server_url = "%s"\n' "$(toml_escape "$server_url")"
    printf 'executor_mode = "subprocess"\n'
    printf 'max_concurrent_runners = %s\n' "$max_runners"
    if [ -n "$max_turns" ]; then
      printf 'max_turns = %s\n' "$max_turns"
    fi
    printf 'default_system_prompt = "You are a helpful AI assistant managed by ragents."\n'
    if [ -n "$default_model" ]; then
      printf 'default_model = "%s"\n' "$(toml_escape "$default_model")"
    fi
    printf 'temp_root_dir = "%s"\n' "$(toml_escape "$temp_root_dir")"
    printf 'extensions_dir = "%s"\n' "$(toml_escape "$extensions_dir")"
    printf 'max_cached_extension_versions = 3\n'
    if [ ${#allowed_ws_arr[@]} -gt 0 ]; then
      printf 'allowed_workspace_dirs = %s\n' "$(format_toml_string_array "${allowed_ws_arr[@]}")"
    else
      printf 'allowed_workspace_dirs = []\n'
    fi
    printf 'use_cluster_models = true\n'
    printf 'auto_discover_models = %s\n' "$auto_discover"

    print_toml_rule_section "file_read" "$eff_fr_default" "$fr_allow_csv" "$eff_fr_deny"
    print_toml_rule_section "file_write" "$eff_fw_default" "$fw_allow_csv" "$eff_fw_deny"
    print_toml_rule_section "command_work_dir" "$eff_cwd_default" "$cwd_allow_csv" "$cwd_deny_csv"
    print_toml_rule_section "http_hosts" "$eff_http_default" "$http_allow_csv" "$http_deny_csv"
  } > "$out_path"
  chmod 0600 "$out_path"
}

main() {
  require_cmd curl
  require_cmd tar

  local repo="${RAGENTS_GITHUB_REPO:-$DEFAULT_REPO}"
  local version="${RAGENTS_VERSION:-$DEFAULT_VERSION}"
  local default_data_dir="${XDG_DATA_HOME:-${HOME:-/tmp}/.local/share}/ragents-full"
  local data_dir="${RAGENTS_DATA_DIR:-$default_data_dir}"
  local force_download="false"
  local download_only="false"
  local print_config="false"

  local base_url="${RAGENTS_BASE_URL:-}"
  local api_key=""
  local api_key_env="RAGENTS_API_KEY"
  local model_name="${RAGENTS_MODEL:-}"
  local provider_name="default"
  local extra_headers=()
  local temperature=""
  local max_output_tokens=""
  local auto_discover_models="${RAGENTS_AUTO_DISCOVER_MODELS:-true}"
  local auth_token=""
  local system_prompt="${RAGENTS_SYSTEM_PROMPT:-}"

  local bind_addr="$DEFAULT_BIND"
  local db_path=""
  local node_id=""
  local max_runners="4"
  local max_turns=""
  local workdir=""
  local prompt_text=""
  local allowed_workspace_dirs=""
  local skills_dirs=()
  local include_global_skills=""
  local compaction_trigger="$DEFAULT_COMPACTION_TRIGGER"
  local compaction_keep="$DEFAULT_COMPACTION_KEEP"
  local shell_timeout="$DEFAULT_SHELL_TIMEOUT"
  local custom_apiserver_config=""
  local custom_daemon_config=""

  local permission_mode="${RAGENTS_PERMISSION_MODE:-$DEFAULT_PERMISSION_MODE}"
  local file_read_default=""
  local file_write_default=""
  local command_work_dir_default=""
  local http_hosts_default=""
  local allow_read_csv=""
  local deny_read_csv=""
  local allow_write_csv=""
  local deny_write_csv=""
  local allow_work_dir_csv=""
  local deny_work_dir_csv=""
  local allow_http_csv=""
  local deny_http_csv=""

  local use_container="false"
  local container_runtime="auto"
  local container_platform=""
  local container_image=""
  local no_container_prep="false"
  local container_name="$DEFAULT_CONTAINER_NAME"
  local container_port=""
  local container_network=""
  local container_sandbox_caps="true"
  local extra_mounts=()
  local mount_global_skills="false"
  local detach="false"

  local saw_base_url="false"
  if [ -n "$base_url" ]; then
    saw_base_url="true"
  fi

  while [ "$#" -gt 0 ]; do
    case "$1" in
      --version)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        version="$2"; shift 2 ;;
      --repo)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        repo="$2"; shift 2 ;;
      --data-dir)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        data_dir="$2"; shift 2 ;;
      --force-download)
        force_download="true"; shift ;;
      --download-only)
        download_only="true"; shift ;;
      --print-config)
        print_config="true"; shift ;;
      --base-url)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        base_url="$2"; saw_base_url="true"; shift 2 ;;
      --api-key)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        api_key="$2"; shift 2 ;;
      --api-key-env)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        api_key_env="$2"; shift 2 ;;
      --model)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        model_name="$2"; shift 2 ;;
      --provider-name)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        provider_name="$2"; shift 2 ;;
      --extra-header)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        case "$2" in
          *=*) extra_headers+=("$2") ;;
          *) die "Invalid --extra-header '$2' (expected Key=Value)" ;;
        esac
        shift 2 ;;
      --temperature)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        temperature="$2"; shift 2 ;;
      --max-output-tokens)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        max_output_tokens="$2"; shift 2 ;;
      --auto-discover-models)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        auto_discover_models=$(normalize_bool "$2"); shift 2 ;;
      --auth-token)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        auth_token="$2"; shift 2 ;;
      --system-prompt)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        system_prompt="$2"; shift 2 ;;
      --bind)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        bind_addr="$2"; shift 2 ;;
      --db)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        db_path="$2"; shift 2 ;;
      --node-id)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        node_id="$2"; shift 2 ;;
      --max-runners)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        max_runners="$2"; shift 2 ;;
      --max-turns)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        max_turns="$2"; shift 2 ;;
      --workdir)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        workdir="$2"; shift 2 ;;
      --prompt)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        prompt_text="$2"; shift 2 ;;
      --allowed-workspace-dirs)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        allowed_workspace_dirs="$2"; shift 2 ;;
      --skills-dir)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        skills_dirs+=("$2"); shift 2 ;;
      --include-global-skills)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        include_global_skills=$(normalize_bool "$2"); shift 2 ;;
      --compaction-trigger)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        compaction_trigger="$2"; shift 2 ;;
      --compaction-keep)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        compaction_keep="$2"; shift 2 ;;
      --shell-timeout)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        shell_timeout="$2"; shift 2 ;;
      --apiserver-config)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        custom_apiserver_config="$2"; shift 2 ;;
      --daemon-config)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        custom_daemon_config="$2"; shift 2 ;;
      --permission-mode)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        permission_mode="$2"; shift 2 ;;
      --file-read-default)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        file_read_default=$(normalize_permission_decision "$2"); shift 2 ;;
      --file-write-default)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        file_write_default=$(normalize_permission_decision "$2"); shift 2 ;;
      --command-work-dir-default)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        command_work_dir_default=$(normalize_permission_decision "$2"); shift 2 ;;
      --http-hosts-default)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        http_hosts_default=$(normalize_permission_decision "$2"); shift 2 ;;
      --allow-read)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        allow_read_csv=$(append_csv_items "$allow_read_csv" "$2"); shift 2 ;;
      --deny-read)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        deny_read_csv=$(append_csv_items "$deny_read_csv" "$2"); shift 2 ;;
      --allow-write)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        allow_write_csv=$(append_csv_items "$allow_write_csv" "$2"); shift 2 ;;
      --deny-write)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        deny_write_csv=$(append_csv_items "$deny_write_csv" "$2"); shift 2 ;;
      --allow-work-dir)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        allow_work_dir_csv=$(append_csv_items "$allow_work_dir_csv" "$2"); shift 2 ;;
      --deny-work-dir)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        deny_work_dir_csv=$(append_csv_items "$deny_work_dir_csv" "$2"); shift 2 ;;
      --allow-http)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        allow_http_csv=$(append_csv_items "$allow_http_csv" "$2"); shift 2 ;;
      --deny-http)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        deny_http_csv=$(append_csv_items "$deny_http_csv" "$2"); shift 2 ;;
      --container)
        use_container="true"; shift ;;
      --container-runtime)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_runtime="$2"; shift 2 ;;
      --container-platform)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_platform="$2"; shift 2 ;;
      --container-image)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_image="$2"; shift 2 ;;
      --no-container-prep)
        no_container_prep="true"; shift ;;
      --container-name)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_name="$2"; shift 2 ;;
      --container-port)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_port="$2"; shift 2 ;;
      --container-network)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_network="$2"; shift 2 ;;
      --container-sandbox-caps)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        container_sandbox_caps=$(normalize_bool "$2"); shift 2 ;;
      --mount)
        [ "$#" -ge 2 ] || die "Missing value for $1"
        extra_mounts+=("$2"); shift 2 ;;
      --mount-global-skills)
        mount_global_skills="true"; shift ;;
      -d|--detach)
        detach="true"; shift ;;
      -h|--help)
        usage; exit 0 ;;
      *)
        die "Unknown argument: $1 (run with --help for usage)" ;;
    esac
  done

  auto_discover_models=$(normalize_bool "$auto_discover_models")
  container_sandbox_caps=$(normalize_bool "$container_sandbox_caps")
  permission_mode=$(normalize_permission_mode "$permission_mode")

  if [ -z "$node_id" ]; then
    if [ "$use_container" = "true" ]; then
      node_id="node-container"
    else
      node_id="node-local"
    fi
  fi

  if [ -z "$include_global_skills" ]; then
    if [ "$use_container" = "true" ]; then
      include_global_skills="$mount_global_skills"
    else
      include_global_skills="true"
    fi
  else
    include_global_skills=$(normalize_bool "$include_global_skills")
  fi

  if printf '%s' "$bind_addr" | grep -Eq '^[0-9]+$'; then
    bind_addr="127.0.0.1:${bind_addr}"
  fi
  local host_bind_ip host_bind_port
  host_bind_ip="${bind_addr%:*}"
  host_bind_port="${bind_addr##*:}"
  if [ "$host_bind_ip" = "$bind_addr" ] || [ -z "$host_bind_port" ]; then
    die "Invalid --bind '$bind_addr' (expected host:port or port)"
  fi
  if [ -z "$container_port" ]; then
    container_port="$host_bind_port"
  fi

  # API key / auth token propagation (keep secrets in env only)
  if [ -n "$api_key" ]; then
    if [ "$api_key_env" = "RAGENTS_API_KEY" ]; then
      export RAGENTS_API_KEY="$api_key"
    else
      export "${api_key_env}=${api_key}"
    fi
  fi
  if [ -n "$auth_token" ]; then
    export RAGENTS_AUTH_TOKEN="$auth_token"
  fi
  if [ -n "$system_prompt" ]; then
    export RAGENTS_SYSTEM_PROMPT="$system_prompt"
  fi

  local resolved_key_val=""
  resolved_key_val=$(printenv "$api_key_env" 2>/dev/null || true)
  if [ -z "$resolved_key_val" ] && [ "$api_key_env" = "RAGENTS_API_KEY" ] && [ "$download_only" != "true" ]; then
    log_warn "No API key provided via --api-key or \$${api_key_env}; defaulting RAGENTS_API_KEY=sk-placeholder"
    export RAGENTS_API_KEY="sk-placeholder"
  fi

  if [ "$saw_base_url" != "true" ] && [ -z "$custom_apiserver_config" ] && [ -z "$custom_daemon_config" ]; then
    base_url="http://127.0.0.1:8000/v1"
    if [ -z "$model_name" ]; then
      model_name="gpt-4.1"
    fi
    if [ "$download_only" != "true" ]; then
      log_warn "No --base-url / RAGENTS_BASE_URL specified; defaulting provider base_url=${base_url} (model=${model_name})"
    fi
  fi

  if [ "$use_container" = "true" ] && [ "$container_network" != "host" ]; then
    case "$base_url" in
      *127.0.0.1*|*localhost*)
        log_warn "Container mode with --base-url pointing to localhost/127.0.0.1 will look inside the container. On Docker/Podman host services, consider http://host.docker.internal:<port>/v1 or --container-network host."
        ;;
    esac
  fi

  mkdir -p "$data_dir"
  chmod 0700 "$data_dir" 2>/dev/null || true
  data_dir=$(abs_dir_path "$data_dir")

  local resolved_runtime="" resolved_platform=""
  if [ "$use_container" = "true" ]; then
    resolved_runtime=$(detect_container_runtime "$container_runtime")
    resolved_platform=$(detect_container_platform "$resolved_runtime" "$container_platform")
  fi

  local bin_archive wasm_archive="ragents-wasm-extensions.tar.gz"
  bin_archive=$(resolve_binary_archive_name "$use_container" "$resolved_platform")

  local tag="$version"
  if [ "$tag" = "latest" ]; then
    log_info "Resolving latest release tag from github.com/${repo}..."
    tag=$(resolve_latest_tag "$repo")
  fi
  log_info "Target release: ${repo}@${tag} (${bin_archive})"

  local release_root="${data_dir}/releases/${tag}"
  local download_dir="${release_root}/downloads"
  local arch_slug="${bin_archive%.tar.gz}"
  local bin_dir="${release_root}/bin-${arch_slug}"
  local wasm_dir="${release_root}/wasm"
  local config_dir="${data_dir}/config"
  local host_db_dir="${data_dir}/data"
  local host_tmp_dir="${data_dir}/tmp"
  local host_ext_cache_dir="${data_dir}/extensions"

  mkdir -p "$download_dir" "$config_dir" "$host_db_dir" "$host_tmp_dir" "$host_ext_cache_dir"
  chmod 0700 "$config_dir" "$host_db_dir" "$host_tmp_dir" "$host_ext_cache_dir" 2>/dev/null || true

  download_and_verify_asset "$repo" "$tag" "$bin_archive" "$download_dir" "$force_download"
  download_and_verify_asset "$repo" "$tag" "$wasm_archive" "$download_dir" "$force_download"
  extract_release_assets "$download_dir" "$bin_archive" "$wasm_archive" "$bin_dir" "$wasm_dir" "$force_download"

  local apiserver_toml="${config_dir}/apiserver.toml"
  local daemon_toml="${config_dir}/daemon.toml"

  local runtime_extensions_dir runtime_wasm_dir runtime_temp_root runtime_server_url
  local runtime_allowed_ws_csv=""
  local runtime_skills_csv=""
  local container_mounts=()

  if [ "$use_container" = "true" ]; then
    runtime_extensions_dir="/var/lib/ragents/extensions"
    runtime_wasm_dir="/etc/ragents/wasm"
    runtime_temp_root="/var/lib/ragents/tmp"
    if [ "$container_network" = "host" ]; then
      runtime_server_url="http://${bind_addr}"
    else
      runtime_server_url="http://127.0.0.1:${container_port}"
    fi
  else
    runtime_extensions_dir="$host_ext_cache_dir"
    runtime_wasm_dir="$wasm_dir"
    runtime_temp_root="$host_tmp_dir"
    runtime_server_url="http://${bind_addr}"
  fi

  # Resolve workdir and skills dirs cleanly for native vs container execution
  local abs_workdir=""
  if [ -n "$workdir" ]; then
    abs_workdir=$(abs_dir_path "$workdir")
    mkdir -p "$abs_workdir"
  fi

  local ws_list=()
  if [ -z "$allowed_workspace_dirs" ] && [ "$permission_mode" = "allow" ] && [ "${command_work_dir_default:-allow}" = "allow" ]; then
    ws_list=("/")
  else
    ws_list=("/tmp")
    if [ "$use_container" = "true" ]; then
      if [ -n "$abs_workdir" ]; then
        ws_list+=("/workspace")
      fi
    else
      if [ -n "$abs_workdir" ]; then
        ws_list+=("$abs_workdir")
      fi
    fi
    if [ -n "$allowed_workspace_dirs" ]; then
      local old_ifs="$IFS"
      IFS=','
      for part in $allowed_workspace_dirs; do
        part=$(printf '%s' "$part" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
        if [ -n "$part" ]; then
          ws_list+=("$part")
        fi
      done
      IFS="$old_ifs"
    fi
  fi
  if [ "$use_container" = "true" ] && [ -n "$abs_workdir" ]; then
    container_mounts+=("${abs_workdir}:/workspace")
  fi
  runtime_allowed_ws_csv=$(IFS=','; printf '%s' "${ws_list[*]}")

  local runtime_skills_list=()
  if [ ${#skills_dirs[@]} -gt 0 ]; then
    local s_idx=0
    local sd abs_sd
    for sd in "${skills_dirs[@]}"; do
      abs_sd=$(abs_dir_path "$sd")
      if [ "$use_container" = "true" ]; then
        local c_sd="/opt/ragents/skills/${s_idx}"
        container_mounts+=("${abs_sd}:${c_sd}:ro")
        runtime_skills_list+=("$c_sd")
        s_idx=$((s_idx + 1))
      else
        runtime_skills_list+=("$abs_sd")
      fi
    done
  fi
  if [ ${#runtime_skills_list[@]} -gt 0 ]; then
    runtime_skills_csv=$(IFS=','; printf '%s' "${runtime_skills_list[*]}")
  fi

  if [ -n "$custom_apiserver_config" ]; then
    apiserver_toml=$(abs_file_path "$custom_apiserver_config")
  else
    local wasm_dir_host="$wasm_dir"
    local wasm_dir_runtime="$runtime_wasm_dir"
    local skills_allowed_arr=()
    if [ "$include_global_skills" = "true" ]; then
      if [ "$use_container" = "true" ]; then
        skills_allowed_arr+=("/root/.agents/skills")
      else
        skills_allowed_arr+=("~/.agents/skills")
      fi
    fi
    local skills_dirs_arr=("${runtime_skills_list[@]+"${runtime_skills_list[@]}"}")
    for sd in "${skills_dirs_arr[@]+"${skills_dirs_arr[@]}"}"; do
      skills_allowed_arr+=("$sd")
    done
    write_apiserver_toml \
      "$apiserver_toml" \
      "$auto_discover_models" \
      "$model_name" \
      "$provider_name" \
      "$base_url" \
      "$api_key_env" \
      "$temperature" \
      "$max_output_tokens" \
      ${extra_headers[@]+"${extra_headers[@]}"}
  fi

  if [ -n "$custom_daemon_config" ]; then
    daemon_toml=$(abs_file_path "$custom_daemon_config")
  else
    write_daemon_toml \
      "$daemon_toml" \
      "$node_id" \
      "$runtime_server_url" \
      "$max_runners" \
      "$max_turns" \
      "$model_name" \
      "$runtime_temp_root" \
      "$runtime_extensions_dir" \
      "$auto_discover_models" \
      "$include_global_skills" \
      "$compaction_trigger" \
      "$compaction_keep" \
      "$shell_timeout" \
      "$use_container" \
      "$runtime_allowed_ws_csv" \
      "$runtime_skills_csv" \
      "$permission_mode" \
      "$file_read_default" \
      "$allow_read_csv" \
      "$deny_read_csv" \
      "$file_write_default" \
      "$allow_write_csv" \
      "$deny_write_csv" \
      "$command_work_dir_default" \
      "$allow_work_dir_csv" \
      "$deny_work_dir_csv" \
      "$http_hosts_default" \
      "$allow_http_csv" \
      "$deny_http_csv"
  fi

  if [ "$print_config" = "true" ] || [ "$download_only" = "true" ]; then
    log_info "Binaries directory:   $bin_dir"
    log_info "WASM extensions dir:  $wasm_dir"
    log_info "apiserver config:     $apiserver_toml"
    log_info "daemon config:        $daemon_toml"
    if [ "$print_config" = "true" ]; then
      printf '\n--- %s ---\n' "$apiserver_toml" >&2
      cat "$apiserver_toml" >&2
      printf '\n--- %s ---\n' "$daemon_toml" >&2
      cat "$daemon_toml" >&2
      printf '\n' >&2
    fi
  fi

  if [ "$download_only" = "true" ]; then
    log_info "Download, verification, and configuration generation complete (--download-only)."
    exit 0
  fi

  if [ "$use_container" = "false" ]; then
    local target_db="${db_path:-${host_db_dir}/control.sqlite3}"
    mkdir -p "$(dirname -- "$target_db")"

    export RAGENTS_APISERVER_CONFIG="$apiserver_toml"
    export RAGENTS_WORKER_BIN="${bin_dir}/ragents-core-worker"
    export RAGENTS_EXTENSIONS_DIR="$wasm_dir"
    if [ -z "$custom_apiserver_config" ]; then
      # Providers/models are already written into generated apiserver.toml; avoid duplicate merges.
      unset RAGENTS_BASE_URL RAGENTS_MODEL || true
    fi

    local cmd=(
      "${bin_dir}/ragents" up
      --bind "$bind_addr"
      --db "$target_db"
      --node-id "$node_id"
      --daemon-config "$daemon_toml"
      --auto-discover-models "$auto_discover_models"
    )
    if [ -n "$abs_workdir" ]; then
      cmd+=(--workdir "$abs_workdir")
    fi
    if [ -n "$model_name" ]; then
      cmd+=(--model "$model_name")
    fi
    if [ -n "$prompt_text" ]; then
      cmd+=(--prompt "$prompt_text")
    fi

    log_info "Starting full-extension ragents up natively on http://${bind_addr} (node_id=${node_id}, extensions=8)"
    exec "${cmd[@]}"
  fi

  # Container mode
  local final_image
  final_image=$(ensure_container_image "$resolved_runtime" "$resolved_platform" "$container_image" "$no_container_prep")

  if "$resolved_runtime" ps -q --filter "name=^${container_name}$" 2>/dev/null | grep -q .; then
    die "Container '${container_name}' is already running. Stop it or pass --container-name <name>."
  fi
  if "$resolved_runtime" ps -aq --filter "name=^${container_name}$" 2>/dev/null | grep -q .; then
    log_info "Removing stopped container '${container_name}'..."
    "$resolved_runtime" rm "$container_name" >/dev/null
  fi

  local run_args=(
    run
    --init
    --name "$container_name"
    --platform "$resolved_platform"
  )

  if [ "$detach" = "true" ]; then
    run_args+=(-d)
  else
    run_args+=(--rm)
    if [ -t 0 ] && [ -t 1 ] && [ -z "$prompt_text" ]; then
      run_args+=(-it)
    fi
  fi

  if [ "$container_sandbox_caps" = "true" ]; then
    run_args+=(
      --cap-add SYS_ADMIN
      --security-opt seccomp=unconfined
      --security-opt apparmor=unconfined
    )
  fi

  if [ -n "$container_network" ]; then
    run_args+=(--network "$container_network")
  fi

  local inner_bind
  if [ "$container_network" = "host" ]; then
    inner_bind="$bind_addr"
  else
    inner_bind="0.0.0.0:${container_port}"
    run_args+=(-p "${host_bind_ip}:${host_bind_port}:${container_port}")
    if [ "$resolved_runtime" = "docker" ]; then
      run_args+=(--add-host=host.docker.internal:host-gateway)
    fi
  fi

  run_args+=(
    -v "${bin_dir}:/opt/ragents/bin:ro"
    -v "${wasm_dir}:/etc/ragents/wasm:ro"
    -v "${host_ext_cache_dir}:/var/lib/ragents/extensions"
    -v "${apiserver_toml}:/etc/ragents/config/apiserver.toml:ro"
    -v "${daemon_toml}:/etc/ragents/config/daemon.toml:ro"
    -v "${host_db_dir}:/var/lib/ragents/data"
    -v "${host_tmp_dir}:/var/lib/ragents/tmp"
  )

  if [ "$mount_global_skills" = "true" ] && [ -n "${HOME:-}" ] && [ -d "${HOME}/.agents/skills" ]; then
    run_args+=(-v "${HOME}/.agents/skills:/root/.agents/skills:ro")
  fi

  if [ ${#container_mounts[@]} -gt 0 ]; then
    local cm
    for cm in "${container_mounts[@]}"; do
      run_args+=(-v "$cm")
    done
  fi
  if [ ${#extra_mounts[@]} -gt 0 ]; then
    local em
    for em in "${extra_mounts[@]}"; do
      run_args+=(-v "$em")
    done
  fi

  run_args+=(
    -e "RAGENTS_APISERVER_CONFIG=/etc/ragents/config/apiserver.toml"
    -e "RAGENTS_WORKER_BIN=/opt/ragents/bin/ragents-core-worker"
    -e "RAGENTS_EXTENSIONS_DIR=/etc/ragents/wasm"
  )

  if [ -n "${RAGENTS_API_KEY:-}" ]; then
    run_args+=(-e "RAGENTS_API_KEY")
  fi
  if [ "$api_key_env" != "RAGENTS_API_KEY" ] && [ -n "$(printenv "$api_key_env" 2>/dev/null || true)" ]; then
    run_args+=(-e "$api_key_env")
  fi
  if [ -n "${RAGENTS_AUTH_TOKEN:-}" ]; then
    run_args+=(-e "RAGENTS_AUTH_TOKEN")
  fi
  if [ -n "${RAGENTS_SYSTEM_PROMPT:-}" ]; then
    run_args+=(-e "RAGENTS_SYSTEM_PROMPT")
  fi
  if [ -n "${RUST_LOG:-}" ]; then
    run_args+=(-e "RUST_LOG")
  fi

  local inner_cmd=(
    /opt/ragents/bin/ragents up
    --bind "$inner_bind"
    --db /var/lib/ragents/data/control.sqlite3
    --node-id "$node_id"
    --daemon-config /etc/ragents/config/daemon.toml
    --auto-discover-models "$auto_discover_models"
  )
  if [ -n "$abs_workdir" ]; then
    inner_cmd+=(--workdir /workspace)
  fi
  if [ -n "$model_name" ]; then
    inner_cmd+=(--model "$model_name")
  fi
  if [ -n "$prompt_text" ]; then
    inner_cmd+=(--prompt "$prompt_text")
  fi

  log_info "Starting full-extension ragents up in ${resolved_runtime} (${resolved_platform}, image=${final_image}, bind=${bind_addr}, node_id=${node_id}, extensions=8)"
  if [ "$detach" = "true" ]; then
    local cid
    cid=$("$resolved_runtime" "${run_args[@]}" "$final_image" "${inner_cmd[@]}")
    printf '%s\n' "$cid"
    log_info "Container '${container_name}' started in background."
    log_info "Logs: ${resolved_runtime} logs -f ${container_name} | Stop: ${resolved_runtime} rm -f ${container_name}"
  else
    exec "$resolved_runtime" "${run_args[@]}" "$final_image" "${inner_cmd[@]}"
  fi
}

main "$@"

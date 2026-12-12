#!/usr/bin/env sh
set -eu

DOCKER_COMPOSE=${DOCKER_COMPOSE:-docker compose}
CURL=${CURL:-curl}
ENV_FILE=.env
POSTGRES_ADMIN_PASSWORD_FILE=.postgres-admin-password
DOCKER_WAIT_TIMEOUT=${DOCKER_WAIT_TIMEOUT:-120}
DOCKER_VERIFY_ATTEMPTS=${DOCKER_VERIFY_ATTEMPTS:-10}
DOCKER_VERIFY_DELAY=${DOCKER_VERIFY_DELAY:-3}
DOCKER_LOG_TAIL=${DOCKER_LOG_TAIL:-100}
DOCKER_LOG_FOLLOW=${DOCKER_LOG_FOLLOW:-0}
DOCKER_SERVICE=${DOCKER_SERVICE:-}

compose() {
  # DOCKER_COMPOSE intentionally supports commands such as "docker compose".
  # shellcheck disable=SC2086
  $DOCKER_COMPOSE "$@"
}

file_mode() {
  stat -c '%a' "$1" 2>/dev/null || stat -f '%Lp' "$1"
}

valid_domain() {
  # Public DNS and certificate eligibility are verified by Caddy and docker-verify.
  domain=$1
  [ -n "$domain" ] && [ "${#domain}" -le 253 ] || return 1
  case "$domain" in
    *[!A-Za-z0-9.-]*) return 1 ;;
  esac
  printf '%s\n' "$domain" | grep -Eq '^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+$' || return 1
  printf '%s\n' "${domain##*.}" | grep -Eq '[A-Za-z]'
}

valid_port() {
  case "$1" in
    '' | *[!0-9]* | 0*) return 1 ;;
  esac
  [ "${#1}" -le 5 ] && [ "$1" -le 65535 ]
}

valid_image_tag() {
  case "$1" in
    '' | [.-]* | *[!A-Za-z0-9_.-]*) return 1 ;;
  esac
  [ "${#1}" -le 128 ]
}

release_tag() {
  case "$1" in
    v[0-9]*.[0-9]*.[0-9]*) return 0 ;;
  esac
  return 1
}

require_git_checkout() {
  toplevel=$(git rev-parse --show-toplevel) || toplevel=
  if [ "$toplevel" != "$(pwd -P)" ]; then
    echo "SynapS3 must run from the root of a git checkout of a release. Clone one with: git clone --depth 1 --branch vX.Y.Z https://github.com/strahe/SynapS3.git" >&2
    exit 1
  fi
}

checkout_release_tags() {
  git tag --points-at HEAD 2>/dev/null | while IFS= read -r tag; do
    if release_tag "$tag"; then
      printf '%s\n' "$tag"
    fi
  done
}

require_release_checkout() {
  require_git_checkout
  if ! checkout_release_tags | grep -Fqx -- "$1"; then
    echo "This checkout is not at release $1. Run git fetch --depth 1 origin tag $1 && git checkout $1, or set SYNAPS3_IMAGE_TAG to the release this checkout is at." >&2
    exit 1
  fi
}

random_secret() {
  secret=$(od -An -tx1 -N24 /dev/urandom | tr -d ' \n')
  [ "${#secret}" -eq 48 ] || {
    echo "Could not generate a random password from /dev/urandom." >&2
    exit 1
  }
  printf '%s' "$secret"
}

# publish_file links a fully written temporary file into place, so an existing
# target is never overwritten and a failure leaves no partial file.
publish_file() {
  if ! ln "$1" "$2" 2>/dev/null; then
    if [ -e "$2" ] || [ -L "$2" ]; then
      echo "$2 appeared while Docker initialization was running; no changes were made." >&2
    else
      echo "Could not create $2 atomically. Check the current directory permissions and filesystem hard-link support." >&2
    fi
    return 1
  fi
}

cleanup_init() {
  rm -f "${env_temp:-}" "${password_temp:-}"
  if [ "${created_password_file:-0}" = 1 ]; then
    rm -f "$POSTGRES_ADMIN_PASSWORD_FILE"
  fi
}

write_deployment_files() {
  umask 077
  created_password_file=0
  trap cleanup_init EXIT HUP INT TERM
  if [ "$database_source" = managed ]; then
    password_temp=$(mktemp "./.postgres-admin-password.tmp.XXXXXX")
    random_secret >"$password_temp"
    chmod 600 "$password_temp"
    app_password=$(random_secret)
  fi
  env_temp=$(mktemp "./.env.tmp.XXXXXX")
  {
    printf '# Docker deployment selection. Managed by make docker-init.\n'
    printf 'COMPOSE_FILE=%s\n' "$compose_files"
    printf 'SYNAPS3_IMAGE_TAG=%s\n' "$image_tag"
    if [ -n "$domain" ]; then
      printf 'ADMIN_DOMAIN=%s\n' "$domain"
    fi
    if [ "$database_source" = managed ]; then
      printf 'POSTGRES_APP_PASSWORD=%s\n' "$app_password"
      printf 'POSTGRES_PORT=%s\n' "$postgres_port"
    fi
    printf '\n'
    cat .env.example
  } >"$env_temp"
  chmod 600 "$env_temp"

  if [ "$database_source" = managed ]; then
    publish_file "$password_temp" "$POSTGRES_ADMIN_PASSWORD_FILE" || exit 1
    created_password_file=1
  fi
  publish_file "$env_temp" "$ENV_FILE" || exit 1
  created_password_file=0
  cleanup_init
  trap - EXIT HUP INT TERM
}

init_deployment() {
  if [ -e "$ENV_FILE" ] || [ -L "$ENV_FILE" ]; then
    echo "$ENV_FILE already exists; refusing to overwrite it." >&2
    exit 1
  fi
  database_source=${DATABASE_SOURCE:-managed}
  case "$database_source" in
    managed)
      if [ -e "$POSTGRES_ADMIN_PASSWORD_FILE" ] || [ -L "$POSTGRES_ADMIN_PASSWORD_FILE" ]; then
        echo "$POSTGRES_ADMIN_PASSWORD_FILE already exists; refusing to overwrite it." >&2
        exit 1
      fi
      postgres_port=${POSTGRES_PORT:-15432}
      if ! valid_port "$postgres_port"; then
        echo "POSTGRES_PORT must be a TCP port from 1 to 65535." >&2
        exit 1
      fi
      ;;
    external) ;;
    *)
      echo "DATABASE_SOURCE must be managed or external." >&2
      exit 1
      ;;
  esac

  domain=${ADMIN_DOMAIN:-}
  if [ -n "$domain" ] && ! valid_domain "$domain"; then
    echo "ADMIN_DOMAIN must be a hostname such as admin.example.com, without a scheme, port, path, or wildcard." >&2
    exit 1
  fi

  compose_files=compose.yaml
  if [ "$database_source" = managed ]; then
    compose_files=$compose_files:compose.postgres.yaml
  fi
  image_source=${IMAGE_SOURCE:-published}
  case "$image_source" in
    published) ;;
    local) compose_files=$compose_files:compose.local.yaml ;;
    *)
      echo "IMAGE_SOURCE must be published or local." >&2
      exit 1
      ;;
  esac
  if [ -n "$domain" ]; then
    compose_files=$compose_files:compose.admin-https.yaml
  fi

  if [ "$image_source" = local ]; then
    if [ -n "${SYNAPS3_IMAGE_TAG:-}" ]; then
      echo "SYNAPS3_IMAGE_TAG applies only to the published image; IMAGE_SOURCE=local builds the image from this checkout." >&2
      exit 1
    fi
    image_tag=local
  elif [ -n "${SYNAPS3_IMAGE_TAG:-}" ]; then
    image_tag=$SYNAPS3_IMAGE_TAG
    if ! valid_image_tag "$image_tag"; then
      echo "SYNAPS3_IMAGE_TAG must be an image tag such as v1.0.0 or edge." >&2
      exit 1
    fi
    if release_tag "$image_tag"; then
      require_release_checkout "$image_tag"
    fi
  else
    require_git_checkout
    release_tags=$(checkout_release_tags)
    release_tag_count=$(printf '%s' "$release_tags" | grep -c . || true)
    if [ "$release_tag_count" -eq 0 ]; then
      echo "This checkout is not at a release tag. Check out a release, such as git checkout v1.0.0, or run make docker-init SYNAPS3_IMAGE_TAG=edge to follow the unreleased main branch." >&2
      exit 1
    fi
    if [ "$release_tag_count" -gt 1 ]; then
      echo "This checkout has several release tags: $(printf '%s' "$release_tags" | tr '\n' ' '). Choose one with make docker-init SYNAPS3_IMAGE_TAG=<tag>." >&2
      exit 1
    fi
    image_tag=$release_tags
  fi

  write_deployment_files

  if [ -n "$domain" ]; then
    echo "Created $ENV_FILE. Admin HTTPS will use https://$domain/."
  else
    echo "Created $ENV_FILE. Admin remains local at http://127.0.0.1:9090/."
  fi
  if [ "$image_source" = local ]; then
    echo "The image will be built from this checkout."
  else
    echo "The deployment will use ghcr.io/strahe/synaps3:$image_tag."
  fi
  if [ "$database_source" = managed ]; then
    echo "Managed PostgreSQL will listen on 127.0.0.1:$postgres_port; its administrator password is in $POSTGRES_ADMIN_PASSWORD_FILE."
  else
    echo "Next: set SYNAPS3_DATABASE_DSN in $ENV_FILE to your PostgreSQL connection URL."
  fi
  echo "Next: set SYNAPS3_FILECOIN_PRIVATE_KEY in $ENV_FILE before serving normal S3 traffic."
}

check_deployment() {
  docker_command=${DOCKER_COMPOSE%% *}
  command -v "$docker_command" >/dev/null 2>&1 || {
    echo "Docker CLI not found. Install Docker Engine and Docker Compose v2.24 or later." >&2
    exit 1
  }

  version=$(compose version --short 2>/dev/null || true)
  version=${version#v}
  major=${version%%.*}
  rest=${version#*.}
  minor=${rest%%.*}
  case "$major:$minor" in
    *[!0-9:]*)
      echo "Could not determine the Docker Compose version." >&2
      exit 1
      ;;
  esac
  if [ -z "$major" ] || [ -z "$minor" ] || [ "$major" -lt 2 ] || { [ "$major" -eq 2 ] && [ "$minor" -lt 24 ]; }; then
    echo "Docker Compose v2.24 or later is required; found ${version:-unknown}." >&2
    exit 1
  fi

  if [ ! -f "$ENV_FILE" ]; then
    echo "$ENV_FILE not found. Run: make docker-init" >&2
    exit 1
  fi
  mode=$(file_mode "$ENV_FILE")
  if [ "$mode" != 600 ]; then
    echo "$ENV_FILE permissions are $mode; run: chmod 600 $ENV_FILE" >&2
    exit 1
  fi

  compose_file_count=$(grep -c '^COMPOSE_FILE=' "$ENV_FILE" || true)
  if [ "$compose_file_count" -ne 1 ]; then
    echo "$ENV_FILE must contain exactly one COMPOSE_FILE entry." >&2
    exit 1
  fi
  compose_files=$(sed -n 's/^COMPOSE_FILE=//p' "$ENV_FILE" | tr -d '\r')

  image_tag_count=$(grep -Ec '^[[:space:]]*(export[[:space:]]+)?SYNAPS3_IMAGE_TAG[[:space:]]*[=:]' "$ENV_FILE" || true)
  if [ "$image_tag_count" -ne 1 ]; then
    echo "$ENV_FILE must contain exactly one SYNAPS3_IMAGE_TAG entry, such as SYNAPS3_IMAGE_TAG=v1.0.0 for the release this checkout is at." >&2
    exit 1
  fi
  image_tag=$(sed -n 's/^SYNAPS3_IMAGE_TAG=//p' "$ENV_FILE" | tr -d '\r')
  if ! valid_image_tag "$image_tag"; then
    echo "SYNAPS3_IMAGE_TAG in $ENV_FILE must be written as SYNAPS3_IMAGE_TAG=<tag> with an unquoted image tag such as v1.0.0, without spaces or comments." >&2
    exit 1
  fi
  case ":$compose_files:" in
    *:compose.local.yaml:*) ;;
    *)
      if release_tag "$image_tag"; then
        require_release_checkout "$image_tag"
      fi
      ;;
  esac

  https_enabled=0
  case ":$compose_files:" in
    *:compose.admin-https.yaml:*)
      https_enabled=1
      domain_count=$(grep -c '^ADMIN_DOMAIN=' "$ENV_FILE" || true)
      if [ "$domain_count" -ne 1 ]; then
        echo "$ENV_FILE must contain exactly one ADMIN_DOMAIN entry when Admin HTTPS is enabled." >&2
        exit 1
      fi
      domain=$(sed -n 's/^ADMIN_DOMAIN=//p' "$ENV_FILE" | tr -d '\r')
      ;;
    *) domain= ;;
  esac
  if [ "$https_enabled" = 1 ]; then
    if ! valid_domain "$domain"; then
      echo "ADMIN_DOMAIN in $ENV_FILE must be a hostname such as admin.example.com." >&2
      exit 1
    fi
  fi

  case ":$compose_files:" in
    *:compose.postgres.yaml:*)
      if [ ! -f "$POSTGRES_ADMIN_PASSWORD_FILE" ]; then
        echo "$POSTGRES_ADMIN_PASSWORD_FILE not found. It holds the managed PostgreSQL administrator password created by make docker-init." >&2
        exit 1
      fi
      mode=$(file_mode "$POSTGRES_ADMIN_PASSWORD_FILE")
      if [ "$mode" != 600 ]; then
        echo "$POSTGRES_ADMIN_PASSWORD_FILE permissions are $mode; run: chmod 600 $POSTGRES_ADMIN_PASSWORD_FILE" >&2
        exit 1
      fi
      password_count=$(grep -c '^POSTGRES_APP_PASSWORD=' "$ENV_FILE" || true)
      if [ "$password_count" -ne 1 ]; then
        echo "$ENV_FILE must contain exactly one POSTGRES_APP_PASSWORD entry." >&2
        exit 1
      fi
      ;;
    *)
      dsn_count=$(grep -c '^SYNAPS3_DATABASE_DSN=' "$ENV_FILE" || true)
      dsn_set_count=$(grep -c '^SYNAPS3_DATABASE_DSN=.' "$ENV_FILE" || true)
      if [ "$dsn_count" -ne 1 ] || [ "$dsn_set_count" -ne 1 ]; then
        echo "$ENV_FILE must contain exactly one SYNAPS3_DATABASE_DSN entry with your PostgreSQL connection URL." >&2
        exit 1
      fi
      ;;
  esac

  compose config --quiet
}

up_deployment() {
  check_deployment
  printf '%s\n' "$DOCKER_WAIT_TIMEOUT" | grep -Eq '^[1-9][0-9]*$' || {
    echo "DOCKER_WAIT_TIMEOUT must be a positive number of seconds." >&2
    exit 1
  }

  set -- up -d
  case ":$compose_files:" in
    *:compose.local.yaml:*) set -- "$@" --build ;;
  esac
  set -- "$@" --remove-orphans --wait --wait-timeout "$DOCKER_WAIT_TIMEOUT"
  compose "$@"
  compose ps
  echo "Containers are running. Run make docker-verify before using the deployment."
}

verify_deployment() {
  check_deployment
  curl_command=${CURL%% *}
  command -v "$curl_command" >/dev/null 2>&1 || {
    echo "curl is required for Docker deployment verification." >&2
    exit 1
  }
  printf '%s\n' "$DOCKER_VERIFY_ATTEMPTS" | grep -Eq '^[1-9][0-9]*$' || {
    echo "DOCKER_VERIFY_ATTEMPTS must be a positive integer." >&2
    exit 1
  }
  printf '%s\n' "$DOCKER_VERIFY_DELAY" | grep -Eq '^[0-9]+$' || {
    echo "DOCKER_VERIFY_DELAY must be a non-negative number of seconds." >&2
    exit 1
  }

  body_file=$(mktemp "${TMPDIR:-/tmp}/synaps3-health.XXXXXX")
  trap 'rm -f "$body_file"' EXIT HUP INT TERM
  # CURL intentionally supports a test command path or the standard curl binary.
  # shellcheck disable=SC2086
  local_code=$($CURL --silent --show-error --output "$body_file" --write-out '%{http_code}' --max-time 10 http://127.0.0.1:9090/healthz || true)
  local_body=$(cat "$body_file")
  if [ "$local_code" != 200 ] && [ "$local_code" != 503 ]; then
    echo "Local Admin health check failed (HTTP ${local_code:-000}). Run: make docker-logs DOCKER_SERVICE=synaps3" >&2
    exit 1
  fi
  echo "Local Admin health: $local_body"

  case "$local_body" in
    *'"status":"ok"'*) local_status=ok ;;
    *'"status":"warning"'*) local_status=warning ;;
    *'"status":"setup"'*) local_status=setup ;;
    *'"status":"unhealthy"'*)
      echo "SynapS3 is unhealthy. Run: make docker-logs DOCKER_SERVICE=synaps3" >&2
      exit 1
      ;;
    *)
      echo "Local Admin returned an unexpected health response." >&2
      exit 1
      ;;
  esac

  case ":$compose_files:" in
    *:compose.admin-https.yaml:*) ;;
    *)
      case "$local_status" in
        ok) echo "Local Admin is ready at http://127.0.0.1:9090/." ;;
        warning) echo "Local Admin is ready at http://127.0.0.1:9090/, with the warnings shown above." ;;
        *) echo "Local Admin is reachable, but SynapS3 still requires setup." ;;
      esac
      return
      ;;
  esac
  attempt=1
  https_code=000
  while [ "$attempt" -le "$DOCKER_VERIFY_ATTEMPTS" ]; do
    : >"$body_file"
    # shellcheck disable=SC2086
    https_code=$($CURL --silent --output "$body_file" --write-out '%{http_code}' --connect-timeout 5 --max-time 15 "https://$domain/healthz" || true)
    if [ "$https_code" = 200 ] || [ "$https_code" = 503 ]; then
      break
    fi
    if [ "$attempt" -lt "$DOCKER_VERIFY_ATTEMPTS" ]; then
      sleep "$DOCKER_VERIFY_DELAY"
    fi
    attempt=$((attempt + 1))
  done
  if [ "$https_code" != 200 ] && [ "$https_code" != 503 ]; then
    echo "Public Admin HTTPS is not ready (HTTP $https_code). Check DNS, ports 80/443, and: make docker-logs DOCKER_SERVICE=caddy" >&2
    exit 1
  fi

  https_body=$(cat "$body_file")
  # shellcheck disable=SC2086
  redirect=$($CURL --silent --output /dev/null --write-out '%{http_code} %{redirect_url}' --connect-timeout 5 --max-time 10 "http://$domain/" || true)
  set -- $redirect
  case "${1:-}" in
    301 | 302 | 307 | 308) ;;
    *)
      echo "HTTP does not redirect to HTTPS for $domain." >&2
      exit 1
      ;;
  esac
  case "${2:-}" in
    "https://$domain/"*) ;;
    *)
      echo "HTTP redirect target is not https://$domain/." >&2
      exit 1
      ;;
  esac

  echo "Public Admin HTTPS: $https_body"
  case "$https_body" in
    *'"status":"ok"'*) echo "SynapS3 Admin HTTPS is ready at https://$domain/." ;;
    *'"status":"warning"'*) echo "SynapS3 Admin HTTPS is ready at https://$domain/, with the warnings shown above." ;;
    *'"status":"setup"'*) echo "Admin HTTPS is ready at https://$domain/, but SynapS3 still requires setup." ;;
    *'"status":"unhealthy"'*)
      echo "Admin HTTPS is ready, but SynapS3 is unhealthy. Run: make docker-logs DOCKER_SERVICE=synaps3" >&2
      exit 1
      ;;
    *)
      echo "Admin HTTPS returned an unexpected health response." >&2
      exit 1
      ;;
  esac
}

logs_deployment() {
  printf '%s\n' "$DOCKER_LOG_TAIL" | grep -Eq '^[1-9][0-9]*$' || {
    echo "DOCKER_LOG_TAIL must be a positive integer." >&2
    exit 1
  }
  case "$DOCKER_LOG_FOLLOW" in
    0 | 1) ;;
    *)
      echo "DOCKER_LOG_FOLLOW must be 0 or 1." >&2
      exit 1
      ;;
  esac
  case "$DOCKER_SERVICE" in
    '' | synaps3 | postgres | caddy) ;;
    *)
      echo "DOCKER_SERVICE must be synaps3, postgres, caddy, or empty." >&2
      exit 1
      ;;
  esac

  set -- logs "--tail=$DOCKER_LOG_TAIL"
  if [ "$DOCKER_LOG_FOLLOW" = 1 ]; then
    set -- "$@" -f
  fi
  if [ -n "$DOCKER_SERVICE" ]; then
    set -- "$@" "$DOCKER_SERVICE"
  fi
  compose "$@"
}

command=${1:-}
case "$command" in
  check | up | verify | down | status | logs | password)
    for name in ADMIN_DOMAIN COMPOSE_FILE POSTGRES_APP_PASSWORD POSTGRES_PORT SYNAPS3_IMAGE_TAG; do
      if eval "[ \"\${$name+x}\" = x ]"; then
        echo "This command reads ADMIN_DOMAIN, COMPOSE_FILE, POSTGRES_APP_PASSWORD, POSTGRES_PORT, and SYNAPS3_IMAGE_TAG from $ENV_FILE. Unset the environment variables and retry; edit $ENV_FILE first to change the deployment." >&2
        exit 1
      fi
    done
    ;;
esac

case "$command" in
  init) init_deployment ;;
  check) check_deployment ;;
  up) up_deployment ;;
  verify) verify_deployment ;;
  down)
    compose down --remove-orphans
    echo "Containers removed. $ENV_FILE, credential files, runtime data, the PostgreSQL volume, and any certificate volumes were preserved."
    ;;
  status) compose ps ;;
  logs) logs_deployment ;;
  password) compose exec -T synaps3 cat /var/lib/synaps3/admin-initial-password ;;
  *)
    echo "Usage: $0 {init|check|up|verify|down|status|logs|password}" >&2
    exit 2
    ;;
esac

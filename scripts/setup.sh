#!/bin/bash
set -euo pipefail

# ── Helpers ──────────────────────────────────────────────
readonly RED='\033[0;31m'
readonly GREEN='\033[0;32m'
readonly BLUE='\033[0;34m'
readonly CYAN='\033[0;36m'
readonly BOLD='\033[1m'
readonly NC='\033[0m' # No Color / reset

info()    { echo -e "${BLUE}ℹ${NC}  $*"; }
success() { echo -e "${GREEN}✔${NC}  $*"; }
error()   { echo -e "${RED}✖ Error:${NC}  $*" >&2; }
step()    { echo -e "\n${BOLD}${CYAN}▶ $*${NC}"; }
header()  { echo -e "\n${BOLD}══════════════════════════════════════${NC}";
            echo -e "${BOLD}  $*${NC}";
            echo -e "${BOLD}══════════════════════════════════════${NC}\n"; }
check_cmd() {
    if ! command -v "$1" &>/dev/null; then
        error "$1 is required but not installed."
        exit 1
    fi
}
 
# ── Main ─────────────────────────────────────────────────
header "Eldritch Stalker Pipeline Setup"

# just in case the script is executed from who knows where and .env is lost forever
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

step "Check prerequisites"

check_cmd java
check_cmd sbt
check_cmd docker
check_cmd openssl

java_version=$(java -version 2>&1)
java_re='"21([.+-]|")'
if ! [[ "$java_version" =~ $java_re ]]; then
    error "Java 21 is required. Found $java_version instead."
    exit 1
fi

if ! docker compose version &>/dev/null; then
    error "'docker compose' plugin is required but not installed."
    exit 1
fi

if ! docker info &>/dev/null; then 
    error "Docker daemon is not running."
    exit 1
fi

success "All prerequisites satisfied."

step "Create .env"

if [[ -f ".env" ]]; then
    info ".env already exists. Changing nothing."
else 
    mosquitto_pswd_entropynator=$(openssl rand -hex 32)
    mosquitto_pswd_pipeline=$(openssl rand -hex 32) 
    airflow_fernet_key=$(openssl rand -base64 32 | tr '+/' '-_')

    sed \
        -e "s/MQTT_ENTROPYNATOR_PSWD=CHANGE_ME!/MQTT_ENTROPYNATOR_PSWD=${mosquitto_pswd_entropynator}/" \
        -e "s/MQTT_PIPELINE_PSWD=CHANGE_ME!/MQTT_PIPELINE_PSWD=${mosquitto_pswd_pipeline}/" \
        -e "s/POSTGRES_PASSWORD=CHANGE_ME!/POSTGRES_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/PIPELINE_PASSWORD=CHANGE_ME!/PIPELINE_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/MIGRATOR_PASSWORD=CHANGE_ME!/MIGRATOR_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/MONGO_INITDB_ROOT_PASSWORD=CHANGE_ME!/MONGO_INITDB_ROOT_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/MONGO_PIPELINE_PASSWORD=CHANGE_ME!/MONGO_PIPELINE_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/MONGO_MIGRATOR_PASSWORD=CHANGE_ME!/MONGO_MIGRATOR_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/AIRFLOW_UID=CHANGE_ME!/AIRFLOW_UID=$(id -u)/" \
        -e "s/AIRFLOW_DB_PASSWORD=CHANGE_ME!/AIRFLOW_DB_PASSWORD=$(openssl rand -hex 32)/" \
        -e "s/AIRFLOW_FERNET_KEY=CHANGE_ME!/AIRFLOW_FERNET_KEY=${airflow_fernet_key}/" \
        -e "s/AIRFLOW_SECRET_KEY=CHANGE_ME!/AIRFLOW_SECRET_KEY=$(openssl rand -hex 32)/" \
        -e "s/AIRFLOW_JWT_SECRET=CHANGE_ME!/AIRFLOW_JWT_SECRET=$(openssl rand -hex 32)/" \
        -e "s/DOCKER_GID=CHANGE_ME!/DOCKER_GID=$(stat -c '%g' /var/run/docker.sock)/" \
        .env.example > .env
    printf '\n\nUSER_ID=%s\nGROUP_ID=%s\n' "$(id -u)" "$(id -g)" >> .env

    chmod 600 .env

    success "Created .env."
fi 

set -a
# shellcheck disable=SC1091
source "$PROJECT_DIR/.env"
set +a
 
step "Create host directories"

mkdir -p \
    data/entropynator \
    infrastructure/airflow/logs

success "Host directories ready."

step "Create Mosquitto users"

MOSQUITTO_CONFIG="$PROJECT_DIR/infrastructure/mosquitto/config"

rm -f "$MOSQUITTO_CONFIG/passwd"

printf '%s\n%s\n' "$MQTT_ENTROPYNATOR_PSWD" "$MQTT_ENTROPYNATOR_PSWD" |
docker run --rm -i -v "$MOSQUITTO_CONFIG:/mosquitto/config" eclipse-mosquitto:2 \
mosquitto_passwd -c /mosquitto/config/passwd entropynator

printf '%s\n%s\n' "$MQTT_PIPELINE_PSWD" "$MQTT_PIPELINE_PSWD" |
docker run --rm -i -v "$MOSQUITTO_CONFIG:/mosquitto/config" eclipse-mosquitto:2 \
mosquitto_passwd /mosquitto/config/passwd pipeline

success "Mosquitto users 'pipeline' and 'entropynator' ready."

step "Create Mosquitto certificates"

mkdir -p "$PROJECT_DIR"/infrastructure/mosquitto/certs
MOSQUITTO_CERTS="$PROJECT_DIR/infrastructure/mosquitto/certs"

if [[ -f "$MOSQUITTO_CERTS/server.key" && -f "$MOSQUITTO_CERTS/ca.crt" && -f "$MOSQUITTO_CERTS/server.crt" && -f "$PROJECT_DIR/ca.key" ]]; then 
    info "Mosquitto certificates already exist. Changing nothing."
elif [[ -f "$MOSQUITTO_CERTS/server.key" || -f "$MOSQUITTO_CERTS/ca.crt" || -f "$MOSQUITTO_CERTS/server.crt" || -f "$PROJECT_DIR/ca.key" ]]; then 
    error "Incomplete certificate set. Remove them and retry."
    exit 1
else 
    openssl req -new -x509 -days 365 -nodes -newkey rsa:4096 -keyout ca.key -out "$MOSQUITTO_CERTS/ca.crt" -subj "/CN=local-ca"
    openssl genrsa -out "$MOSQUITTO_CERTS/server.key" 2048
    openssl req -new -key "$MOSQUITTO_CERTS/server.key" -out server.csr -subj "/CN=localhost"
    openssl x509 -req -in server.csr -CA "$MOSQUITTO_CERTS/ca.crt" -CAkey ca.key -CAcreateserial -out "$MOSQUITTO_CERTS/server.crt" -days 365 -extfile <(printf "subjectAltName=DNS:localhost,DNS:mosquitto,IP:127.0.0.1")

    openssl verify -CAfile "$MOSQUITTO_CERTS/ca.crt" "$MOSQUITTO_CERTS/server.crt"

    rm -f "$PROJECT_DIR/server.csr" "$MOSQUITTO_CERTS/ca.srl"

    chmod 644 "$MOSQUITTO_CERTS/ca.crt" "$MOSQUITTO_CERTS/server.crt"
    chmod 600 "$PROJECT_DIR/ca.key"

    success "Created Mosquitto certificates."
fi

step "Set Mosquitto files permissions"

docker run --rm \
    --user 0:0 \
    -v "$MOSQUITTO_CONFIG:/mosquitto/config" \
    -v "$MOSQUITTO_CERTS:/mosquitto/certs" \
    eclipse-mosquitto:2 \
    sh -c 'chown 1883:1883 /mosquitto/config/passwd &&
           chmod 600 /mosquitto/config/passwd &&
           chown 1883:1883 /mosquitto/certs/server.key'

success "Mosquitto files permissions set"

step "Build JARs"

(
    cd devicerino
    sbt publishLocal
)

(
    cd pipeline
    sbt assembly
)

(
    cd entropynator
    sbt assembly
)

success "All three projects built."

step "Build Docker images"

docker compose build entropynator

docker build \
    -f infrastructure/docker/Dockerfile \
    -t ed-pipeline:latest \
    .

if ! docker image inspect ed-pipeline:latest &>/dev/null; then 
    error "Docker image ed-pipeline:latest not found."
    exit 1
fi 

if ! docker image inspect ed-entropynator:latest &>/dev/null; then 
    error "Docker image ed-entropynator:latest not found."
    exit 1 
fi

success "Both Docker images built."

success "Finished setting up Eldritch Stalker"
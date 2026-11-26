#!/bin/bash
set -ueo pipefail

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

# ── Main ─────────────────────────────────────────────────
header Airflow configuration

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

set -a 
source "$PROJECT_DIR/.env"
set +a

if ! docker compose exec airflow-scheduler \
    airflow connections list | grep -q "stalking_db"; then 

    docker compose exec airflow-scheduler \
        airflow connections add stalking_db \
        --conn-uri "postgresql://pipeline:${PIPELINE_PASSWORD}@postgres:5432/stalking"

    success "Added stalking_db Airflow connection."
else 
    info "Airflow connection stalking_db already exists."
fi
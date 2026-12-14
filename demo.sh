#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

initialize() {
    if [[ ! -f .env ]]; then
        local credentials
        credentials=$(mktemp .env.XXXXXX)
        printf 'MINIO_ROOT_USER=nifi-demo\nMINIO_ROOT_PASSWORD=%s\n' "$(openssl rand -hex 24)" > "$credentials"
        mv -n -- "$credentials" .env
        rm -f -- "$credentials"
    fi
    if [[ ! -x .venv/bin/python ]]; then
        python3 -m venv .venv
    fi
}

check_docker() {
    if ! docker version --format '{{.Server.Version}}' >/dev/null; then
        echo 'Docker Desktop must be reachable from this WSL shell. Open a fresh Ubuntu terminal if group membership changed.' >&2
        exit 1
    fi
}

up() {
    check_docker
    initialize
    mkdir -p /mnt/c/nifi-demo/{input,failed}
    if ! docker image inspect nifi-demo-minio:2025-10-15 >/dev/null 2>&1; then
        docker compose build minio
    fi
    docker compose up -d --wait --wait-timeout 120
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:29092 --create --if-not-exists --topic work-orders \
        --partitions 1 --replication-factor 1
    docker compose exec -T minio sh -c '
        export MC_HOST_demo="http://${MINIO_ROOT_USER}:${MINIO_ROOT_PASSWORD}@127.0.0.1:9000"
        exec mc --config-dir /tmp/nifi-demo-mc mb --ignore-existing demo/work-orders-archive
    '
    .venv/bin/python build_flow.py up
}

# The demo's credentials come from its own .env file.
unset MINIO_ROOT_USER MINIO_ROOT_PASSWORD
case "${1:-}" in
    up) up ;;
    run) check_docker; .venv/bin/python verify_demo.py ;;
    stop)
        check_docker
        .venv/bin/python build_flow.py stop
        docker compose stop
        ;;
    *) echo "Usage: $0 {up|run|stop}" >&2; exit 2 ;;
esac

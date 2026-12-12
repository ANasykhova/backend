#!/bin/sh
set -eu

create_topic() {
    if output=$(docker compose exec -T redpanda rpk topic create "$1" -p "$2" 2>&1); then
        printf '%s\n' "$output"
    else
        case "$output" in
            *TOPIC_ALREADY_EXISTS*) printf '%s\n' "$output" ;;
            *) printf '%s\n' "$output" >&2; return 1 ;;
        esac
    fi
}

create_topic moderation.requests 3
create_topic moderation.requests.dlq 1

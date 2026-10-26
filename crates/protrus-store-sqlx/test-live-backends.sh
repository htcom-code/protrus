#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
compose_file=crates/protrus-store-sqlx/docker-compose.live-test.yml
cleanup() {
  docker compose -f "$compose_file" down --volumes --remove-orphans
}
trap cleanup EXIT INT TERM

docker compose -f "$compose_file" up -d --wait
PROTRUS_TEST_POSTGRES_SCOPE_URL='postgres://protrus_orders:protrus_orders_test@127.0.0.1:55432/protrus_test' \
  cargo test -p protrus-store-sqlx --no-default-features --features postgres --test postgres_live
PROTRUS_TEST_MYSQL_SCOPE_URL='mysql://protrus_orders:protrus_orders_test@127.0.0.1:53306/orders' \
  cargo test -p protrus-store-sqlx --no-default-features --features mysql --test mysql_live

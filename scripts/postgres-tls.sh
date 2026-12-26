#!/usr/bin/env bash
# scripts/postgres-tls.sh -- the two PostgreSQL servers tests/postgres_tls.rs
# connects to: one with TLS, under a CA made here, and one without. They listen
# on loopback only and keep everything in <dir>. No Docker, no root.
#
#   scripts/postgres-tls.sh start <dir>   make the CA, the certificates and the
#                                         servers in <dir>, which must not be
#                                         there, start them, and print
#                                         PAYDIRT_TEST_POSTGRES_TLS=<dir>
#   scripts/postgres-tls.sh stop <dir>    stop them
#
# PAYDIRT_POSTGRES_BIN is where initdb, pg_ctl and postgres are, if not on PATH;
# they need OpenSSL built in. PAYDIRT_POSTGRES_TLS_PORT (55990) is the first
# server's port and the next one is the second's.
set -o errexit -o nounset -o pipefail

[[ $# == 2 && ($1 == start || $1 == stop) ]] || { sed -n '2,16p' "$0" >&2; exit 2; }
command=$1
PATH=${PAYDIRT_POSTGRES_BIN:+$PAYDIRT_POSTGRES_BIN:}$PATH
PORT=${PAYDIRT_POSTGRES_TLS_PORT:-55990}

if [[ $command == stop ]]; then
  for name in tls plain; do
    [[ ! -f $2/$name/postmaster.pid ]] || pg_ctl -D "$2/$name" -m immediate -w stop >&2
  done
  exit
fi

mkdir "$2"
dir=$(cd "$2" && pwd)
umask 077

authority() { # <name>
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 \
    -subj "/CN=paydirt test $1" -keyout "$dir/$1.key" -out "$dir/$1.crt" 2>/dev/null
}
issue() { # <name> <common name> <extension>
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/CN=$2" -keyout "$dir/$1.key" -out "$dir/$1.csr" 2>/dev/null
  openssl x509 -req -in "$dir/$1.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
    -days 2 -extfile <(echo "$3") -out "$dir/$1.crt" 2>/dev/null
}
authority ca
authority other-ca
# localhost by name, and not by address.
issue server localhost subjectAltName=DNS:localhost
issue client by_cert extendedKeyUsage=clientAuth

for name in tls plain; do
  initdb -D "$dir/$name" -U postgres -E UTF8 --locale=C >/dev/null
  # Each role is let in one way, on the first server.
  postgres --single -D "$dir/$name" postgres >/dev/null <<'SQL'
CREATE ROLE by_plaintext LOGIN SUPERUSER
CREATE ROLE by_cert LOGIN
CREATE ROLE by_password LOGIN PASSWORD 'paydirt'
SQL
done
cat >"$dir/tls/pg_hba.conf" <<'HBA'
hostnossl all by_plaintext 127.0.0.1/32 trust
hostssl   all by_cert      127.0.0.1/32 cert
hostssl   all by_password  127.0.0.1/32 scram-sha-256
hostssl   all postgres     127.0.0.1/32 trust
HBA
cat >>"$dir/tls/postgresql.conf" <<CONF
ssl = on
ssl_cert_file = '$dir/server.crt'
ssl_key_file = '$dir/server.key'
ssl_ca_file = '$dir/ca.crt'
port = $PORT
CONF
echo "port = $((PORT + 1))" >>"$dir/plain/postgresql.conf"
for name in tls plain; do
  cat >>"$dir/$name/postgresql.conf" <<CONF
listen_addresses = '127.0.0.1'
unix_socket_directories = '$dir/$name'
shared_buffers = 16MB
fsync = off
CONF
  pg_ctl -D "$dir/$name" -l "$dir/$name.log" -w start >&2 || { cat "$dir/$name.log" >&2; exit 1; }
done
echo "$PORT" >"$dir/port"
echo "PAYDIRT_TEST_POSTGRES_TLS=$dir"

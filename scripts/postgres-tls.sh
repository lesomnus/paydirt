#!/usr/bin/env bash
# scripts/postgres-tls.sh -- the PostgreSQL servers tests/postgres_tls.rs
# connects to, on loopback only, with everything in <dir>. No Docker, no root.
#
#   tls          TLS, its certificate signed by a CA made here
#   plain        no TLS
#   self-signed  the certificate PostgreSQL's manual makes first: self-signed, a
#                CA's, its name in the common name alone
#   common-name  signed by the CA, its name in the common name alone
#
#   scripts/postgres-tls.sh start <dir>   make the CA, the certificates and the
#                                         servers in <dir>, which must not be
#                                         there, start them, and print
#                                         PAYDIRT_TEST_POSTGRES_TLS=<dir>
#   scripts/postgres-tls.sh stop <dir>    stop them
#
# initdb, pg_ctl and postgres, built with OpenSSL, are those in
# PAYDIRT_POSTGRES_BIN, on PATH, or the newest of /usr/lib/postgresql, where
# Debian and Ubuntu keep them; without them this fails. The servers' ports are
# PAYDIRT_POSTGRES_TLS_PORT (25990) and the three after it, in the order above.
set -o errexit -o nounset -o pipefail

[[ $# == 2 && ($1 == start || $1 == stop) ]] || { sed -n '2,24p' "$0" >&2; exit 2; }
command=$1
PORT=${PAYDIRT_POSTGRES_TLS_PORT:-25990}
servers=(tls plain self-signed common-name)

bin=${PAYDIRT_POSTGRES_BIN:-}
if [[ -z $bin ]] && ! command -v initdb >/dev/null; then
  bin=$(printf '%s\n' /usr/lib/postgresql/*/bin | sort -V | tail -1)
fi
PATH=${bin:+$bin:}$PATH
for tool in initdb pg_ctl postgres openssl; do
  command -v "$tool" >/dev/null || {
    echo "$0: no $tool in PAYDIRT_POSTGRES_BIN, on PATH or in /usr/lib/postgresql/*/bin" >&2
    exit 1
  }
done

if [[ $command == stop ]]; then
  for name in "${servers[@]}"; do
    [[ ! -f $2/$name/postmaster.pid ]] || pg_ctl -D "$2/$name" -m immediate -w stop >&2
  done
  exit
fi

mkdir "$2"
dir=$(cd "$2" && pwd)
umask 077

# A certificate and its key; what follows the common name is openssl's.
certificate() { # <name> <common name> [option]...
  openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=$2" \
    -keyout "$dir/$1.key" -out "$dir/$1.crt" "${@:3}" 2>"$dir/openssl.log" || {
    cat "$dir/openssl.log" >&2
    exit 1
  }
}
signed=(-CA "$dir/ca.crt" -CAkey "$dir/ca.key" -addext basicConstraints=critical,CA:FALSE)
certificate ca "paydirt test CA"
certificate other-ca "paydirt test other CA"
# localhost by name, and not by address.
certificate tls localhost "${signed[@]}" -addext subjectAltName=DNS:localhost
certificate self-signed localhost
certificate common-name localhost "${signed[@]}"
certificate client by_cert "${signed[@]}"

port=$PORT
for name in "${servers[@]}"; do
  initdb -D "$dir/$name" -U postgres -E UTF8 --locale=C >/dev/null
  # Each role is let in one way where there is TLS.
  postgres --single -D "$dir/$name" postgres >/dev/null <<'SQL'
CREATE ROLE by_plaintext LOGIN SUPERUSER
CREATE ROLE by_cert LOGIN
CREATE ROLE by_password LOGIN PASSWORD 'paydirt'
SQL
  cat >>"$dir/$name/postgresql.conf" <<CONF
port = $port
listen_addresses = '127.0.0.1'
unix_socket_directories = '$dir/$name'
shared_buffers = 16MB
fsync = off
CONF
  if [[ $name != plain ]]; then
    cat >>"$dir/$name/postgresql.conf" <<CONF
ssl = on
ssl_cert_file = '$dir/$name.crt'
ssl_key_file = '$dir/$name.key'
ssl_ca_file = '$dir/ca.crt'
CONF
    cat >"$dir/$name/pg_hba.conf" <<'HBA'
hostnossl all by_plaintext 127.0.0.1/32 trust
hostssl   all by_cert      127.0.0.1/32 cert
hostssl   all by_password  127.0.0.1/32 scram-sha-256
hostssl   all postgres     127.0.0.1/32 trust
HBA
  fi
  pg_ctl -D "$dir/$name" -l "$dir/$name.log" -w start >&2 || { cat "$dir/$name.log" >&2; exit 1; }
  port=$((port + 1))
done
echo "$PORT" >"$dir/port"
echo "PAYDIRT_TEST_POSTGRES_TLS=$dir"

#!/usr/bin/env bash
# scripts/spicedb.sh -- the SpiceDB the relation tests run on: `spicedb
# serve-testing`, a release binary pinned by version and SHA-256, on
# 127.0.0.1. No Docker, no root. serve-testing keeps a datastore of its own for
# each bearer token, so each test writes its schema and tuples into an engine
# nobody else sees.
#
#   scripts/spicedb.sh fetch <dir>   download the archive into <dir> (or keep
#                                    the one there), check it, unpack <dir>/bin
#   scripts/spicedb.sh start <dir>   fetch, start it, print PDTEST_SPICEDB=<addr>
#   scripts/spicedb.sh stop <dir>    stop it
#
# PDTEST_SPICEDB_PORT (50051) changes the gRPC port; the read-only one is the
# next.
set -o errexit -o nounset -o pipefail

VERSION=1.57.1
SHA256=2dcce08149b432448fe4d0093e630c360134c289ac824a34b3023acbe28f4c61
URL=https://github.com/authzed/spicedb/releases/download/v${VERSION}/spicedb_${VERSION}_linux_amd64.tar.gz

PORT=${PDTEST_SPICEDB_PORT:-50051}

usage="usage: spicedb.sh fetch|start|stop <dir>"
cmd=${1:?$usage}
dir=${2:?$usage}
mkdir -p "$dir"
dir=$(cd "$dir" && pwd)
archive=$dir/spicedb_${VERSION}_linux_amd64.tar.gz
bin=$dir/bin/spicedb

# The archive is kept in <dir> (CI caches it) and checked on every use; the
# binary is unpacked from it each time.
fetch() {
	[ "$(uname -sm)" = "Linux x86_64" ] || {
		echo "spicedb.sh: the pinned release is for Linux x86_64; on $(uname -sm) run a SpiceDB of your own" >&2
		exit 1
	}
	if ! { [ -f "$archive" ] && echo "$SHA256  $archive" | sha256sum -c --quiet - > /dev/null 2>&1; }; then
		rm -f "$archive"
		curl -sSfL --retry 3 -o "$archive.part" "$URL"
		echo "$SHA256  $archive.part" | sha256sum -c --quiet -
		mv "$archive.part" "$archive"
	fi
	mkdir -p "$dir/bin"
	tar -xzf "$archive" -C "$dir/bin" spicedb
}

case "$cmd" in
fetch)
	fetch
	;;
start)
	fetch
	if (exec 3<> "/dev/tcp/127.0.0.1/$PORT") 2> /dev/null; then
		echo "spicedb.sh: something already answers on 127.0.0.1:$PORT" >&2
		exit 1
	fi
	mkdir -p "$dir/run"
	setsid nohup "$bin" serve-testing --grpc-addr "127.0.0.1:$PORT" \
		--readonly-grpc-addr "127.0.0.1:$((PORT + 1))" > "$dir/run/log" 2>&1 < /dev/null &
	echo $! > "$dir/run/pid"
	for _ in $(seq 1 200); do
		(exec 3<> "/dev/tcp/127.0.0.1/$PORT") 2> /dev/null && break
		kill -0 "$(cat "$dir/run/pid")" 2> /dev/null || { cat "$dir/run/log" >&2; exit 1; }
		sleep 0.1
	done
	(exec 3<> "/dev/tcp/127.0.0.1/$PORT") 2> /dev/null || {
		echo "spicedb.sh: nothing answers on 127.0.0.1:$PORT" >&2
		cat "$dir/run/log" >&2
		exit 1
	}
	echo "PDTEST_SPICEDB=127.0.0.1:$PORT"
	;;
stop)
	if [ -s "$dir/run/pid" ]; then
		kill "$(cat "$dir/run/pid")" 2> /dev/null || true
		rm -f "$dir/run/pid"
	fi
	;;
*)
	echo "spicedb.sh: unknown command $cmd" >&2
	exit 2
	;;
esac

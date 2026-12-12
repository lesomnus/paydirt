#!/usr/bin/env bash
# scripts/versitygw.sh -- the S3 service the file store's S3 tests run on:
# Versity S3 Gateway (versitygw), a release binary pinned by version and
# SHA-256, serving a directory on 127.0.0.1. No Docker, no root. Copied from
# flob.rs's tests/versitygw.sh.
#
#   scripts/versitygw.sh fetch <dir>         download the archive into <dir> (or
#                                            keep the one there), check it,
#                                            unpack <dir>/bin
#   scripts/versitygw.sh start <dir>         fetch, start it with its data in
#                                            <dir>/data, make the bucket, print
#                                            PAYDIRT_TEST_S3=<url>
#   scripts/versitygw.sh cors <dir> <origin> let a page on <origin> PUT, GET and
#                                            HEAD the bucket's objects
#   scripts/versitygw.sh stop <dir>          stop it
#
# PAYDIRT_S3_PORT (7070), PAYDIRT_S3_BUCKET (paydirt-test) change the address
# and the bucket. The region is us-east-1 and addressing path-style. The
# credentials are fixed: the server listens on loopback only.
set -o errexit -o nounset -o pipefail

VERSION=1.12.0
SHA256=15b44981a0e50e3c96eaa44c416b396a12122fe3f625e71f2db1c26cf36d508e
URL=https://github.com/versity/versitygw/releases/download/v${VERSION}/versitygw_v${VERSION}_Linux_x86_64.tar.gz

KEY=paydirttestkey
SECRET=paydirttestsecret0123456789
PORT=${PAYDIRT_S3_PORT:-7070}
BUCKET=${PAYDIRT_S3_BUCKET:-paydirt-test}

usage="usage: versitygw.sh fetch|start|stop <dir>, versitygw.sh cors <dir> <origin>"
cmd=${1:?$usage}
dir=${2:?$usage}
mkdir -p "$dir"
dir=$(cd "$dir" && pwd)
archive=$dir/versitygw_v${VERSION}_Linux_x86_64.tar.gz
bin=$dir/bin/versitygw

# The archive is kept in <dir> (CI caches it) and checked on every use; the
# binary is unpacked from it each time.
fetch() {
	[ "$(uname -sm)" = "Linux x86_64" ] || {
		echo "versitygw.sh: the pinned release is for Linux x86_64; on $(uname -sm) run a versitygw of your own" >&2
		exit 1
	}
	if ! { [ -f "$archive" ] && echo "$SHA256  $archive" | sha256sum -c --quiet - > /dev/null 2>&1; }; then
		rm -f "$archive"
		curl -sSfL --retry 3 -o "$archive.part" "$URL"
		echo "$SHA256  $archive.part" | sha256sum -c --quiet -
		mv "$archive.part" "$archive"
	fi
	mkdir -p "$dir/bin"
	tar -xzf "$archive" -C "$dir/bin" --strip-components=1 "versitygw_v${VERSION}_Linux_x86_64/versitygw"
}

# A request signed by curl (SigV4, us-east-1) to the bucket: `s3 PUT [query] [curl args...]`.
s3() {
	local method=$1 query=$2
	shift 2
	curl -sS -o "$dir/run/answer" -w '%{http_code}' -X "$method" \
		--aws-sigv4 "aws:amz:us-east-1:s3" --user "$KEY:$SECRET" "$@" \
		"http://127.0.0.1:$PORT/$BUCKET$query"
}

case "$cmd" in
fetch)
	fetch
	;;
start)
	fetch
	if curl -s -o /dev/null -m 1 "http://127.0.0.1:$PORT/"; then
		echo "versitygw.sh: something already answers on 127.0.0.1:$PORT" >&2
		exit 1
	fi
	mkdir -p "$dir/data/posix" "$dir/data/iam" "$dir/run"
	ROOT_ACCESS_KEY=$KEY ROOT_SECRET_KEY=$SECRET \
		setsid nohup "$bin" --quiet --port "127.0.0.1:$PORT" --iam-dir "$dir/data/iam" \
		posix "$dir/data/posix" > "$dir/run/log" 2>&1 < /dev/null &
	echo $! > "$dir/run/pid"
	for _ in $(seq 1 100); do
		code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "http://127.0.0.1:$PORT/" || true)
		[ "$code" != 000 ] && break
		kill -0 "$(cat "$dir/run/pid")" 2>/dev/null || { cat "$dir/run/log" >&2; exit 1; }
		sleep 0.1
	done
	code=$(s3 PUT "" -H "x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
	case "$code" in
	200 | 409) ;;
	*)
		echo "versitygw.sh: making the bucket: $code" >&2
		cat "$dir/run/log" >&2
		exit 1
		;;
	esac
	echo "PAYDIRT_TEST_S3=http://$KEY:$SECRET@127.0.0.1:$PORT/$BUCKET"
	;;
cors)
	origin=${3:?$usage}
	mkdir -p "$dir/run"
	# What a page's file client sends straight to the bucket, and reads back.
	body="<CORSConfiguration><CORSRule><AllowedOrigin>$origin</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedMethod>HEAD</AllowedMethod><AllowedHeader>content-type</AllowedHeader><AllowedHeader>if-none-match</AllowedHeader><AllowedHeader>x-amz-checksum-sha256</AllowedHeader><ExposeHeader>ETag</ExposeHeader></CORSRule></CORSConfiguration>"
	md5=$(printf '%s' "$body" | openssl dgst -md5 -binary | base64)
	sha=$(printf '%s' "$body" | sha256sum | cut -d' ' -f1)
	code=$(s3 PUT "?cors" -H "content-md5: $md5" -H "x-amz-content-sha256: $sha" \
		-H "content-type: application/xml" --data-binary "$body")
	[ "$code" = 200 ] || {
		echo "versitygw.sh: setting the bucket's CORS: $code" >&2
		cat "$dir/run/answer" >&2
		exit 1
	}
	;;
stop)
	if [ -s "$dir/run/pid" ]; then
		kill "$(cat "$dir/run/pid")" 2>/dev/null || true
		rm -f "$dir/run/pid"
	fi
	;;
*)
	echo "versitygw.sh: unknown command $cmd" >&2
	exit 2
	;;
esac

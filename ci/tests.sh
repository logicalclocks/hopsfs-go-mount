#!/bin/bash
# tests.sh
#
# Runs the hopsfs-go-mount tests, FUSE included, inside the container that
# hopsfs-standalone's ci/hopsfs-ci.sh test --fuse starts next to a running
# HopsFS standalone (see the Jenkinsfile), which sets NAMENODE_ADDRESS and
# runs this as root. Builds against the hopsfs-go-client checkout in
# ./hopsfs-go-client through a go.work: master calls client APIs newer than
# the release go.mod pins.

set -euo pipefail

apt-get update -qq
apt-get install -y -qq --no-install-recommends fuse3 >/dev/null

export GOTOOLCHAIN=local
# The copied checkout belongs to the Jenkins user, not root; without this git
# refuses it and go cannot stamp VCS information into the build.
git config --global --add safe.directory '*'

mock_version="$(sed -n 's|^[[:space:]]*github.com/golang/mock \(v[^ ]*\).*|\1|p' go.mod | head -1)"
[ -n "$mock_version" ] || { echo "no github.com/golang/mock requirement in go.mod" >&2; exit 1; }
GOBIN=/usr/local/bin go install "github.com/golang/mock/mockgen@$mock_version"

# Outside the checkout, so the go.work never shows up in it.
src="$(pwd)"
mkdir -p /tmp/gowork
(cd /tmp/gowork && go work init "$src" "$src/hopsfs-go-client")
export GOWORK=/tmp/gowork/go.work

make -s mock

# The tests write fixed paths into the root of HopsFS, so they connect as the
# standalone's superuser.
export HADOOP_USER_NAME=root
mapfile -t packages < <(go list ./... | grep -v cmd)
# The outer timeout ends a run whose go test hangs past its own timeout in a
# FUSE request it serves itself.
timeout -k 2m 50m go test -count=1 -p 1 -v -timeout 45m "${packages[@]}"

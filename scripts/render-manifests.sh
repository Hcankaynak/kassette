#!/bin/sh
# Render deploy/manifests/*.yaml from the Helm chart (needs helm on PATH).
set -eu
cd "$(dirname "$0")/.."
CHART=deploy/helm/kassette
OUT=deploy/manifests
KUBE=1.31.0
mkdir -p "$OUT"

header() { # $1 = values description, $2 = extra secret lines, $3 = file, $4 = version note
	cat <<EOF
# Kassette plain Kubernetes manifests, rendered from deploy/helm/kassette
# ($1). Regenerate with: make manifests
#
#   kubectl create namespace kassette
#   kubectl -n kassette create secret generic kassette-auth \\
#     --from-literal=KASSETTE_SECRET_KEY="\$(openssl rand -base64 32)"
$2#   kubectl -n kassette apply -f $3
#
# Needs Kubernetes >= 1.29$4. See docs/kubernetes.md.
EOF
}

{
	header "default values, auth.existingSecret=kassette-auth" "" kassette.yaml ""
	helm template kassette "$CHART" --namespace kassette --kube-version "$KUBE" \
		--set auth.existingSecret=kassette-auth
} >"$OUT/kassette.yaml"

{
	header "litestream.enabled=true, auth.existingSecret=kassette-auth, litestream.replica.existingSecret=kassette-litestream" \
		"#   kubectl -n kassette create secret generic kassette-litestream \\
#     --from-literal=LITESTREAM_ACCESS_KEY_ID=... --from-literal=LITESTREAM_SECRET_ACCESS_KEY=...
#   # edit the replica url / endpoint in the kassette-litestream ConfigMap below
" kassette-litestream.yaml " (the Litestream sidecar is a native sidecar)"
	helm template kassette "$CHART" --namespace kassette --kube-version "$KUBE" \
		--set auth.existingSecret=kassette-auth \
		--set litestream.enabled=true \
		--set litestream.replica.existingSecret=kassette-litestream
} >"$OUT/kassette-litestream.yaml"

echo "wrote $OUT/kassette.yaml $OUT/kassette-litestream.yaml"

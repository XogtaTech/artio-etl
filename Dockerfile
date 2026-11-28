# artio-etl as a container: a static binary on a scratch base, nothing else.
#
# This is the job a Artio Orchestra agent runs as a pod on EKS, GKE or AKS: pull the
# pipeline definition, run it with the inherited business day, push metrics
# and lineage, exit. No shell, no package manager, no runtime; the image is
# the binary and the certificate bundle it needs to reach a catalog over TLS.
#
# The build context is the directory above this repository, because go.mod
# replaces the secrets module with its sibling checkout (../artio-ingest/artio-secrets):
#
#   cd .. && docker build -f artio-etl/Dockerfile -t artio-etl:local .
#   docker run --rm artio-etl:local validate --file /pipelines/x.pipeline.json

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETARCH
WORKDIR /src
RUN apk add --no-cache ca-certificates git
COPY artio-ingest/artio-secrets /src/artio-ingest/artio-secrets
# The patched iceberg-go go.mod replaces the upstream with: without it the
# module cannot resolve and the image cannot be built at all.
COPY artio-ingest/third_party/iceberg-go /src/artio-ingest/third_party/iceberg-go
COPY artio-etl /src/artio-etl
WORKDIR /src/artio-etl
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH:-amd64} go build -trimpath -ldflags="-s -w" -o /out/artio-etl ./cmd/artio-etl

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/artio-etl /artio-etl
# Pipelines, catalogs and connections are mounted or pulled at run time;
# credentials arrive as environment from the pod's secrets, never in the image.
WORKDIR /work

# uid 65532 (nonroot), matching artio-keyring/deploy/Dockerfile and
# artio-custody/deploy/Dockerfile, which are also FROM scratch. This one had
# no USER and so ran as uid 0 — on the component that processes customer rows
# on a cluster.
#
# Root in a container is not itself a breach; what it does is remove a layer.
# Every container escape and every hostPath mistake is worse from uid 0, and
# without it a cluster cannot enforce runAsNonRoot on this workload at all.
#
# /work is the working directory and the spill and warehouse paths are given
# at run time, so anything this uid must write to has to be mounted writable
# by it — a volume with fsGroup 65532, or an emptyDir.
USER 65532:65532
ENTRYPOINT ["/artio-etl"]

# artio-etl as a container: a static binary on a scratch base, nothing else.
#
# This is the job a Artio Orchestra agent runs as a pod on EKS, GKE or AKS: pull the
# pipeline definition, run it with the inherited business day, push metrics
# and lineage, exit. No shell, no package manager, no runtime; the image is
# the binary and the certificate bundle it needs to reach a catalog over TLS.
#
# The build context is this repository. go.mod requires artio-ingest's
# libraries and its iceberg-go fork by version, so nothing beside it is needed:
#
#   docker build -t artio-etl:local .
#   docker run --rm artio-etl:local validate --file /pipelines/x.pipeline.json

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETARCH
WORKDIR /src
# Build stage only: the CA bundle and git for module downloads. Alpine drops
# superseded package versions, so a pin would break the build, not fix it.
# hadolint ignore=DL3018
RUN apk add --no-cache ca-certificates git
COPY go.mod go.sum ./
RUN go mod download
COPY . .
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
# A batch job, not a service: it runs a pipeline and exits, so there is
# nothing to probe while it runs and no shell in scratch to probe with.
HEALTHCHECK NONE
ENTRYPOINT ["/artio-etl"]

# snook-etl as a container: a static binary on a scratch base, nothing else.
#
# This is the job a Raaga agent runs as a pod on EKS, GKE or AKS: pull the
# pipeline definition, run it with the inherited business day, push metrics
# and lineage, exit. No shell, no package manager, no runtime; the image is
# the binary and the certificate bundle it needs to reach a catalog over TLS.
#
# The build context is the directory above this repository, because go.mod
# replaces the secrets module with its sibling checkout (../snook/snook-secrets):
#
#   cd .. && docker build -f snooketl/Dockerfile -t snook-etl:local .
#   docker run --rm snook-etl:local validate --file /pipelines/x.pipeline.json

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETARCH
WORKDIR /src
RUN apk add --no-cache ca-certificates git
COPY snook/snook-secrets /src/snook/snook-secrets
# The patched iceberg-go go.mod replaces the upstream with: without it the
# module cannot resolve and the image cannot be built at all.
COPY snook/third_party/iceberg-go /src/snook/third_party/iceberg-go
COPY snooketl /src/snooketl
WORKDIR /src/snooketl
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH:-amd64} go build -trimpath -ldflags="-s -w" -o /out/snook-etl ./cmd/snook-etl

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/snook-etl /snook-etl
# Pipelines, catalogs and connections are mounted or pulled at run time;
# credentials arrive as environment from the pod's secrets, never in the image.
WORKDIR /work
ENTRYPOINT ["/snook-etl"]

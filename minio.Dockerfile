FROM golang:1.24-bookworm AS build
RUN --mount=type=cache,id=saas-minio-go-mod,target=/go/pkg/mod,sharing=locked \
    --mount=type=cache,id=saas-minio-go-build,target=/root/.cache/go-build,sharing=locked \
    GOMAXPROCS=3 GOBIN=/out go install github.com/minio/minio@v0.0.0-20250422221226-0d7408fc9969
RUN --mount=type=cache,id=saas-minio-go-mod,target=/go/pkg/mod,sharing=locked \
    --mount=type=cache,id=saas-minio-go-build,target=/root/.cache/go-build,sharing=locked \
    GOMAXPROCS=3 GOBIN=/out go install github.com/minio/mc@v0.0.0-20250416181326-b00526b153a3

FROM debian:bookworm-slim AS server
COPY --from=build /out/minio /usr/local/bin/minio
ENTRYPOINT ["minio"]

FROM debian:bookworm-slim AS client
COPY --from=build /out/mc /usr/local/bin/mc
ENTRYPOINT ["mc"]

# Expects the binary built by `make docker-build`.
FROM gcr.io/distroless/static:nonroot
COPY bin/linux/manager /manager
USER 65532:65532
ENTRYPOINT ["/manager"]

# Expects the binary built by `make demo-build`.
FROM gcr.io/distroless/static:nonroot
COPY bin/linux/demo /demo
USER 65532:65532
ENTRYPOINT ["/demo"]

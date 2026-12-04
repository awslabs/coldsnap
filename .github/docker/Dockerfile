# syntax=docker/dockerfile:1
# coldsnap from the release's static musl binaries: no shell, no libc, only
# the binary and a CA bundle, which rustls reads from the system trust store.
# Built by .github/workflows/static-release.yml with a context directory
# holding coldsnap-<version>-linux-<arch>; it does not compile coldsnap.

# Only its CA bundle is used, so pull it for the build platform; nothing here runs.
FROM --platform=$BUILDPLATFORM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS certs

FROM scratch
ARG TARGETARCH
COPY --link --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --link --chmod=0755 coldsnap-*-linux-${TARGETARCH} /coldsnap
USER 65532:65532
ENTRYPOINT ["/coldsnap"]

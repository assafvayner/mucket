# syntax=docker/dockerfile:1
FROM rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS build

RUN apt-get update \
    && apt-get install -y --no-install-recommends musl-tools \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add "$(uname -m)-unknown-linux-musl"

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY conformance conformance
COPY bench bench
COPY vendor vendor

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    set -eux; \
    arch="$(uname -m)"; \
    target="${arch}-unknown-linux-musl"; \
    export "CC_$(echo "${target}" | tr - _)=musl-gcc"; \
    cargo build --release --locked -p mucket --target "${target}"; \
    mkdir -p /rootfs/usr/local/bin /rootfs/data; \
    chmod 0700 /rootfs/data; \
    cp "target/${target}/release/mucket" /rootfs/usr/local/bin/mucket; \
    if readelf -lW /rootfs/usr/local/bin/mucket | grep -q 'program interpreter'; then \
        echo "mucket is dynamically linked" >&2; exit 1; \
    fi; \
    if readelf -dW /rootfs/usr/local/bin/mucket | grep -q NEEDED; then \
        echo "mucket needs shared libraries" >&2; exit 1; \
    fi

FROM scratch

LABEL org.opencontainers.image.title="Mucket" \
      org.opencontainers.image.description="Small single-node S3-compatible object store" \
      org.opencontainers.image.source="https://github.com/assafvayner/mucket"

COPY --from=build /rootfs/usr/local/bin/mucket /usr/local/bin/mucket
COPY --from=build --chown=10001:10001 /rootfs/data /data
COPY docker/mucket.toml /etc/mucket/mucket.toml

USER 10001:10001
VOLUME /data
EXPOSE 9000 9001
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --start-interval=1s --retries=3 \
    CMD ["/usr/local/bin/mucket", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/mucket"]

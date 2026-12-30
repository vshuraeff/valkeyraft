# Build from the workspace root. COPY preserves source timestamps, so Cargo once
# reused another checkout's binary from a shared target cache. Keep target local
# to this build and check the commit in the running binary (ci/image.sh). The
# registry cache is safe to share: Cargo.lock holds the checksum of each crate.
FROM rust:1.100@sha256:d8efef4176c256ac3b3a94cb964ce570e37906df5a818b4e8a0993a886b5932f AS build
WORKDIR /src
COPY . .
ARG VR_COMMIT=unknown
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo fetch --locked \
    && cargo build --offline --release --locked -p valkeyraft-server --bin valkeyraft \
    && mv target/release/valkeyraft /usr/local/bin/valkeyraft \
    && rm -rf target
RUN --network=none --mount=type=cache,target=/usr/local/cargo/registry \
    bash ci/notices.sh > /LICENSE-CRATES \
    && bash ci/notices.sh --check /LICENSE-CRATES

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS debian
# What the image takes from Debian, with the licences and with the entries that an SBOM lists.
# The runbook relies on sync for the errors of a disk, and the one of busybox reports none.
RUN set -eu; \
    lib=/usr/lib/x86_64-linux-gnu; doc=/usr/share/doc; status=/out/var/lib/dpkg/status.d; \
    mkdir -p /out/lib64 "/out$lib" /out/usr/local/bin "$status"; \
    cp -L /lib64/ld-linux-x86-64.so.2 /out/lib64/; \
    cp -L "$lib/libc.so.6" "$lib/libm.so.6" "$lib/libgcc_s.so.1" "/out$lib/"; \
    cp /usr/bin/sync /out/usr/local/bin/; \
    for package in libc6 libgcc-s1 coreutils; do \
        mkdir -p "/out$doc/$package"; \
        cp -L "$doc/$package/copyright" "/out$doc/$package/"; \
        dpkg-query --status "$package" >"$status/$package"; \
    done; \
    cp -a /usr/share/common-licenses /out/usr/share/

# The memory limits count on the allocator of glibc (docs/decisions.md B4), and the runbook needs a shell and
# file tools in this image. So Alpine gets the libraries of the program beside its own musl.
FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
ARG VR_COMMIT=unknown
LABEL org.opencontainers.image.title="ValkeyRaft" \
      org.opencontainers.image.source="https://github.com/vshuraeff/valkeyraft" \
      org.opencontainers.image.revision="$VR_COMMIT" \
      org.opencontainers.image.licenses="MIT AND BSD-3-Clause"
COPY LICENSE NOTICE /usr/share/doc/valkeyraft/
COPY licenses /usr/share/doc/valkeyraft/licenses
COPY --from=build /LICENSE-CRATES /usr/share/doc/valkeyraft/
COPY --from=debian /out /
COPY --from=build /usr/local/bin/valkeyraft /usr/local/bin/valkeyraft
RUN addgroup -g 10001 valkeyraft \
    && adduser -S -D -H -u 10001 -G valkeyraft valkeyraft \
    && install -d -o 10001 -g 10001 /data \
    && valkeyraft --version
USER 10001:10001
STOPSIGNAL SIGTERM
# glibc raises this size with each large block that is freed, and keeps what is smaller (docs/decisions.md B4)
ENV MALLOC_MMAP_THRESHOLD_=131072
ENTRYPOINT ["valkeyraft"]
CMD ["--config", "/etc/valkeyraft/node.toml"]

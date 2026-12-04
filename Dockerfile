# Production image for vestibule.
#
# The builder stage installs every native build dependency (Pingora pulls in
# aws-lc-rs and zlib-ng, both of which compile bundled C code through CMake).
# The final binary is linked against musl so the runtime stage can use the
# fully static distroless image.

FROM rust:1.100.0-trixie AS builder

# CMake builds aws-lc-sys and libz-ng-sys; Perl is used by parts of the
# aws-lc build; musl-tools provides the static C toolchain for the musl target.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends cmake musl-tools perl \
    && rm -rf /var/lib/apt/lists/*

RUN rustup target add x86_64-unknown-linux-musl

ENV CARGO_INCREMENTAL=0 \
    CARGO_TERM_COLOR=always \
    CC_x86_64_unknown_linux_musl=musl-gcc \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=musl-gcc

WORKDIR /build

# Compile third-party dependencies in their own layer so source-only changes
# do not invalidate the expensive native builds.
#
# The throwaway stub main.rs references none of the direct dependencies, so
# Cargo's manifest lint `cargo::unused_dependencies` (warn by default; a cargo
# lint, untouched by RUSTFLAGS/-D warnings) would fire for every one of them.
# That is a false positive of the caching trick, not a hygiene problem — the
# real gate for dead dependencies is `cargo machete`. The lint override is
# appended to the manifest for this layer only; the COPY below restores the
# pristine Cargo.toml before the real build, so the override never reaches the
# shipped artifact. Self-maintaining: adding a dependency needs no Dockerfile
# change.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && printf 'fn main() {}\n' > src/main.rs \
    && printf '\n[lints.cargo]\nunused_dependencies = "allow"\n' >> Cargo.toml \
    && cargo build --release --locked --target x86_64-unknown-linux-musl \
        --bin vestibule \
    && rm -rf src

# Restore the unmodified manifest (drops the warming layer's lint override)
# and copy the real sources. The build context excludes tests/ (see
# .dockerignore); only the application sources are copied into the image.
COPY Cargo.toml Cargo.lock ./
COPY src ./src

# Force the package targets to rebuild after the source copy while keeping the
# dependency artifacts from the previous layer.
# --bin vestibule in both cargo build invocations keeps the warming layer
# compiling exactly the target set of the real build, even if the package
# later grows examples, benches or a second binary.
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --locked --target x86_64-unknown-linux-musl \
        --bin vestibule \
    && strip --strip-all \
        /build/target/x86_64-unknown-linux-musl/release/vestibule

# Create the default Ingestion Queue directory with nonroot ownership. The
# application runs with this as its working directory, so the default
# `queue.dir: queue` resolves to a writable path. The explicit queue/
# subdirectory lets Compose initialize a named volume with nonroot ownership.
RUN mkdir -p /out/var/lib/vestibule/queue \
    && touch /out/var/lib/vestibule/.keep \
    && touch /out/var/lib/vestibule/queue/.keep

FROM gcr.io/distroless/static-debian13:nonroot

COPY --from=builder --chown=65532:65532 \
    /build/target/x86_64-unknown-linux-musl/release/vestibule \
    /usr/local/bin/vestibule
COPY --from=builder --chown=65532:65532 \
    /out/var/lib/vestibule \
    /var/lib/vestibule

# The default queue directory and the working directory for relative paths.
WORKDIR /var/lib/vestibule

USER nonroot:nonroot

# Data Plane and Admin Plane ports from the default configuration. Actual
# listeners are controlled by server.data_plane_addr / server.admin_addr.
EXPOSE 8080 8081

STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/vestibule"]
CMD ["--config", "/etc/vestibule/config.yaml"]

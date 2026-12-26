# Alpine builds against musl, so the binary is static and needs no libraries at run time.
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
# Named in Cargo.toml, so Cargo wants them to be there.
COPY benches benches
RUN cargo build --release --locked && mkdir /data

# No shell or package manager: only certificates, time zones and a user.
FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.source="https://github.com/marshalyard/pointsman" \
      org.opencontainers.image.description="A config-driven CloudEvents router" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"
COPY LICENSE-MIT LICENSE-APACHE /usr/share/doc/pointsman/
COPY --from=build /src/target/release/pointsman /usr/local/bin/pointsman
# A volume mounted here takes this owner, so that it can be written to.
COPY --from=build --chown=65532:65532 /data /var/lib/pointsman
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/pointsman"]
CMD ["run", "/etc/pointsman/config.yaml"]

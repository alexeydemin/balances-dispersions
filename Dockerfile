FROM rust:1.100-slim-trixie AS build
WORKDIR /app
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked && cp target/release/balances target/release/fake_apis /

FROM debian:trixie-slim
COPY --from=build /balances /fake_apis /
USER nobody
EXPOSE 8080
CMD ["/balances"]

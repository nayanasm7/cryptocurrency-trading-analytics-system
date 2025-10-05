FROM rust:latest as builder
WORKDIR /usr/src/app

COPY Cargo.toml ./
COPY src ./src

RUN cargo build --release

FROM debian:bullseye-slim
WORKDIR /usr/src/app
COPY --from=builder /usr/src/app/target/release/rust-rsi .
CMD ["./rust-rsi"]

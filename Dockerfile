FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked

FROM scratch
COPY --from=build /src/target/release/celery-stalk /celery-stalk
USER 65534:65534
EXPOSE 9808
ENTRYPOINT ["/celery-stalk"]

# The image recipe of the workers in this repository. Build context: the repository root.
#   docker build -f conformance/worker/Dockerfile -t <tag> .
#   docker build -f conformance/worker/Dockerfile --build-arg PACKAGE=example-pipeline-worker -t <tag> .
FROM rust:1.100.1-bookworm AS build
ARG PACKAGE=cello-sdk-rs-conformance-worker
ENV RUSTUP_TOOLCHAIN=1.100.1
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p "$PACKAGE" && cp "target/release/$PACKAGE" /worker

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /worker /worker
ENTRYPOINT ["/worker"]

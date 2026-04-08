FROM rust:1.86 as build
WORKDIR /src
COPY . .
RUN cargo build -p cli --release

FROM debian:bookworm-slim
RUN useradd -m -u 10001 fozzy
WORKDIR /var/lib/fozzyledgerdb
COPY --from=build /src/target/release/cli /usr/local/bin/cli
USER fozzy
EXPOSE 3100 3200
ENTRYPOINT ["/usr/local/bin/cli"]
CMD ["--dir","/var/lib/fozzyledgerdb","serve-api","--tcp-addr","0.0.0.0:3100","--http-addr","0.0.0.0:3200","--structured-logs"]

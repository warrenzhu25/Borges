FROM debian:sid-slim
RUN mkdir -p /data/wal /data/obj /data/meta
COPY target/release/borges-broker /usr/local/bin/borges-broker
EXPOSE 9092
ENTRYPOINT ["/usr/local/bin/borges-broker"]
CMD ["serve", "--listen", "0.0.0.0:9092", "--wal-path", "/data/wal/broker.wal"]

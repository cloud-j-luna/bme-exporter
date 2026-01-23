FROM gcr.io/distroless/static-debian12:nonroot

COPY bme-exporter /usr/local/bin/bme-exporter

EXPOSE 9090

ENTRYPOINT ["/usr/local/bin/bme-exporter"]

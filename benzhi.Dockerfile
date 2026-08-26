FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /metricsd ./cmd/metricsd

FROM gcr.io/distroless/static-debian12
COPY --from=build /metricsd /metricsd
EXPOSE 8234
ENTRYPOINT ["/metricsd"]

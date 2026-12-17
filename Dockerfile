FROM golang:1.25-bookworm AS build

WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY} GOTOOLCHAIN=local CGO_ENABLED=0

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN mkdir -p /out \
    && go build -mod=readonly -trimpath -o /out/trade-ingest ./cmd/ingest \
    && go build -mod=readonly -trimpath -o /out/trade-aggregate ./cmd/aggregate

FROM scratch
COPY --from=build /out/trade-ingest /usr/local/bin/trade-ingest
COPY --from=build /out/trade-aggregate /usr/local/bin/trade-aggregate
USER 65532:65532

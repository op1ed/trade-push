FROM golang:1.25-bookworm AS source

WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY} GOTOOLCHAIN=local CGO_ENABLED=0

COPY go.mod go.sum ./
RUN go mod download

COPY . .

FROM source AS grpc-build
RUN mkdir -p /out \
    && go build -mod=readonly -trimpath -o /out/trade-ingest-grpc ./cmd/ingest-grpc \
    && go build -mod=readonly -trimpath -o /out/trade-aggregate-grpc ./cmd/aggregate-grpc

FROM scratch AS grpc
COPY --from=grpc-build /out/trade-ingest-grpc /usr/local/bin/trade-ingest-grpc
COPY --from=grpc-build /out/trade-aggregate-grpc /usr/local/bin/trade-aggregate-grpc
USER 65532:65532

FROM source AS display-build
RUN mkdir -p /out \
    && go build -mod=readonly -trimpath -o /out/trade-display ./cmd/display

FROM scratch AS display
COPY --from=display-build /out/trade-display /usr/local/bin/trade-display
USER 65532:65532

FROM source AS mock-build
RUN mkdir -p /out \
    && go build -mod=readonly -trimpath -o /out/trade-mock ./cmd/mock

FROM scratch AS mock
COPY --from=mock-build /out/trade-mock /usr/local/bin/trade-mock
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/trade-mock"]

FROM source AS build
RUN mkdir -p /out \
    && go build -mod=readonly -trimpath -o /out/trade-ingest ./cmd/ingest \
    && go build -mod=readonly -trimpath -o /out/trade-aggregate ./cmd/aggregate

FROM scratch
COPY --from=build /out/trade-ingest /usr/local/bin/trade-ingest
COPY --from=build /out/trade-aggregate /usr/local/bin/trade-aggregate
USER 65532:65532

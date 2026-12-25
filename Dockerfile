FROM golang:1.27 AS go
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

FROM go AS build
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags="-s -w" -o /payout-replay .

# The program alone, for real use: docker build --target receiver
FROM gcr.io/distroless/static-debian12:nonroot AS receiver
COPY --from=build /payout-replay /payout-replay
ENTRYPOINT ["/payout-replay"]
CMD ["serve", "-ops-addr=:9000"]

# The default image runs the demo, tests, drill or benchmark with the PostgreSQL version they were written against.
FROM postgres:19-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY --from=go /usr/local/go /usr/local/go
COPY --from=go --chown=postgres /go /go
ENV PATH=/usr/local/go/bin:$PATH PG_BIN=/usr/lib/postgresql/16/bin HOME=/tmp GOPATH=/go GOCACHE=/go/cache GOFLAGS=-buildvcs=false GOTOOLCHAIN=local
WORKDIR /src
COPY . .
USER postgres
RUN go vet -tags=integration ./...
ENTRYPOINT ["python3", "scripts/local.py"]
CMD ["demo"]

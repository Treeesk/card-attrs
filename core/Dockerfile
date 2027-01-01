FROM golang:1.27-alpine AS deps
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY proto ./proto

FROM deps AS test
RUN apk add --no-cache gcc musl-dev
COPY internal/dataset ./internal/dataset
COPY core ./core
RUN go vet ./core/... && go test -race -count=1 ./core/...

FROM deps AS build
COPY core ./core
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/core ./core \
 && mkdir -p /out/snapshots

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/core /app/core
COPY --from=build --chown=65532:65532 /out/snapshots/ /data/snapshots/
EXPOSE 9090
ENTRYPOINT ["/app/core"]

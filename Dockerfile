FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /server .

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /server /server
EXPOSE 4317
# Flags passed to `docker run` are added to these; a repeated flag overrides.
ENTRYPOINT ["/server", "-listenAddr=0.0.0.0:4317"]

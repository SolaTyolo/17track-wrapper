# syntax=docker/dockerfile:1
# Public image: ccr.ccs.tencentyun.com/solat/tracking:<tag>
# Manual publish: GitHub Actions → Release
# Default bases are CCR mirrors of the public golang / alpine images (mainland pull).
# Override with --build-arg GOLANG_IMAGE=golang:1.26-alpine ALPINE_IMAGE=alpine:3.20
ARG GOLANG_IMAGE=ccr.ccs.tencentyun.com/solat/golang:1.26-alpine
ARG ALPINE_IMAGE=ccr.ccs.tencentyun.com/solat/alpine:3.20

FROM ${GOLANG_IMAGE} AS build
WORKDIR /src

# Mainland networks often time out on proxy.golang.org; allow override at build time.
ARG GOPROXY=https://goproxy.cn,direct
ARG GOSUMDB=sum.golang.google.cn
ENV GOPROXY=${GOPROXY} GOSUMDB=${GOSUMDB}

RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/tracking ./cmd/tracking

FROM ${ALPINE_IMAGE}

RUN apk add --no-cache ca-certificates wget \
 && adduser -D -H -u 10001 appuser

WORKDIR /app
COPY --from=build /out/tracking /app/tracking
# One binary; invoked as tracking-worker it defaults to TRACKING_ROLE=worker.
RUN ln -s tracking /app/tracking-worker && chown -R appuser:appuser /app

ENV HTTP_ADDR=:8092
EXPOSE 8092
USER appuser
CMD ["/app/tracking"]

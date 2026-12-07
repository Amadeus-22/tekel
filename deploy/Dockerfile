# syntax=docker/dockerfile:1

# ---- build ------------------------------------------------------------------
FROM golang:1.24-bookworm AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/tekel ./cmd/tekel \
 && mkdir -p /out/var/lib/tekel/data

# ---- gnokey -----------------------------------------------------------------
# Signs the Gno price reports (TEKEL_GNO_REALM; idle otherwise). Built from the
# gno commit in gno/VERSION, the same one CI tests the realm with.
FROM golang:1.25.9-bookworm AS gnokey
ENV CGO_ENABLED=0
COPY gno/VERSION /gno-version
RUN git init -q /gno && cd /gno \
 && git fetch -q --depth 1 https://github.com/gnolang/gno "$(cat /gno-version)" \
 && git checkout -q FETCH_HEAD \
 && go build -trimpath -ldflags="-s -w" -o /out/gnokey ./gno.land/cmd/gnokey

# ---- run --------------------------------------------------------------------
# distroless/static: no shell, no package manager, CA certificates for wss://,
# and a non-root user (uid 65532).
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/tekel /usr/local/bin/tekel
COPY --from=gnokey /out/gnokey /usr/local/bin/gnokey
COPY --from=build --chown=65532:65532 /out/var/lib/tekel /var/lib/tekel
# The binary listens on 127.0.0.1 by default; in a container that would be
# unreachable, so the image listens on every interface.
ENV TEKEL_HTTP_ADDR=:8080 \
    TEKEL_DATA_DIR=/var/lib/tekel/data \
    TEKEL_DB_PATH=/var/lib/tekel/tekel.db
VOLUME ["/var/lib/tekel"]
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/tekel"]

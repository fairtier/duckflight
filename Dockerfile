# Minor version on purpose, not a full patch pin: the image is only rebuilt on
# a release tag, so `1.27` resolves to the newest 1.27.x at build time rather
# than to whatever was current when someone last edited this line. Dependabot
# bumps the minor, and it moves every golang FROM in this file in one PR.
#
# The Debian release (`trixie`) must match the runtime stage at the bottom.
# The binary is CGO: DuckDB is linked statically, but libc, libstdc++ and
# libgcc_s are dynamic and carry symbol versions from this builder, so a
# runtime older than the builder fails at startup with "GLIBC_2.xx not found".
# Dependabot never changes a codename, so that move is by hand, in all stages.
FROM golang:1.27-trixie AS build
RUN apt-get update && \
    apt-get install -y gcc g++ && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# DuckDB's official archives without the tpch and tpcds extensions, whose data
# generators are under the TPC's EULA rather than an open source license (see
# internal/duckdblink). The second step fails the build if anything of them
# made it into the binary. It reads the symbol table, and first checks that the
# table is there (a stripped binary would pass a grep for anything).
RUN set -eu; \
    flags="$(internal/duckdblink/link.sh /tmp/duckdb-link)"; \
    CGO_ENABLED=1 CGO_LDFLAGS="${flags}" \
      go build -tags="duckdb_arrow duckdb_use_static_lib" -o /duckflight ./cmd/server
RUN set -eu; \
    nm /duckflight > /tmp/duckflight.nm; \
    grep -q duckdb_register_static_extensions /tmp/duckflight.nm; \
    if grep -i -e tpch -e tpcds -e dbgen /tmp/duckflight.nm; then \
      echo "the TPC generators are linked into /duckflight" >&2; exit 1; \
    fi; \
    rm /tmp/duckflight.nm

# Download pre-built extensions from the DuckDB extension repositories.
# The lists are build args so a downstream image can bake a different set
# (e.g. community extensions) without forking this file; the defaults keep
# this repo's published image unchanged.
FROM golang:1.27-trixie AS ext-download
ARG TARGETARCH
# Space-separated names, fetched from extensions.duckdb.org. iceberg + runtime
# dependencies not statically linked: json, parquet, icu are already built into
# the duckdb-go binary; avro is a transitive dependency of iceberg.
ARG CORE_EXTENSIONS="iceberg avro httpfs"
# Space-separated names, fetched from community-extensions.duckdb.org.
ARG COMMUNITY_EXTENSIONS=""
WORKDIR /src
COPY go.mod go.sum ./
# The version comes from the manifest in duckdb-go-bindings, the module that
# actually ships the libraries, at the version go.mod pins. It cannot drift from
# the binary built above. Anything but a plausible tag fails the build, because
# an empty version would otherwise produce a broken download URL and path.
#
# `set -e` with no pipes on purpose: a `curl | gunzip` reports only gunzip's
# status, and a loop only its last iteration's, so one failed download in the
# middle of the list would leave a missing or truncated extension in the image
# and surface only at runtime, where the image has no way to fetch it.
RUN go mod download github.com/duckdb/duckdb-go-bindings
RUN set -eu; \
    BINDINGS_DIR="$(go list -m -f '{{.Dir}}' github.com/duckdb/duckdb-go-bindings)"; \
    DUCKDB_VERSION="$(sed -n 's/^ *"duckdb_version": *"\([^"]*\)",*$/\1/p' "${BINDINGS_DIR}/duckdb-release.json")"; \
    case "${DUCKDB_VERSION}" in \
      v[0-9]*.[0-9]*.[0-9]*) ;; \
      *) echo "cannot derive the DuckDB version from duckdb-release.json: '${DUCKDB_VERSION}'" >&2; exit 1 ;; \
    esac; \
    DUCKDB_PLATFORM="linux_${TARGETARCH}"; \
    EXT_DIR="/extensions/${DUCKDB_VERSION}/${DUCKDB_PLATFORM}"; \
    mkdir -p "${EXT_DIR}"; \
    fetch() { \
      curl -fsSL -o "${EXT_DIR}/$2.duckdb_extension.gz" \
        "https://$1/${DUCKDB_VERSION}/${DUCKDB_PLATFORM}/$2.duckdb_extension.gz"; \
      gunzip "${EXT_DIR}/$2.duckdb_extension.gz"; \
    }; \
    for ext in ${CORE_EXTENSIONS}; do fetch extensions.duckdb.org "${ext}"; done; \
    for ext in ${COMMUNITY_EXTENSIONS}; do fetch community-extensions.duckdb.org "${ext}"; done

# Standalone extensions-only image (build with `--target extensions`). Meant
# to run as an initContainer that copies /extensions into an emptyDir mounted
# over the server's EXTENSION_DIR — per-deployment extension sets without
# per-deployment server images. The extension files are tied to the DuckDB
# version inside the duckflight binary, so build this target from the same
# git ref as the server image it will be mounted into.
FROM busybox:stable AS extensions
COPY --from=ext-download /extensions/ /extensions/

# License texts of everything linked into the server or baked in as an
# extension. Go modules are read from the module cache here; DuckDB's and the
# extensions' texts are committed in internal/notices.
FROM build AS notices
COPY --from=ext-download /extensions/ /extensions/
RUN CGO_ENABLED=1 go run ./internal/notices image /extensions > /THIRD_PARTY_NOTICES

# Same Debian release as the build stage — see the note at the top.
FROM debian:trixie-slim
RUN apt-get update && \
    apt-get install -y ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --no-create-home --shell /usr/sbin/nologin duckflight
COPY --from=build /duckflight /usr/local/bin/
COPY --from=ext-download /extensions/ /extensions/
COPY LICENSE NOTICE /usr/share/doc/duckflight/
COPY --from=notices /THIRD_PARTY_NOTICES /usr/share/doc/duckflight/
ENV EXTENSION_DIR=/extensions
USER duckflight
EXPOSE 31337 9090
ENTRYPOINT ["duckflight"]

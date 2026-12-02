# AlohaDB container image.
#
#   docker build -f docker/Dockerfile -t alohadb .      (from the repository root)
#
# Stage 1 builds AlohaDB from this source tree with meson, with the same
# options and libraries as the release packages (.github/workflows/release.yml),
# including PL/Python and pg_python on the Xue CPython runtime.  Stage 2 is a
# slim runtime image: the install tree, its shared libraries and an
# entrypoint that initializes the data directory on first start.
# See docker/README.md.

ARG DEBIAN_RELEASE=trixie

# ---------------------------------------------------------------- build
FROM debian:${DEBIAN_RELEASE}-slim AS build

ARG TARGETARCH
# Prebuilt CPython runtime for PL/Python and pg_python (standard 3.15 build),
# pinned like in release.yml.
ARG XUE_VERSION=v1.2.0
ARG XUE_SHA256_AMD64=090f76a9643c94de25f7dc0e4a67342ac94e107161fe59ee6c0fe00c37a50a58
ARG XUE_SHA256_ARM64=fdad7472d4c198e4f65983a542e203b40fda07baa78b64b93d28110661c03c07

RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      build-essential ninja-build pkg-config bison flex perl \
      ca-certificates curl python3 python3-venv \
      libreadline-dev libssl-dev libzstd-dev liblz4-dev zlib1g-dev libicu-dev \
      libcurl4-openssl-dev libxml2-dev libpng-dev libjpeg62-turbo-dev libwebp-dev \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/meson \
 && /opt/meson/bin/pip install --no-cache-dir -q meson==1.5.2

ENV PREFIX=/usr/local/alohadb

# The runtime goes to its final place, <prefix>/python, where PL/Python
# looks for it (PYTHONHOME), before configuring.
RUN set -eux; \
    case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
      amd64) plat=linux-x86_64;  sum=$XUE_SHA256_AMD64 ;; \
      arm64) plat=linux-aarch64; sum=$XUE_SHA256_ARM64 ;; \
      *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    d="xue-${XUE_VERSION}-${plat}"; \
    cd /tmp; \
    curl -fsSLO "https://github.com/Vern-AllWorks-LLC/xue/releases/download/${XUE_VERSION}/$d.tar.gz"; \
    echo "$sum  $d.tar.gz" | sha256sum -c -; \
    tar -xzf "$d.tar.gz"; \
    mkdir -p "$PREFIX"; \
    mv "$d" "$PREFIX/python"; \
    rm "$d.tar.gz"; \
    rm -rf "$PREFIX/python/lib/python3.15/test" "$PREFIX/python/lib/python3.15/idlelib" \
           "$PREFIX/python/lib/python3.15/turtledemo"; \
    "$PREFIX/python/bin/python3" -c 'import sys; assert sys.version_info[:2] == (3, 15) and sys._is_gil_enabled()'

COPY . /src
WORKDIR /src

RUN set -eux; \
    export PATH="/opt/meson/bin:$PATH" PKG_CONFIG_PATH="$PREFIX/python/lib/pkgconfig"; \
    export LD_LIBRARY_PATH="$PREFIX/python/lib"; \
    meson setup /build \
      --prefix="$PREFIX" \
      --libdir=lib \
      --buildtype=release \
      -Drpath=true \
      -Dssl=openssl \
      -Dlibxml=enabled \
      -Dlibcurl=enabled \
      -Dicu=enabled \
      -Dlz4=enabled \
      -Dzstd=enabled \
      -Dzlib=enabled \
      -Dreadline=enabled \
      -Dplpython=enabled \
      -DPYTHON="$PREFIX/python/bin/python3" \
      -Dplperl=disabled -Dpltcl=disabled -Dnls=disabled \
      -Ddocs=disabled -Ddocs_pdf=disabled -Dtap_tests=disabled; \
    ninja -C /build -j"$(nproc)"; \
    meson install -C /build --quiet --strip; \
    rm -rf "$PREFIX/include/server" "$PREFIX/lib/pgxs/src/test"; \
    find "$PREFIX/lib" -maxdepth 1 -name '*.a' -delete

# ---------------------------------------------------------------- runtime
FROM debian:${DEBIAN_RELEASE}-slim

LABEL org.opencontainers.image.title="AlohaDB" \
      org.opencontainers.image.description="AlohaDB database server (PostgreSQL-derived) with the HTTP API layer" \
      org.opencontainers.image.source="https://github.com/Vern-AllWorks-LLC/alohadb" \
      org.opencontainers.image.licenses="MIT AND PostgreSQL"

RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ca-certificates tzdata locales openssl \
      libreadline8t64 libssl3t64 libzstd1 liblz4-1 zlib1g libicu76 \
      libcurl4t64 libxml2 libpng16-16t64 libjpeg62-turbo libwebp7 \
 && rm -rf /var/lib/apt/lists/* \
 && sed -i 's/^# *\(en_US.UTF-8\)/\1/' /etc/locale.gen && locale-gen \
 && groupadd --system --gid 999 alohadb \
 && useradd --system --uid 999 --gid alohadb --home-dir /var/lib/alohadb --shell /bin/bash alohadb \
 && mkdir -p /var/lib/alohadb/data /docker-entrypoint-initdb.d \
 && chown -R alohadb:alohadb /var/lib/alohadb \
 && chmod 0700 /var/lib/alohadb/data

COPY --from=build /usr/local/alohadb /usr/local/alohadb
COPY docker/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

# The server finds its own libraries through its runpath; libpython comes
# from the bundled runtime.
RUN echo /usr/local/alohadb/python/lib > /etc/ld.so.conf.d/alohadb-python.conf \
 && ldconfig \
 && chmod 0755 /usr/local/bin/docker-entrypoint.sh \
 && /usr/local/alohadb/bin/postgres --version \
 && ! ldd /usr/local/alohadb/bin/postgres /usr/local/alohadb/lib/*.so | grep 'not found'

ENV PATH=/usr/local/alohadb/bin:$PATH \
    LANG=en_US.UTF-8 \
    PGDATA=/var/lib/alohadb/data/pgdata

USER alohadb
WORKDIR /var/lib/alohadb
VOLUME /var/lib/alohadb/data

# 5432: SQL.  8432: HTTP API (pg_restapi: REST, auth, storage, realtime, functions).
EXPOSE 5432 8432

HEALTHCHECK --interval=5s --timeout=5s --start-period=60s --retries=5 \
  CMD pg_isready -q -h /tmp -p 5432 || exit 1

STOPSIGNAL SIGINT
ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["postgres"]

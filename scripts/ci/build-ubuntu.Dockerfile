FROM docker:29.9.2 AS docker-cli
FROM rust:1.99.1 AS rust

FROM ubuntu:26.04 AS duckdb-library
RUN \
  apt-get update && \
  apt-get install -y --no-install-recommends ca-certificates curl && \
  case "$(uname -m)" in \
    x86_64) arch=amd64 \
      libs=e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e \
      cli=b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca ;; \
    aarch64) arch=arm64 \
      libs=811e8b4d0226f5e531f583aadc798070ffb33b350e3823be563a2ebeb2c68593 \
      cli=84e37891fcc45c887e30220f51a4914995cd8174139e87f8efd311ac83c956a7 ;; \
    *) echo "unsupported arch $(uname -m)" && exit 1 ;; \
  esac && \
  release=https://github.com/duckdb/duckdb/releases/download/v2.0.1 && \
  curl -fsSL -o /tmp/libs.tar.gz "$release/duckdb-shared-libs-linux-$arch.tar.gz" && \
  curl -fsSL -o /tmp/cli.tar.gz "$release/duckdb-cli-linux-$arch.tar.gz" && \
  printf '%s  /tmp/libs.tar.gz\n%s  /tmp/cli.tar.gz\n' "$libs" "$cli" | sha256sum -c - && \
  mkdir -p /opt/duckdb-2.0.1/lib /tmp/cli && \
  tar -C /opt/duckdb-2.0.1/lib -xzf /tmp/libs.tar.gz libduckdb.so duckdb.h && \
  tar -C /tmp/cli -xzf /tmp/cli.tar.gz duckdb && \
  HOME=/tmp /tmp/cli/duckdb -c "SET extension_directories = ['/opt/duckdb-2.0.1/extensions']; \
    INSTALL avro; INSTALL aws; INSTALL encodings; INSTALL httpfs; INSTALL iceberg; INSTALL inet; \
    INSTALL quack; INSTALL spatial; INSTALL sqlite_scanner; INSTALL tpcds; INSTALL tpch; \
    INSTALL arrow FROM community; INSTALL markdown FROM community; INSTALL nanoarrow FROM community;" && \
  install -D -m 0755 /tmp/cli/duckdb /opt/duckdb-2.0.1/bin/duckdb && \
  chmod -R a+rX /opt/duckdb-2.0.1

FROM ubuntu:26.04

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

COPY --from=duckdb-library /opt/duckdb-2.0.1 /opt/duckdb-2.0.1
ENV DUCKDB_LIB_DIR=/opt/duckdb-2.0.1/lib
ENV SLT_DUCKDB_EXTENSIONS=/opt/duckdb-2.0.1/extensions
# `duckdb` is the image's one DuckDB, 2.0.1, the duck suite's, with the extensions installed for it
RUN printf '#!/bin/sh\nexec /opt/duckdb-2.0.1/bin/duckdb -cmd "SET extension_directories = [\047/opt/duckdb-2.0.1/extensions\047];" "$@"\n' \
      > /usr/local/bin/duckdb && chmod 0755 /usr/local/bin/duckdb

COPY --from=rust /usr/local/rustup /usr/local/rustup
COPY --from=rust /usr/local/cargo /usr/local/cargo
ENV RUSTUP_HOME=/usr/local/rustup
ENV CARGO_HOME=/usr/local/cargo
ENV PATH="/usr/local/cargo/bin:${PATH}"

ENV GO_VERSION=1.27.2
ENV PATH=/usr/local/go/bin:${PATH}

ADD https://apt.llvm.org/llvm-snapshot.gpg.key /etc/apt/trusted.gpg.d/llvm.asc
ADD https://deb.nodesource.com/gpgkey/nodesource-repo.gpg.key /etc/apt/trusted.gpg.d/nodesource.asc
ADD https://www.postgresql.org/media/keys/ACCC4CF8.asc /etc/apt/trusted.gpg.d/pgdg.asc

RUN \
  chmod 0644 /etc/apt/trusted.gpg.d/llvm.asc \
             /etc/apt/trusted.gpg.d/nodesource.asc \
             /etc/apt/trusted.gpg.d/pgdg.asc && \
  apt-get update && \
  apt-get install -y --no-install-recommends ca-certificates && \
  echo "deb http://apt.llvm.org/resolute/ llvm-toolchain-resolute-23 main" > /etc/apt/sources.list.d/llvm-23.list && \
  echo "deb https://deb.nodesource.com/node_24.x nodistro main" > /etc/apt/sources.list.d/nodesource.list && \
  echo "deb https://apt.postgresql.org/pub/repos/apt resolute-pgdg main" > /etc/apt/sources.list.d/pgdg.list && \
  apt-get update && \
  apt-get install -y --no-install-recommends \
      curl wget gnupg \
      ninja-build cmake ccache make \
      llvm-23 clang-23 lld-23 lldb-23 libclang-rt-23-dev zstd libcap2-bin \
      bison flex libfl-dev \
      faketime \
      dh-make fakeroot \
      python3 python3-dev python3-pip perl \
      git gcc g++ binutils coreutils bash linux-perf \
      postgresql-client-18 \
      pgbackrest=2.59.3-1.pgdg26.04+1 \
      systemd \
      nodejs \
      openjdk-25-jdk-headless maven \
      openjdk-21-jre-headless libnss-wrapper squid \
      php-cli php-pgsql php-mbstring php-xml php-zip composer \
      dotnet-sdk-10.0 \
      libpq-dev pkg-config \
      ruby-full \
      r-base-core r-cran-dbi r-cran-yaml r-cran-bit64 r-cran-blob r-cran-hms r-cran-lubridate \
      r-cran-withr r-cran-cpp11 r-cran-plogr \
      sqlsmith && \
  ARCH=$(uname -m) && \
  case "$ARCH" in \
    x86_64)  GOARCH=amd64 ;; \
    aarch64) GOARCH=arm64 ;; \
    *) echo "unsupported arch $ARCH" && exit 1 ;; \
  esac && \
  curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-${GOARCH}.tar.gz" \
    | tar -C /usr/local -xz && \
  Rscript -e 'install.packages("RPostgres", repos="https://cloud.r-project.org", quiet=TRUE)' && \
  Rscript -e 'library(RPostgres)' && \
  gem install --no-document pg && \
  setcap cap_sys_ptrace+ep /usr/lib/llvm-23/bin/lldb-server && \
  ln -sf /usr/bin/clang-23 /usr/bin/clang && \
  ln -sf /usr/bin/clang++-23 /usr/bin/clang++ && \
  ln -sf /usr/bin/ccache /usr/local/bin/clang && \
  ln -sf /usr/bin/ccache /usr/local/bin/clang++ && \
  ln -sf /usr/bin/clang++-23 /usr/local/bin/g++ && \
  echo "UTC" > /etc/timezone

ENV CCACHE_DIR=/.ccache

ENV SDB_DRIVERS_DEPS=/opt/sdb-drivers
ENV GOMODCACHE=/opt/sdb-drivers/go/mod
ENV NUGET_PACKAGES=/opt/sdb-drivers/nuget
ENV MAVEN_OPTS=--sun-misc-unsafe-memory-access=allow
ENV GOTOOLCHAIN=local

COPY --from=drivers python/requirements.txt /tmp/drivers/python/
COPY test-data-requirements.txt pdf-fixture-requirements.txt /tmp/
RUN python3 -m pip install --break-system-packages --no-cache-dir --root-user-action=ignore \
      -r /tmp/drivers/python/requirements.txt -r /tmp/test-data-requirements.txt

ENV SDB_SPARK_JAVA_HOME=/usr/lib/jvm/spark-java
ENV SPARK_CONF_DIR=/opt/sdb-spark/conf
ARG SPARK_PACKAGES=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.10.0
COPY spark-prefetch.py /tmp/
RUN ln -s "/usr/lib/jvm/java-21-openjdk-$(dpkg --print-architecture)" "$SDB_SPARK_JAVA_HOME" && \
    mkdir -p "$SPARK_CONF_DIR" && \
    echo "spark.jars.ivy /opt/sdb-spark/ivy" > "$SPARK_CONF_DIR/spark-defaults.conf" && \
    JAVA_HOME="$SDB_SPARK_JAVA_HOME" SPARK_PACKAGES="$SPARK_PACKAGES" python3 /tmp/spark-prefetch.py && \
    rm /tmp/spark-prefetch.py && \
    chmod -R a+rwX /opt/sdb-spark

COPY --from=drivers js/package.json js/package-lock.json /opt/sdb-drivers/js/
RUN cd /opt/sdb-drivers/js && npm ci --no-fund --no-audit

COPY --from=drivers php/composer.json php/composer.lock /opt/sdb-drivers/php/
RUN cd /opt/sdb-drivers/php && composer install --no-interaction --no-progress

COPY --from=drivers go/go.mod go/go.sum /tmp/drivers/go/
RUN cd /tmp/drivers/go && go mod download && \
    GOBIN=/usr/local/bin go install github.com/jstemmer/go-junit-report/v2@v2.1.0

COPY --from=drivers java /tmp/drivers/java
COPY --from=drivers spec /tmp/drivers/spec
RUN cd /tmp/drivers/java && rm -rf target && \
    mvn -B -q -Dmaven.repo.local=/opt/sdb-drivers/m2 -Dgroups=resolve-only test

COPY --from=drivers csharp/SerenedbDrivers.csproj /tmp/drivers/csharp/
RUN cd /tmp/drivers/csharp && dotnet restore

COPY --from=drivers rust /tmp/drivers/rust
RUN cargo fetch --locked --manifest-path /tmp/drivers/rust/Cargo.toml

RUN rm -rf /tmp/drivers && \
    chmod -R a+rwX /opt/sdb-drivers /usr/local/cargo

ENV PIP_NO_INDEX=1
ENV npm_config_offline=true
ENV COMPOSER_DISABLE_NETWORK=1
ENV GOPROXY=off
ENV GOFLAGS=-mod=readonly

CMD ["bash"]

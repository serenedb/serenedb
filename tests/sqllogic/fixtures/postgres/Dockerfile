ARG POSTGRES_VERSION=18.7

FROM postgres:${POSTGRES_VERSION} AS pgdg
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && echo "deb [ signed-by=/usr/local/share/keyrings/postgres.gpg.asc ] https://apt-archive.postgresql.org/pub/repos/apt trixie-pgdg-archive main" \
       > /etc/apt/sources.list.d/pgdg-archive.list \
    && rm -rf /var/lib/apt/lists/*

FROM pgdg AS regress
ARG POSTGRES_VERSION
ADD --checksum=sha256:441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd \
    https://ftp.postgresql.org/pub/source/v${POSTGRES_VERSION}/postgresql-${POSTGRES_VERSION}.tar.bz2 /tmp/postgresql.tar.bz2
RUN apt-get update \
    && apt-get install -y --no-install-recommends bzip2 gcc libc6-dev libicu-dev "postgresql-server-dev-18=${PG_VERSION}" \
    && tar -xjf /tmp/postgresql.tar.bz2 -C /tmp postgresql-${POSTGRES_VERSION}/src/test/regress/regress.c \
    && gcc -O2 -fPIC -shared -I"$(pg_config --includedir-server)" -o /tmp/regress.so \
       /tmp/postgresql-${POSTGRES_VERSION}/src/test/regress/regress.c

FROM pgdg
ARG POSTGIS_VERSION=3.6.4+dfsg-2.pgdg13+1
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       "postgresql-18-postgis-3=${POSTGIS_VERSION}" "postgresql-18-postgis-3-scripts=${POSTGIS_VERSION}" \
       tzdata-legacy \
    && rm -rf /var/lib/apt/lists/*
COPY --from=regress /tmp/regress.so /usr/lib/postgresql/18/lib/regress.so

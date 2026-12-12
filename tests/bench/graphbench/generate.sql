CREATE TABLE person AS
SELECT
    id,
    CASE WHEN hash(id * 64 + 1) % 2 = 0 THEN 'male' ELSE 'female' END AS gender,
    DATE '1970-01-01' + CAST(hash(id * 64 + 2) % (DATE '2000-12-31' - DATE '1970-01-01' + 1) AS INTEGER) AS birthday,
    hash(id * 64 + 3) % 2 = 0 AS isMarried
FROM range(1, {{persons}} + 1) AS t(id);

COPY (
    SELECT
        id,
        'person ' || id AS name,
        gender,
        birthday,
        (DATE '2026-01-01' - birthday) // 365 AS age,
        isMarried
    FROM person
    ORDER BY id
) TO 'persons.parquet' (FORMAT parquet);

CREATE TABLE city AS
SELECT
    row_number() OVER (ORDER BY country, state, city) AS id,
    city,
    state,
    country,
    lat,
    lng,
    population
FROM (
    SELECT
        city_ascii AS city,
        strip_accents(admin_name) AS state,
        country,
        CAST(lat AS DOUBLE) AS lat,
        CAST(lng AS DOUBLE) AS lng,
        CAST(CAST(population AS DOUBLE) AS INTEGER) AS population
    FROM read_csv({{worldcities}}, header = true, all_varchar = true)
    WHERE iso2 IN ('US', 'GB', 'CA') AND admin_name <> ''
);

COPY (SELECT * FROM city ORDER BY id) TO 'cities.parquet' (FORMAT parquet);

CREATE TABLE state AS
SELECT row_number() OVER (ORDER BY country, state) AS id, state, country
FROM (SELECT DISTINCT state, country FROM city);

COPY (SELECT * FROM state ORDER BY id) TO 'states.parquet' (FORMAT parquet);

CREATE TABLE country AS
SELECT row_number() OVER (ORDER BY country) AS id, country
FROM (SELECT DISTINCT country FROM city);

COPY (SELECT * FROM country ORDER BY id) TO 'countries.parquet' (FORMAT parquet);

CREATE TABLE interest AS
SELECT row_number() OVER (ORDER BY interest) AS id, interest
FROM (SELECT DISTINCT interest FROM read_csv({{interests}}, header = true, all_varchar = true) WHERE interest <> '');

COPY (SELECT * FROM interest ORDER BY id) TO 'interests.parquet' (FORMAT parquet);

CREATE TABLE super_node AS
SELECT
    id,
    CAST({{persons}} * 5 // 1000 + hash(id * 64 + 13) % greatest({{persons}} * 5 // 100 - {{persons}} * 5 // 1000, 1) AS BIGINT) AS followers
FROM person
ORDER BY hash(id * 64 + 12)
LIMIT greatest({{persons}} * 5 // 1000, 1);

COPY (
    SELECT DISTINCT src AS "from", dst AS "to"
    FROM (
        SELECT CAST(1 + hash(k * 64 + 11) % {{persons}} AS BIGINT) AS src,
               CAST(1 + hash(k * 64 + 10) % {{persons}} AS BIGINT) AS dst
        FROM range({{persons}} * 10) AS t(k)
        UNION ALL
        SELECT CAST(1 + hash(s.id * 64 + 14, k) % {{persons}} AS BIGINT) AS src, s.id AS dst
        FROM super_node AS s, range(s.followers) AS t(k)
    )
    WHERE src <> dst
    ORDER BY "to", "from"
) TO 'follows.parquet' (FORMAT parquet);

COPY (
    SELECT p.id AS "from", c.id AS "to"
    FROM person AS p
    JOIN (
        SELECT id, row_number() OVER (ORDER BY id) - 1 AS slot, count(*) OVER () AS cities
        FROM city
        WHERE population >= 1000000
    ) AS c ON c.slot = hash(p.id * 64 + 20) % c.cities
    ORDER BY p.id
) TO 'lives_in.parquet' (FORMAT parquet);

COPY (
    SELECT DISTINCT p.id AS "from", CAST(1 + hash(p.id * 64 + 31, k) % (SELECT count(*) FROM interest) AS BIGINT) AS "to"
    FROM person AS p, range(CAST(1 + hash(p.id * 64 + 30) % 4 AS BIGINT)) AS t(k)
    ORDER BY "from", "to"
) TO 'interested_in.parquet' (FORMAT parquet);

COPY (
    SELECT c.id AS "from", s.id AS "to"
    FROM city AS c
    JOIN state AS s USING (state, country)
    ORDER BY c.id
) TO 'city_in.parquet' (FORMAT parquet);

COPY (
    SELECT s.id AS "from", c.id AS "to"
    FROM state AS s
    JOIN country AS c USING (country)
    ORDER BY s.id
) TO 'state_in.parquet' (FORMAT parquet);

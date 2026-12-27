CREATE TABLE Person (id BIGINT PRIMARY KEY, name VARCHAR, gender VARCHAR, birthday DATE, age BIGINT,
                     isMarried BOOLEAN);
INSERT INTO Person SELECT id, name, gender, birthday, age, isMarried FROM read_parquet({{persons}});

CREATE TABLE City (id BIGINT PRIMARY KEY, city VARCHAR, state VARCHAR, country VARCHAR, lat DOUBLE, lon DOUBLE,
                   population INTEGER);
INSERT INTO City SELECT id, city, state, country, lat, lng, population FROM read_parquet({{cities}});

CREATE TABLE State (id BIGINT PRIMARY KEY, state VARCHAR, country VARCHAR);
INSERT INTO State SELECT id, state, country FROM read_parquet({{states}});

CREATE TABLE Country (id BIGINT PRIMARY KEY, country VARCHAR);
INSERT INTO Country SELECT id, country FROM read_parquet({{countries}});

CREATE TABLE Interest (id BIGINT PRIMARY KEY, interest VARCHAR);
INSERT INTO Interest SELECT id, interest FROM read_parquet({{interests}});

CREATE TABLE Follows AS SELECT "from" AS src, "to" AS dst FROM read_parquet({{follows}});
CREATE TABLE LivesIn AS SELECT "from" AS src, "to" AS dst FROM read_parquet({{lives_in}});
CREATE TABLE HasInterest AS SELECT "from" AS src, "to" AS dst FROM read_parquet({{interested_in}});
CREATE TABLE CityIn AS SELECT "from" AS src, "to" AS dst FROM read_parquet({{city_in}});
CREATE TABLE StateIn AS SELECT "from" AS src, "to" AS dst FROM read_parquet({{state_in}});

CREATE PROPERTY GRAPH social_network
    VERTEX TABLES (Person, City, State, Country, Interest)
    EDGE TABLES (
        Follows SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES Person (id) LABEL Follows,
        LivesIn SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES City (id) LABEL LivesIn,
        HasInterest SOURCE KEY (src) REFERENCES Person (id) DESTINATION KEY (dst) REFERENCES Interest (id)
            LABEL HasInterest,
        CityIn SOURCE KEY (src) REFERENCES City (id) DESTINATION KEY (dst) REFERENCES State (id) LABEL CityIn,
        StateIn SOURCE KEY (src) REFERENCES State (id) DESTINATION KEY (dst) REFERENCES Country (id) LABEL StateIn
    );

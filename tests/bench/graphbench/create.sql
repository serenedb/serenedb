CREATE TABLE person (id BIGINT PRIMARY KEY, name TEXT, gender TEXT, birthday DATE, age BIGINT, isMarried BOOLEAN)
WITH (compaction_interval = 0);

CREATE TABLE city (id BIGINT PRIMARY KEY, city TEXT, state TEXT, country TEXT, lat DOUBLE, lon DOUBLE, population INTEGER)
WITH (compaction_interval = 0);

CREATE TABLE state (id BIGINT PRIMARY KEY, state TEXT, country TEXT) WITH (compaction_interval = 0);

CREATE TABLE country (id BIGINT PRIMARY KEY, country TEXT) WITH (compaction_interval = 0);

CREATE TABLE interest (id BIGINT PRIMARY KEY, interest TEXT) WITH (compaction_interval = 0);

CREATE TABLE follows (src BIGINT, dst BIGINT) WITH (compaction_interval = 0);

CREATE TABLE lives_in (src BIGINT, dst BIGINT) WITH (compaction_interval = 0);

CREATE TABLE has_interest (src BIGINT, dst BIGINT) WITH (compaction_interval = 0);

CREATE TABLE city_in (src BIGINT, dst BIGINT) WITH (compaction_interval = 0);

CREATE TABLE state_in (src BIGINT, dst BIGINT) WITH (compaction_interval = 0);

CREATE PROPERTY GRAPH social_network
    VERTEX TABLES (person, city, state, country, interest)
    EDGE TABLES (
        follows KEY (src, dst)
            SOURCE KEY (src) REFERENCES person (id)
            DESTINATION KEY (dst) REFERENCES person (id)
            LABEL Follows,
        lives_in KEY (src, dst)
            SOURCE KEY (src) REFERENCES person (id)
            DESTINATION KEY (dst) REFERENCES city (id)
            LABEL LivesIn,
        has_interest KEY (src, dst)
            SOURCE KEY (src) REFERENCES person (id)
            DESTINATION KEY (dst) REFERENCES interest (id)
            LABEL HasInterest,
        city_in KEY (src, dst)
            SOURCE KEY (src) REFERENCES city (id)
            DESTINATION KEY (dst) REFERENCES state (id)
            LABEL CityIn,
        state_in KEY (src, dst)
            SOURCE KEY (src) REFERENCES state (id)
            DESTINATION KEY (dst) REFERENCES country (id)
            LABEL StateIn
    );

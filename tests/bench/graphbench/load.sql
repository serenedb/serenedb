INSERT INTO person SELECT id, name, gender, birthday, age, isMarried FROM read_parquet({{persons}}) ORDER BY id;

INSERT INTO city SELECT id, city, state, country, lat, lng, population FROM read_parquet({{cities}}) ORDER BY id;

INSERT INTO state SELECT id, state, country FROM read_parquet({{states}}) ORDER BY id;

INSERT INTO country SELECT id, country FROM read_parquet({{countries}}) ORDER BY id;

INSERT INTO interest SELECT id, interest FROM read_parquet({{interests}}) ORDER BY id;

INSERT INTO follows SELECT "from", "to" FROM read_parquet({{follows}}) ORDER BY "from", "to";

INSERT INTO lives_in SELECT "from", "to" FROM read_parquet({{lives_in}}) ORDER BY "from", "to";

INSERT INTO has_interest SELECT "from", "to" FROM read_parquet({{interested_in}}) ORDER BY "from", "to";

INSERT INTO city_in SELECT "from", "to" FROM read_parquet({{city_in}}) ORDER BY "from", "to";

INSERT INTO state_in SELECT "from", "to" FROM read_parquet({{state_in}}) ORDER BY "from", "to";

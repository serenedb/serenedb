CREATE NODE TABLE Person(id INT64, name STRING, gender STRING, birthday DATE, age INT64, isMarried BOOLEAN,
                         PRIMARY KEY (id));
CREATE NODE TABLE City(id INT64, city STRING, state STRING, country STRING, lat DOUBLE, lon DOUBLE, population INT32,
                       PRIMARY KEY (id));
CREATE NODE TABLE State(id INT64, state STRING, country STRING, PRIMARY KEY (id));
CREATE NODE TABLE Country(id INT64, country STRING, PRIMARY KEY (id));
CREATE NODE TABLE Interest(id INT64, interest STRING, PRIMARY KEY (id));
CREATE REL TABLE Follows(FROM Person TO Person);
CREATE REL TABLE LivesIn(FROM Person TO City);
CREATE REL TABLE HasInterest(FROM Person TO Interest);
CREATE REL TABLE CityIn(FROM City TO State);
CREATE REL TABLE StateIn(FROM State TO Country);
COPY Person FROM {{persons}};
COPY City FROM {{cities}};
COPY State FROM {{states}};
COPY Country FROM {{countries}};
COPY Interest FROM {{interests}};
COPY Follows FROM {{follows}};
COPY LivesIn FROM {{lives_in}};
COPY HasInterest FROM {{interested_in}};
COPY CityIn FROM {{city_in}};
COPY StateIn FROM {{state_in}};

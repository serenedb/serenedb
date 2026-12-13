-- Q1 most_followed
SELECT personID, name, count(*) AS numFollowers
FROM GRAPH_TABLE (social_network
    MATCH (follower:Person)-[f:Follows]->(person:Person)
    COLUMNS (person.id AS personID, person.name AS name)
)
GROUP BY personID, name
ORDER BY numFollowers DESC, personID
LIMIT 3;

-- Q2 city_of_most_followed
WITH most_followed AS (
    SELECT personID, count(*) AS numFollowers
    FROM GRAPH_TABLE (social_network
        MATCH (follower:Person)-[f:Follows]->(person:Person)
        COLUMNS (person.id AS personID)
    )
    GROUP BY personID
    ORDER BY numFollowers DESC, personID
    LIMIT 1
)
SELECT name, numFollowers, city, state, country
FROM GRAPH_TABLE (social_network
    MATCH (person:Person)-[l:LivesIn]->(city:City)
    COLUMNS (person.id AS personID, person.name AS name, city.city AS city, city.state AS state,
             city.country AS country)
)
JOIN most_followed USING (personID);

-- Q3 youngest_cities
SELECT city, avg(age) AS averageAge
FROM GRAPH_TABLE (social_network
    MATCH (p:Person)-[l:LivesIn]->(c:City)-[ci:CityIn]->(s:State)-[si:StateIn]->(co:Country)
    WHERE co.country = 'United States'
    COLUMNS (c.city AS city, p.age AS age)
)
GROUP BY city
ORDER BY averageAge, city
LIMIT 5;

-- Q4 persons_by_country
SELECT countries, count(*) AS personCounts
FROM GRAPH_TABLE (social_network
    MATCH (p:Person)-[l:LivesIn]->(ci:City)-[cin:CityIn]->(s:State)-[sin:StateIn]->(country:Country)
    WHERE p.age >= 30 AND p.age <= 40
    COLUMNS (country.country AS countries)
)
GROUP BY countries
ORDER BY personCounts DESC, countries
LIMIT 3;

-- Q5 interest_in_city
SELECT count(*) AS numPersons
FROM GRAPH_TABLE (social_network
    MATCH (p:Person)-[h:HasInterest]->(i:Interest), (p:Person)-[l:LivesIn]->(c:City)
    WHERE i.interest = 'Fine Dining' AND p.gender = 'male' AND c.city = 'London' AND c.country = 'United Kingdom'
    COLUMNS (p.id AS personID)
);

-- Q6 interest_by_city
SELECT count(*) AS numPersons, city, country
FROM GRAPH_TABLE (social_network
    MATCH (p:Person)-[h:HasInterest]->(i:Interest), (p:Person)-[l:LivesIn]->(c:City)
    WHERE i.interest = 'Tennis' AND p.gender = 'female'
    COLUMNS (c.city AS city, c.country AS country)
)
GROUP BY city, country
ORDER BY numPersons DESC, city, country
LIMIT 5;

-- Q7 interest_by_state
SELECT count(*) AS numPersons, state, country
FROM GRAPH_TABLE (social_network
    MATCH (p:Person)-[l:LivesIn]->(c:City)-[ci:CityIn]->(s:State), (p:Person)-[h:HasInterest]->(i:Interest)
    WHERE p.age >= 23 AND p.age <= 30 AND s.country = 'United States' AND i.interest = 'Photography'
    COLUMNS (s.state AS state, s.country AS country)
)
GROUP BY state, country
ORDER BY numPersons DESC, state
LIMIT 1;

-- Q8 two_hop_paths
SELECT count(*) AS numPaths
FROM GRAPH_TABLE (social_network
    MATCH (a:Person)-[r1:Follows]->(b:Person)-[r2:Follows]->(c:Person)
    COLUMNS (a.id AS personID)
);

-- Q9 two_hop_paths_by_age
SELECT count(*) AS numPaths
FROM GRAPH_TABLE (social_network
    MATCH (a:Person)-[r1:Follows]->(b:Person)-[r2:Follows]->(c:Person)
    WHERE b.age < 50 AND c.age > 25
    COLUMNS (a.id AS personID)
);

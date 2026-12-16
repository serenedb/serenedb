// Q1 most_followed
MATCH (follower:Person)-[:Follows]->(person:Person)
RETURN person.id AS personID, person.name AS name, count(follower.id) AS numFollowers
ORDER BY numFollowers DESC, personID
LIMIT 3;

// Q2 city_of_most_followed
MATCH (follower:Person)-[:Follows]->(person:Person)
WITH person, count(follower.id) AS numFollowers
ORDER BY numFollowers DESC, person.id
LIMIT 1
MATCH (person)-[:LivesIn]->(city:City)
RETURN person.name AS name, numFollowers, city.city AS city, city.state AS state, city.country AS country;

// Q3 youngest_cities
MATCH (p:Person)-[:LivesIn]->(c:City)-[:CityIn]->(s:State)-[:StateIn]->(co:Country)
WHERE co.country = 'United States'
RETURN c.city AS city, avg(p.age) AS averageAge
ORDER BY averageAge, city
LIMIT 5;

// Q4 persons_by_country
MATCH (p:Person)-[:LivesIn]->(ci:City)-[:CityIn]->(s:State)-[:StateIn]->(country:Country)
WHERE p.age >= 30 AND p.age <= 40
RETURN country.country AS countries, count(country) AS personCounts
ORDER BY personCounts DESC, countries
LIMIT 3;

// Q5 interest_in_city
MATCH (p:Person)-[:HasInterest]->(i:Interest)
MATCH (p)-[:LivesIn]->(c:City)
WHERE i.interest = 'Fine Dining' AND p.gender = 'male' AND c.city = 'London' AND c.country = 'United Kingdom'
RETURN count(p) AS numPersons;

// Q6 interest_by_city
MATCH (p:Person)-[:HasInterest]->(i:Interest)
MATCH (p)-[:LivesIn]->(c:City)
WHERE i.interest = 'Tennis' AND p.gender = 'female'
RETURN count(p.id) AS numPersons, c.city AS city, c.country AS country
ORDER BY numPersons DESC, city, country
LIMIT 5;

// Q7 interest_by_state
MATCH (p:Person)-[:LivesIn]->(:City)-[:CityIn]->(s:State)
MATCH (p)-[:HasInterest]->(i:Interest)
WHERE p.age >= 23 AND p.age <= 30 AND s.country = 'United States' AND i.interest = 'Photography'
RETURN count(p.id) AS numPersons, s.state AS state, s.country AS country
ORDER BY numPersons DESC, state
LIMIT 1;

// Q8 two_hop_paths
MATCH (a:Person)-[r1:Follows]->(b:Person)-[r2:Follows]->(c:Person)
RETURN count(*) AS numPaths;

// Q9 two_hop_paths_by_age
MATCH (a:Person)-[r1:Follows]->(b:Person)-[r2:Follows]->(c:Person)
WHERE b.age < 50 AND c.age > 25
RETURN count(*) AS numPaths;

-- IS1 profile
SELECT firstName, lastName, birthday, locationIP, browserUsed, cityId, gender, creationDate
FROM GRAPH_TABLE (snb
    MATCH (p:Person WHERE p.id = {{person_id}})-[:isLocatedIn]->(c:City)
    COLUMNS (p.firstName, p.lastName, p.birthday, p.locationIP, p.browserUsed, c.id AS cityId, p.gender, p.creationDate)
);

-- IS2 recent_messages
SELECT messageId, coalesce(imageFile, content) AS messageContent, creationDate, postId, authorId, firstName, lastName
FROM GRAPH_TABLE (snb
    MATCH (p:Person WHERE p.id = {{person_id}})<-[:hasCreator]-(m:Message),
          TRAIL (m)-[:replyOf]->{0,}(r:Message WHERE r.ParentMessageId IS NULL)-[:hasCreator]->(a:Person)
    COLUMNS (m.MessageId AS messageId, m.imageFile, m.content, m.creationDate, r.MessageId AS postId, a.id AS authorId,
             a.firstName, a.lastName)
)
ORDER BY creationDate DESC, messageId DESC
LIMIT 10;

-- IS3 friends
SELECT friendId, firstName, lastName, since
FROM GRAPH_TABLE (snb
    MATCH (p:Person WHERE p.id = {{person_id}})-[k:knows]->(f:Person)
    COLUMNS (f.id AS friendId, f.firstName, f.lastName, k.creationDate AS since)
)
ORDER BY since DESC, friendId;

-- IS4 message_content
SELECT coalesce(imageFile, content, '') AS messageContent, creationDate
FROM GRAPH_TABLE (snb
    MATCH (m:Message WHERE m.MessageId = {{message_id}})
    COLUMNS (m.imageFile, m.content, m.creationDate)
);

-- IS5 message_creator
SELECT id, firstName, lastName
FROM GRAPH_TABLE (snb
    MATCH (m:Message WHERE m.MessageId = {{message_id}})-[:hasCreator]->(p:Person)
    COLUMNS (p.id, p.firstName, p.lastName)
);

-- IS6 forum_of_message
SELECT forumId, title, moderatorId, firstName, lastName
FROM GRAPH_TABLE (snb
    MATCH TRAIL (m:Message WHERE m.MessageId = {{message_id}})
          -[:replyOf]->{0,}(r:Message WHERE r.ParentMessageId IS NULL)<-[:containerOf]-(f:Forum)-[:hasModerator]->(p:Person)
    COLUMNS (f.id AS forumId, f.title, p.id AS moderatorId, p.firstName, p.lastName)
);

-- IS7 message_replies
SELECT commentId, content, creationDate, replyAuthorId, firstName, lastName,
       EXISTS (
           SELECT 1
           FROM GRAPH_TABLE (snb
               MATCH (a:Person WHERE a.id = g.authorId)-[:knows]->(r:Person WHERE r.id = g.replyAuthorId)
               COLUMNS (r.id)
           )
       ) AS knowsAuthor
FROM GRAPH_TABLE (snb
    MATCH (a:Person)<-[:hasCreator]-(m:Message WHERE m.MessageId = {{message_id}})<-[:replyOf]-(c:Message)
          -[:hasCreator]->(r:Person)
    COLUMNS (c.MessageId AS commentId, c.content, c.creationDate, r.id AS replyAuthorId, r.firstName, r.lastName,
             a.id AS authorId)
) AS g
ORDER BY creationDate DESC, replyAuthorId;

-- IC1 transitive_friends_with_name
WITH friend AS (
    SELECT id, min(distance) AS distance
    FROM (
        SELECT id, 1 AS distance
        FROM GRAPH_TABLE (snb
            MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person WHERE p.firstName = {{first_name}})
            COLUMNS (p.id)
        )
        UNION ALL
        SELECT id, 2
        FROM GRAPH_TABLE (snb
            MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)
                  -[:knows]->(p:Person WHERE p.firstName = {{first_name}} AND p.id <> {{person_id}})
            COLUMNS (p.id)
        )
        UNION ALL
        SELECT id, 3
        FROM GRAPH_TABLE (snb
            MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(:Person)
                  -[:knows]->(p:Person WHERE p.firstName = {{first_name}} AND p.id <> {{person_id}})
            COLUMNS (p.id)
        )
    ) AS paths
    GROUP BY id
)
SELECT g.id, g.lastName, f.distance, g.birthday, g.creationDate, g.gender, g.browserUsed, g.locationIP,
       string_to_array(g.email, ';') AS emails, string_to_array(g.speaks, ';') AS languages, g.cityName,
       (SELECT array_agg(ARRAY[universityName, CAST(classYear AS TEXT), cityName] ORDER BY universityName, classYear)
        FROM GRAPH_TABLE (snb
            MATCH (p:Person WHERE p.id = g.id)-[s:studyAt]->(u:University)-[:isLocatedIn]->(c:City)
            COLUMNS (u.name AS universityName, s.classYear, c.name AS cityName)
        )) AS universities,
       (SELECT array_agg(ARRAY[companyName, CAST(workFrom AS TEXT), countryName] ORDER BY companyName, workFrom)
        FROM GRAPH_TABLE (snb
            MATCH (p:Person WHERE p.id = g.id)-[w:workAt]->(o:Company)-[:isLocatedIn]->(c:Country)
            COLUMNS (o.name AS companyName, w.workFrom, c.name AS countryName)
        )) AS companies
FROM friend AS f
JOIN GRAPH_TABLE (snb
    MATCH (p:Person)-[:isLocatedIn]->(c:City)
    COLUMNS (p.id, p.lastName, p.birthday, p.creationDate, p.gender, p.browserUsed, p.locationIP, p.email, p.speaks,
             c.name AS cityName)
) AS g ON g.id = f.id
ORDER BY f.distance, g.lastName, g.id
LIMIT 20;

-- IC2 recent_messages_by_friends
SELECT personId, firstName, lastName, messageId, coalesce(imageFile, content) AS messageContent, creationDate
FROM GRAPH_TABLE (snb
    MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person)
          <-[:hasCreator]-(m:Message WHERE m.creationDate < TIMESTAMPTZ '2012-09-01 00:00:00+00')
    COLUMNS (p.id AS personId, p.firstName, p.lastName, m.MessageId AS messageId, m.imageFile, m.content,
             m.creationDate)
)
ORDER BY creationDate DESC, messageId
LIMIT 20;

-- IC3 friends_in_countries
WITH friend AS (
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
    UNION
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person WHERE p.id <> {{person_id}})
        COLUMNS (p.id)
    )
),
visits AS (
    SELECT creatorId, count(*) FILTER (WHERE country = 'India') AS xCount,
           count(*) FILTER (WHERE country = 'China') AS yCount
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.creationDate >= TIMESTAMPTZ '2011-06-01 00:00:00+00'
                                                   AND m.creationDate < TIMESTAMPTZ '2012-06-01 00:00:00+00')
              -[:isLocatedIn]->(c:Country WHERE c.name IN ('India', 'China'))
        COLUMNS (p.id AS creatorId, c.name AS country)
    )
    GROUP BY creatorId
)
SELECT g.id, g.firstName, g.lastName, v.xCount, v.yCount, v.xCount + v.yCount AS total
FROM friend AS f
JOIN GRAPH_TABLE (snb
    MATCH (p:Person)-[:isLocatedIn]->(:City)-[:isPartOf]->(c:Country WHERE c.name <> 'India' AND c.name <> 'China')
    COLUMNS (p.id, p.firstName, p.lastName)
) AS g ON g.id = f.id
JOIN visits AS v ON v.creatorId = f.id
WHERE v.xCount > 0 AND v.yCount > 0
ORDER BY total DESC, g.id
LIMIT 20;

-- IC4 new_topics
WITH post AS (
    SELECT tagId, tagName, creationDate
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)
              <-[:hasCreator]-(m:Message WHERE m.ParentMessageId IS NULL)-[:hasTag]->(t:Tag)
        COLUMNS (t.id AS tagId, t.name AS tagName, m.creationDate)
    )
)
SELECT tagName, count(*) AS postCount
FROM post
WHERE creationDate >= TIMESTAMPTZ '2012-06-01 00:00:00+00' AND creationDate < TIMESTAMPTZ '2012-07-01 00:00:00+00'
  AND tagId NOT IN (SELECT tagId FROM post WHERE creationDate < TIMESTAMPTZ '2012-06-01 00:00:00+00')
GROUP BY tagName
ORDER BY postCount DESC, tagName
LIMIT 10;

-- IC5 new_groups
WITH friend AS (
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
    UNION
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person WHERE p.id <> {{person_id}})
        COLUMNS (p.id)
    )
),
membership AS (
    SELECT forumId, title, personId
    FROM GRAPH_TABLE (snb
        MATCH (f:Forum)-[h:hasMember WHERE h.creationDate >= TIMESTAMPTZ '2012-06-01 00:00:00+00']->(p:Person)
        COLUMNS (f.id AS forumId, f.title, p.id AS personId)
    )
    WHERE personId IN (SELECT id FROM friend)
),
post AS (
    SELECT forumId, personId, count(*) AS posts
    FROM GRAPH_TABLE (snb
        MATCH (f:Forum)-[:containerOf]->(m:Message WHERE m.ParentMessageId IS NULL)-[:hasCreator]->(p:Person)
        COLUMNS (f.id AS forumId, p.id AS personId)
    )
    GROUP BY forumId, personId
)
SELECT m.title, coalesce(sum(p.posts), 0) AS postCount
FROM membership AS m
LEFT JOIN post AS p ON p.forumId = m.forumId AND p.personId = m.personId
GROUP BY m.forumId, m.title
ORDER BY postCount DESC, m.forumId
LIMIT 20;

-- IC6 tag_co_occurrence
WITH friend AS (
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
    UNION
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person WHERE p.id <> {{person_id}})
        COLUMNS (p.id)
    )
)
SELECT tagName, count(*) AS postCount
FROM GRAPH_TABLE (snb
    MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.ParentMessageId IS NULL)-[:hasTag]->(t:Tag)
    COLUMNS (p.id AS personId, m.MessageId AS postId, t.name AS tagName)
)
WHERE personId IN (SELECT id FROM friend)
  AND tagName <> 'Augustine_of_Hippo'
  AND postId IN (
      SELECT postId
      FROM GRAPH_TABLE (snb
          MATCH (m:Message)-[:hasTag]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
          COLUMNS (m.MessageId AS postId)
      )
  )
GROUP BY tagName
ORDER BY postCount DESC, tagName
LIMIT 10;

-- IC7 recent_likers
WITH liked AS (
    SELECT *
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})<-[:hasCreator]-(m:Message)<-[l:likes]-(p:Person)
        COLUMNS (p.id AS likerId, p.firstName, p.lastName, l.creationDate AS likeDate, m.MessageId AS messageId,
                 m.imageFile, m.content, m.creationDate AS messageDate)
    )
),
latest AS (
    SELECT likerId, max(likeDate) AS likeDate
    FROM liked
    GROUP BY likerId
    ORDER BY likeDate DESC, likerId
    LIMIT 20
)
SELECT l.likerId, l.firstName, l.lastName, l.likeDate, l.messageId, coalesce(l.imageFile, l.content) AS messageContent,
       CAST(floor(extract(epoch FROM (l.likeDate - l.messageDate))) AS INTEGER) / 60 AS minutesLatency,
       CASE WHEN EXISTS (
           SELECT 1
           FROM GRAPH_TABLE (snb
               MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(f:Person WHERE f.id = l.likerId)
               COLUMNS (f.id)
           )
       ) THEN 0 ELSE 1 END AS isNew
FROM latest AS t
JOIN liked AS l ON l.likerId = t.likerId AND l.likeDate = t.likeDate
ORDER BY l.likeDate DESC, l.likerId;

-- IC8 recent_replies
SELECT replierId, firstName, lastName, creationDate, commentId, content
FROM GRAPH_TABLE (snb
    MATCH (s:Person WHERE s.id = {{person_id}})<-[:hasCreator]-(:Message)<-[:replyOf]-(c:Message)
          -[:hasCreator]->(r:Person)
    COLUMNS (r.id AS replierId, r.firstName, r.lastName, c.creationDate, c.MessageId AS commentId, c.content)
)
ORDER BY creationDate DESC, commentId
LIMIT 20;

-- IC9 recent_messages_by_friends_of_friends
WITH friend AS (
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
    UNION
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person WHERE p.id <> {{person_id}})
        COLUMNS (p.id)
    )
)
SELECT personId, firstName, lastName, messageId, coalesce(imageFile, content) AS messageContent, creationDate
FROM GRAPH_TABLE (snb
    MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.creationDate < TIMESTAMPTZ '2012-09-01 00:00:00+00')
    COLUMNS (p.id AS personId, p.firstName, p.lastName, m.MessageId AS messageId, m.imageFile, m.content,
             m.creationDate)
)
WHERE personId IN (SELECT id FROM friend)
ORDER BY creationDate DESC, messageId
LIMIT 20;

-- IC10 friend_recommendation
WITH candidate AS (
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person WHERE p.id <> {{person_id}})
        COLUMNS (p.id)
    )
    EXCEPT
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
),
post AS (
    SELECT creatorId, postId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.ParentMessageId IS NULL)
        COLUMNS (p.id AS creatorId, m.MessageId AS postId)
    )
    WHERE creatorId IN (SELECT id FROM candidate)
),
interesting AS (
    SELECT DISTINCT postId
    FROM GRAPH_TABLE (snb
        MATCH (m:Message)-[:hasTag]->(:Tag)<-[:hasInterest]-(s:Person WHERE s.id = {{person_id}})
        COLUMNS (m.MessageId AS postId)
    )
),
score AS (
    SELECT p.creatorId, count(i.postId) - count(*) FILTER (WHERE i.postId IS NULL) AS commonInterestScore
    FROM post AS p
    LEFT JOIN interesting AS i ON i.postId = p.postId
    GROUP BY p.creatorId
)
SELECT g.id, g.firstName, g.lastName, coalesce(s.commonInterestScore, 0) AS commonInterestScore, g.gender, g.cityName
FROM candidate AS c
JOIN GRAPH_TABLE (snb
    MATCH (p:Person WHERE (extract(month FROM p.birthday) = 5 AND extract(day FROM p.birthday) >= 21)
                       OR (extract(month FROM p.birthday) = 6 AND extract(day FROM p.birthday) < 22))
          -[:isLocatedIn]->(c:City)
    COLUMNS (p.id, p.firstName, p.lastName, p.gender, c.name AS cityName)
) AS g ON g.id = c.id
LEFT JOIN score AS s ON s.creatorId = c.id
ORDER BY commonInterestScore DESC, g.id
LIMIT 10;

-- IC11 job_referral
WITH friend AS (
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
    UNION
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person WHERE p.id <> {{person_id}})
        COLUMNS (p.id)
    )
)
SELECT personId, firstName, lastName, companyName, workFrom
FROM GRAPH_TABLE (snb
    MATCH (p:Person)-[w:workAt WHERE w.workFrom < 2011]->(o:Company)-[:isLocatedIn]->(c:Country WHERE c.name = 'India')
    COLUMNS (p.id AS personId, p.firstName, p.lastName, o.name AS companyName, w.workFrom)
)
WHERE personId IN (SELECT id FROM friend)
ORDER BY workFrom, personId, companyName DESC
LIMIT 10;

-- IC12 expert_search
SELECT id, firstName, lastName, array_agg(DISTINCT tagName ORDER BY tagName) AS tagNames,
       count(DISTINCT commentId) AS replyCount
FROM GRAPH_TABLE (snb
    MATCH TRAIL (s:Person WHERE s.id = {{person_id}})-[:knows]->(f:Person)<-[:hasCreator]-(c:Message)
          -[:replyOf]->(p:Message WHERE p.ParentMessageId IS NULL)-[:hasTag]->(t:Tag)
          -[:hasType]->(:TagClass)-[:isSubclassOf]->{0,}(tc:TagClass WHERE tc.name = 'Athlete')
    COLUMNS (f.id, f.firstName, f.lastName, t.name AS tagName, c.MessageId AS commentId)
)
GROUP BY id, firstName, lastName
ORDER BY replyCount DESC, id
LIMIT 20;

-- IC13 single_shortest_path
SELECT coalesce(max(hops), -1) AS shortestPathLength
FROM GRAPH_TABLE (snb
    MATCH p = ANY SHORTEST (a:Person WHERE a.id = {{person_id}})-[:knows]->{0,}(b:Person WHERE b.id = {{far_person_id}})
    COLUMNS (path_length(p) AS hops)
);

-- IC14 trusted_connection_paths
WITH step AS (
    SELECT persons, a, b
    FROM GRAPH_TABLE (snb
        MATCH ALL SHORTEST (s:Person WHERE s.id = {{person_id}})(()-[:knows]->(v:Person)){0,}
              (t:Person WHERE t.id = {{far_person_id}})
        ONE ROW PER STEP (x, k, y)
        COLUMNS (ARRAY[s.id] || array_agg(v.id) AS persons, least(x.id, y.id) AS a, greatest(x.id, y.id) AS b)
    )
),
score AS (
    SELECT a, b, sum(CASE WHEN toPost THEN 1 ELSE 0.5 END) AS score
    FROM (
        SELECT least(creatorId, replierId) AS a, greatest(creatorId, replierId) AS b, toPost
        FROM GRAPH_TABLE (snb
            MATCH (p:Person)<-[:hasCreator]-(m:Message)<-[:replyOf]-(:Message)-[:hasCreator]->(q:Person)
            COLUMNS (p.id AS creatorId, q.id AS replierId, m.ParentMessageId IS NULL AS toPost)
        )
    ) AS reply
    WHERE (a, b) IN (SELECT a, b FROM step)
    GROUP BY a, b
)
SELECT persons AS personIdsInPath, coalesce(sum(c.score), 0) AS pathWeight
FROM step AS s
LEFT JOIN score AS c ON c.a = s.a AND c.b = s.b
GROUP BY persons
ORDER BY pathWeight DESC, personIdsInPath;

-- IC14v2 cheapest_connection_path
SELECT cost
FROM GRAPH_TABLE (snb
    MATCH p = ANY CHEAPEST (a:Person WHERE a.id = {{person_id}})-[i:interacts COST i.weight]->{0,}
          (b:Person WHERE b.id = {{far_person_id}})
    COLUMNS (path_cost(p) AS cost)
);

-- BI1 posting_summary
WITH message AS (
    SELECT *
    FROM GRAPH_TABLE (snb
        MATCH (m:Message WHERE m.creationDate < TIMESTAMPTZ '2011-12-01 00:00:00+00')
        COLUMNS (m.creationDate, m.ParentMessageId, m.length, m.content)
    )
)
SELECT extract(year FROM creationDate) AS messageYear, ParentMessageId IS NOT NULL AS isComment,
       CASE WHEN length < 40 THEN 0 WHEN length < 80 THEN 1 WHEN length < 160 THEN 2 ELSE 3 END AS lengthCategory,
       count(*) AS messageCount, avg(CAST(length AS BIGINT)) AS averageMessageLength,
       sum(CAST(length AS BIGINT)) AS sumMessageLength,
       count(*) / (SELECT 0.0 + count(*) FROM message) AS percentageOfMessages
FROM message
WHERE content IS NOT NULL
GROUP BY messageYear, isComment, lengthCategory
ORDER BY messageYear DESC, isComment, lengthCategory;

-- BI2 tag_evolution
WITH tag AS (
    SELECT id, name
    FROM GRAPH_TABLE (snb MATCH (t:Tag)-[:hasType]->(c:TagClass WHERE c.name = 'MusicalArtist') COLUMNS (t.id, t.name))
),
detail AS (
    SELECT tagId,
           count(*) FILTER (WHERE creationDate < TIMESTAMPTZ '2012-06-01 00:00:00+00' + INTERVAL '100 days') AS countWindow1,
           count(*) FILTER (WHERE creationDate >= TIMESTAMPTZ '2012-06-01 00:00:00+00' + INTERVAL '100 days') AS countWindow2
    FROM GRAPH_TABLE (snb
        MATCH (m:Message WHERE m.creationDate >= TIMESTAMPTZ '2012-06-01 00:00:00+00'
                           AND m.creationDate < TIMESTAMPTZ '2012-06-01 00:00:00+00' + INTERVAL '200 days')
              -[:hasTag]->(t:Tag)-[:hasType]->(c:TagClass WHERE c.name = 'MusicalArtist')
        COLUMNS (t.id AS tagId, m.creationDate)
    )
    GROUP BY tagId
)
SELECT t.name, coalesce(d.countWindow1, 0) AS countWindow1, coalesce(d.countWindow2, 0) AS countWindow2,
       abs(coalesce(d.countWindow1, 0) - coalesce(d.countWindow2, 0)) AS diff
FROM tag AS t
LEFT JOIN detail AS d ON d.tagId = t.id
ORDER BY diff DESC, t.name
LIMIT 100;

-- BI3 popular_topics_in_country
SELECT forumId, title, forumCreationDate, moderatorId, count(*) AS messageCount
FROM GRAPH_TABLE (snb
    MATCH (co:Country WHERE co.name = 'China')<-[:isPartOf]-(:City)<-[:isLocatedIn]-(p:Person)
          <-[:hasModerator]-(f:Forum)-[:containerOf]->(m:Message)
    COLUMNS (f.id AS forumId, f.title, f.creationDate AS forumCreationDate, p.id AS moderatorId, m.MessageId AS messageId)
)
WHERE messageId IN (
    SELECT messageId
    FROM GRAPH_TABLE (snb
        MATCH (m:Message)-[:hasTag]->(:Tag)-[:hasType]->(c:TagClass WHERE c.name = 'MusicalArtist')
        COLUMNS (m.MessageId AS messageId)
    )
)
GROUP BY forumId, title, forumCreationDate, moderatorId
ORDER BY messageCount DESC, forumId
LIMIT 20;

-- BI4 top_message_creators
WITH popularity AS (
    SELECT forumId, max(members) AS maxMembers
    FROM (
        SELECT forumId, countryId, count(*) AS members
        FROM GRAPH_TABLE (snb
            MATCH (f:Forum)-[:hasMember]->(:Person)-[:isLocatedIn]->(:City)-[:isPartOf]->(c:Country)
            COLUMNS (f.id AS forumId, c.id AS countryId)
        )
        GROUP BY forumId, countryId
    ) AS perCountry
    GROUP BY forumId
),
popular AS (
    SELECT p.forumId
    FROM popularity AS p
    JOIN GRAPH_TABLE (snb
        MATCH (f:Forum WHERE f.creationDate > TIMESTAMPTZ '2010-12-01 00:00:00+00')
        COLUMNS (f.id AS forumId)
    ) AS f ON f.forumId = p.forumId
    ORDER BY p.maxMembers DESC, p.forumId
    LIMIT 100
),
member AS (
    SELECT DISTINCT personId, firstName, lastName, creationDate
    FROM GRAPH_TABLE (snb
        MATCH (f:Forum)-[:hasMember]->(p:Person)
        COLUMNS (f.id AS forumId, p.id AS personId, p.firstName, p.lastName, p.creationDate)
    )
    WHERE forumId IN (SELECT forumId FROM popular)
),
written AS (
    SELECT personId, count(*) AS messageCount
    FROM GRAPH_TABLE (snb
        MATCH (f:Forum)-[:containerOf]->(m:Message)-[:hasCreator]->(p:Person)
        COLUMNS (f.id AS forumId, p.id AS personId)
    )
    WHERE forumId IN (SELECT forumId FROM popular)
    GROUP BY personId
)
SELECT m.personId, m.firstName, m.lastName, m.creationDate, coalesce(w.messageCount, 0) AS messageCount
FROM member AS m
LEFT JOIN written AS w ON w.personId = m.personId
ORDER BY messageCount DESC, m.personId
LIMIT 100;

-- BI5 active_posters
WITH tagged AS (
    SELECT creatorId, messageId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message)-[:hasTag]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (p.id AS creatorId, m.MessageId AS messageId)
    )
),
replies AS (
    SELECT parentId, count(*) AS replyCount
    FROM GRAPH_TABLE (snb MATCH (c:Message)-[:replyOf]->(m:Message) COLUMNS (m.MessageId AS parentId))
    GROUP BY parentId
),
likes AS (
    SELECT messageId, count(*) AS likeCount
    FROM GRAPH_TABLE (snb MATCH (:Person)-[:likes]->(m:Message) COLUMNS (m.MessageId AS messageId))
    GROUP BY messageId
),
detail AS (
    SELECT t.creatorId, sum(coalesce(r.replyCount, 0)) AS replyCount, sum(coalesce(l.likeCount, 0)) AS likeCount,
           count(*) AS messageCount
    FROM tagged AS t
    LEFT JOIN replies AS r ON r.parentId = t.messageId
    LEFT JOIN likes AS l ON l.messageId = t.messageId
    GROUP BY t.creatorId
)
SELECT creatorId, replyCount, likeCount, messageCount, messageCount + 2 * replyCount + 10 * likeCount AS score
FROM detail
ORDER BY score DESC, creatorId
LIMIT 100;

-- BI6 authoritative_users
WITH tagged AS (
    SELECT creatorId, messageId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message)-[:hasTag]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (p.id AS creatorId, m.MessageId AS messageId)
    )
),
liker AS (
    SELECT likerId, messageId
    FROM GRAPH_TABLE (snb MATCH (l:Person)-[:likes]->(m:Message) COLUMNS (l.id AS likerId, m.MessageId AS messageId))
),
posterWithLiker AS (
    SELECT DISTINCT t.creatorId AS person1Id, l.likerId AS person2Id
    FROM tagged AS t
    LEFT JOIN liker AS l ON l.messageId = t.messageId
),
popularity AS (
    SELECT creatorId AS person2Id, count(*) AS popularityScore
    FROM GRAPH_TABLE (snb MATCH (p:Person)<-[:hasCreator]-(:Message)<-[:likes]-(:Person) COLUMNS (p.id AS creatorId))
    GROUP BY creatorId
)
SELECT pl.person1Id, sum(coalesce(ps.popularityScore, 0)) AS authorityScore
FROM posterWithLiker AS pl
LEFT JOIN popularity AS ps ON ps.person2Id = pl.person2Id
GROUP BY pl.person1Id
ORDER BY authorityScore DESC, pl.person1Id
LIMIT 100;

-- BI7 related_topics
WITH tagged AS (
    SELECT messageId
    FROM GRAPH_TABLE (snb
        MATCH (m:Message)-[:hasTag]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (m.MessageId AS messageId)
    )
)
SELECT relatedTag, count(*) AS count
FROM GRAPH_TABLE (snb
    MATCH (m:Message)<-[:replyOf]-(c:Message)-[:hasTag]->(t:Tag)
    COLUMNS (m.MessageId AS parentId, c.MessageId AS commentId, t.name AS relatedTag)
)
WHERE parentId IN (SELECT messageId FROM tagged)
  AND commentId NOT IN (SELECT messageId FROM tagged)
GROUP BY relatedTag
ORDER BY count DESC, relatedTag
LIMIT 100;

-- BI8 central_person
WITH interested AS (
    SELECT personId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)-[:hasInterest]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (p.id AS personId)
    )
),
messageScore AS (
    SELECT personId, count(*) AS messageScore
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.creationDate > TIMESTAMPTZ '2011-01-01 00:00:00+00'
                                                   AND m.creationDate < TIMESTAMPTZ '2012-01-01 00:00:00+00')
              -[:hasTag]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (p.id AS personId)
    )
    GROUP BY personId
),
personScore AS (
    SELECT coalesce(i.personId, s.personId) AS personId,
           CASE WHEN i.personId IS NULL THEN 0 ELSE 100 END + coalesce(s.messageScore, 0) AS score
    FROM interested AS i
    FULL JOIN messageScore AS s ON s.personId = i.personId
)
SELECT p.personId, p.score, coalesce(sum(f.score), 0) AS friendsScore
FROM personScore AS p
LEFT JOIN GRAPH_TABLE (snb MATCH (a:Person)-[:knows]->(b:Person) COLUMNS (a.id AS a, b.id AS b)) AS k
       ON k.a = p.personId
LEFT JOIN personScore AS f ON f.personId = k.b
GROUP BY p.personId, p.score
ORDER BY p.score + coalesce(sum(f.score), 0) DESC, p.personId
LIMIT 100;

-- BI9 thread_initiators
WITH thread AS (
    SELECT rootPostId, count(*) AS messageCount
    FROM GRAPH_TABLE (snb
        MATCH (m:Message WHERE m.creationDate BETWEEN TIMESTAMPTZ '2011-01-01 00:00:00+00'
                                                  AND TIMESTAMPTZ '2011-04-01 00:00:00+00')
        COLUMNS (m.RootPostId AS rootPostId)
    )
    GROUP BY rootPostId
)
SELECT g.personId, g.firstName, g.lastName, count(*) AS threadCount, sum(t.messageCount) AS messageCount
FROM GRAPH_TABLE (snb
    MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.ParentMessageId IS NULL
                                               AND m.creationDate BETWEEN TIMESTAMPTZ '2011-01-01 00:00:00+00'
                                                                      AND TIMESTAMPTZ '2011-04-01 00:00:00+00')
    COLUMNS (p.id AS personId, p.firstName, p.lastName, m.MessageId AS postId)
) AS g
JOIN thread AS t ON t.rootPostId = g.postId
GROUP BY g.personId, g.firstName, g.lastName
ORDER BY messageCount DESC, g.personId
LIMIT 100;

-- BI10 experts_in_social_circle
WITH near AS (
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(p:Person) COLUMNS (p.id))
    UNION
    SELECT id
    FROM GRAPH_TABLE (snb MATCH (s:Person WHERE s.id = {{person_id}})-[:knows]->(:Person)-[:knows]->(p:Person) COLUMNS (p.id))
),
expert AS (
    SELECT y AS id
    FROM GRAPH_TABLE (snb MATCH (x:Person)-[:knows]->(:Person)-[:knows]->(y:Person) COLUMNS (x.id AS x, y.id AS y))
    WHERE x IN (SELECT id FROM near)
    EXCEPT
    SELECT id FROM near
),
message AS (
    SELECT DISTINCT creatorId, messageId
    FROM GRAPH_TABLE (snb
        MATCH (c:Country WHERE c.name = 'China')<-[:isPartOf]-(:City)<-[:isLocatedIn]-(p:Person)
              <-[:hasCreator]-(m:Message)-[:hasTag]->(:Tag)-[:hasType]->(tc:TagClass WHERE tc.name = 'MusicalArtist')
        COLUMNS (p.id AS creatorId, m.MessageId AS messageId)
    )
    WHERE creatorId IN (SELECT id FROM expert)
)
SELECT m.creatorId, t.tagName, count(*) AS messageCount
FROM message AS m
JOIN GRAPH_TABLE (snb MATCH (m:Message)-[:hasTag]->(t:Tag) COLUMNS (m.MessageId AS messageId, t.name AS tagName)) AS t
  ON t.messageId = m.messageId
GROUP BY m.creatorId, t.tagName
ORDER BY messageCount DESC, t.tagName, m.creatorId
LIMIT 100;

-- BI11 friend_triangles
WITH local AS (
    SELECT id
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)-[:isLocatedIn]->(:City)-[:isPartOf]->(c:Country WHERE c.name = 'India')
        COLUMNS (p.id)
    )
)
SELECT count(*)
FROM GRAPH_TABLE (snb
    MATCH (a:Person)-[k1:knows]->(b:Person)-[k2:knows]->(c:Person)-[k3:knows]->(a)
    WHERE a.id < b.id AND b.id < c.id
      AND k1.creationDate BETWEEN TIMESTAMPTZ '2010-01-01 00:00:00+00' AND TIMESTAMPTZ '2013-01-01 00:00:00+00'
      AND k2.creationDate BETWEEN TIMESTAMPTZ '2010-01-01 00:00:00+00' AND TIMESTAMPTZ '2013-01-01 00:00:00+00'
      AND k3.creationDate BETWEEN TIMESTAMPTZ '2010-01-01 00:00:00+00' AND TIMESTAMPTZ '2013-01-01 00:00:00+00'
    COLUMNS (a.id AS a, b.id AS b, c.id AS c)
)
WHERE a IN (SELECT id FROM local) AND b IN (SELECT id FROM local) AND c IN (SELECT id FROM local);

-- BI12 message_count_distribution
WITH written AS (
    SELECT g.id, count(m.messageId) AS messageCount
    FROM GRAPH_TABLE (snb MATCH (p:Person) COLUMNS (p.id)) AS g
    LEFT JOIN GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.content IS NOT NULL AND m.length < 100
                                                   AND m.creationDate > TIMESTAMPTZ '2011-01-01 00:00:00+00'
                                                   AND m.RootPostLanguage IN ('es', 'fr'))
        COLUMNS (p.id AS creatorId, m.MessageId AS messageId)
    ) AS m ON m.creatorId = g.id
    GROUP BY g.id
)
SELECT messageCount, count(*) AS personCount
FROM written
GROUP BY messageCount
ORDER BY personCount DESC, messageCount DESC;

-- BI13 zombies
WITH person AS (
    SELECT id, creationDate
    FROM GRAPH_TABLE (snb
        MATCH (p:Person WHERE p.creationDate < TIMESTAMPTZ '2012-11-01 00:00:00+00')-[:isLocatedIn]->(:City)
              -[:isPartOf]->(c:Country WHERE c.name = 'India')
        COLUMNS (p.id, p.creationDate)
    )
),
written AS (
    SELECT creatorId, count(*) AS messages
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE m.creationDate <= TIMESTAMPTZ '2012-11-01 00:00:00+00')
        WHERE m.creationDate >= p.creationDate
        COLUMNS (p.id AS creatorId)
    )
    GROUP BY creatorId
),
zombie AS (
    SELECT p.id
    FROM person AS p
    LEFT JOIN written AS w ON w.creatorId = p.id
    WHERE coalesce(w.messages, 0)
          < 12 * 2012 + 11 - (12 * extract(year FROM p.creationDate) + extract(month FROM p.creationDate)) + 1
),
liked AS (
    SELECT creatorId, likerId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(:Message)
              <-[:likes]-(l:Person WHERE l.creationDate < TIMESTAMPTZ '2012-11-01 00:00:00+00')
        COLUMNS (p.id AS creatorId, l.id AS likerId)
    )
    WHERE creatorId IN (SELECT id FROM zombie)
),
score AS (
    SELECT creatorId, count(*) AS totalLikeCount,
           count(*) FILTER (WHERE likerId IN (SELECT id FROM zombie)) AS zombieLikeCount
    FROM liked
    GROUP BY creatorId
)
SELECT z.id, coalesce(s.zombieLikeCount, 0) AS zombieLikeCount, coalesce(s.totalLikeCount, 0) AS totalLikeCount,
       CASE WHEN s.totalLikeCount > 0 THEN CAST(s.zombieLikeCount AS FLOAT) / s.totalLikeCount ELSE 0 END AS zombieScore
FROM zombie AS z
LEFT JOIN score AS s ON s.creatorId = z.id
ORDER BY zombieScore DESC, z.id
LIMIT 100;

-- BI14 international_dialog
WITH pair AS (
    SELECT *
    FROM GRAPH_TABLE (snb
        MATCH (co1:Country WHERE co1.name = 'India')<-[:isPartOf]-(c:City)<-[:isLocatedIn]-(p1:Person)-[:knows]->(p2:Person)
              -[:isLocatedIn]->(:City)-[:isPartOf]->(co2:Country WHERE co2.name = 'China')
        COLUMNS (p1.id AS person1Id, p2.id AS person2Id, c.id AS cityId, c.name AS cityName)
    )
),
reply AS (
    SELECT DISTINCT replierId, authorId
    FROM GRAPH_TABLE (snb
        MATCH (a:Person)<-[:hasCreator]-(:Message)<-[:replyOf]-(:Message)-[:hasCreator]->(r:Person)
        COLUMNS (r.id AS replierId, a.id AS authorId)
    )
),
liked AS (
    SELECT DISTINCT likerId, authorId
    FROM GRAPH_TABLE (snb
        MATCH (l:Person)-[:likes]->(:Message)-[:hasCreator]->(a:Person)
        COLUMNS (l.id AS likerId, a.id AS authorId)
    )
),
scored AS (
    SELECT p.person1Id, p.person2Id, p.cityId, p.cityName,
           CASE WHEN EXISTS (SELECT 1 FROM reply AS r WHERE r.replierId = p.person1Id AND r.authorId = p.person2Id)
                THEN 4 ELSE 0 END
         + CASE WHEN EXISTS (SELECT 1 FROM reply AS r WHERE r.replierId = p.person2Id AND r.authorId = p.person1Id)
                THEN 1 ELSE 0 END
         + CASE WHEN EXISTS (SELECT 1 FROM liked AS l WHERE l.likerId = p.person1Id AND l.authorId = p.person2Id)
                THEN 10 ELSE 0 END
         + CASE WHEN EXISTS (SELECT 1 FROM liked AS l WHERE l.likerId = p.person2Id AND l.authorId = p.person1Id)
                THEN 1 ELSE 0 END AS score
    FROM pair AS p
),
best AS (
    SELECT DISTINCT ON (cityId) person1Id, person2Id, cityName, score
    FROM scored
    ORDER BY cityId, score DESC, person1Id, person2Id
)
SELECT person1Id, person2Id, cityName, score
FROM best
ORDER BY score DESC, person1Id, person2Id
LIMIT 100;

-- BI15 trusted_connection_paths_in_forums
SELECT coalesce(max(cost), -1) AS weight
FROM GRAPH_TABLE (snb
    MATCH p = ANY CHEAPEST (a:Person WHERE a.id = {{person_id}})-[t:trusts COST t.weight]->{0,}
          (b:Person WHERE b.id = {{far_person_id}})
    COLUMNS (path_cost(p) AS cost)
);

-- BI16 fake_news_detection
WITH knows AS (
    SELECT * FROM GRAPH_TABLE (snb MATCH (a:Person)-[:knows]->(b:Person) COLUMNS (a.id AS a, b.id AS b))
),
subgraphA AS (
    SELECT DISTINCT personId, messageId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE CAST(m.creationDate AS DATE) = DATE '2012-01-04')
              -[:hasTag]->(t:Tag WHERE t.name = 'Genghis_Khan')
        COLUMNS (p.id AS personId, m.MessageId AS messageId)
    )
),
personA AS (
    SELECT s.personId, count(DISTINCT s.messageId) AS cm
    FROM subgraphA AS s
    LEFT JOIN knows AS k ON k.a = s.personId AND k.b IN (SELECT personId FROM subgraphA)
    GROUP BY s.personId
    HAVING count(DISTINCT k.b) <= 4
),
subgraphB AS (
    SELECT DISTINCT personId, messageId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message WHERE CAST(m.creationDate AS DATE) = DATE '2012-01-05')
              -[:hasTag]->(t:Tag WHERE t.name = 'Genghis_Khan')
        COLUMNS (p.id AS personId, m.MessageId AS messageId)
    )
),
personB AS (
    SELECT s.personId, count(DISTINCT s.messageId) AS cm
    FROM subgraphB AS s
    LEFT JOIN knows AS k ON k.a = s.personId AND k.b IN (SELECT personId FROM subgraphB)
    GROUP BY s.personId
    HAVING count(DISTINCT k.b) <= 4
)
SELECT a.personId, a.cm AS messageCountA, b.cm AS messageCountB
FROM personA AS a
JOIN personB AS b ON b.personId = a.personId
ORDER BY a.cm + b.cm DESC, a.personId
LIMIT 20;

-- BI17 information_propagation
WITH tagged AS (
    SELECT *
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)<-[:hasCreator]-(m:Message)-[:hasTag]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (m.MessageId AS messageId, m.creationDate, p.id AS creatorId, m.ContainerForumId AS forumId,
                 m.ParentMessageId AS parentId)
    )
),
member AS (
    SELECT * FROM GRAPH_TABLE (snb MATCH (f:Forum)-[:hasMember]->(p:Person) COLUMNS (f.id AS forumId, p.id AS personId))
)
SELECT m1.creatorId, count(DISTINCT m2.messageId) AS messageCount
FROM tagged AS m1
JOIN tagged AS m2 ON m1.creationDate + INTERVAL '8 hours' < m2.creationDate
JOIN tagged AS c ON c.parentId = m2.messageId
JOIN member AS member2 ON member2.forumId = m1.forumId AND member2.personId = c.creatorId
JOIN member AS member3 ON member3.forumId = m1.forumId AND member3.personId = m2.creatorId
WHERE m1.forumId <> m2.forumId
  AND member2.personId <> member3.personId
  AND NOT EXISTS (SELECT 1 FROM member AS member1 WHERE member1.forumId = m2.forumId AND member1.personId = m1.creatorId)
GROUP BY m1.creatorId
ORDER BY messageCount DESC, m1.creatorId
LIMIT 10;

-- BI18 friend_recommendation
WITH interested AS (
    SELECT personId
    FROM GRAPH_TABLE (snb
        MATCH (p:Person)-[:hasInterest]->(t:Tag WHERE t.name = 'Augustine_of_Hippo')
        COLUMNS (p.id AS personId)
    )
)
SELECT person1Id, person2Id, count(*) AS mutualFriendCount
FROM GRAPH_TABLE (snb
    MATCH (p1:Person)-[:knows]->(:Person)<-[:knows]-(p2:Person)
    WHERE p1.id <> p2.id
    COLUMNS (p1.id AS person1Id, p2.id AS person2Id)
)
WHERE person1Id IN (SELECT personId FROM interested)
  AND person2Id IN (SELECT personId FROM interested)
  AND NOT EXISTS (
      SELECT 1
      FROM GRAPH_TABLE (snb
          MATCH (a:Person WHERE a.id = person2Id)-[:knows]->(b:Person WHERE b.id = person1Id)
          COLUMNS (a.id)
      )
  )
GROUP BY person1Id, person2Id
ORDER BY mutualFriendCount DESC, person1Id, person2Id
LIMIT 20;

-- BI19 interaction_path_between_cities
SELECT person1, person2, cost
FROM GRAPH_TABLE (snb
    MATCH (c1:City WHERE c1.id = {{city1_id}})<-[:isLocatedIn]-(a:Person),
          (c2:City WHERE c2.id = {{city2_id}})<-[:isLocatedIn]-(b:Person),
          p = ANY CHEAPEST (a)-[i:interacts COST i.weight]->{0,}(b)
    COLUMNS (a.id AS person1, b.id AS person2, path_cost(p) AS cost)
)
QUALIFY cost = min(cost) OVER ()
ORDER BY person1, person2;

-- BI20 recruitment
SELECT id, cost
FROM GRAPH_TABLE (snb
    MATCH (c:Company WHERE c.name = {{company}})<-[:workAt]-(e:Person WHERE e.id <> {{student_id}}),
          p = ANY CHEAPEST (e)-[s:studiedWith COST s.weight]->{0,}(q:Person WHERE q.id = {{student_id}})
    COLUMNS (e.id, path_cost(p) AS cost)
)
QUALIFY cost = min(cost) OVER ()
ORDER BY id
LIMIT 20;

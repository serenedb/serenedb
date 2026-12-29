INSERT INTO TagClass SELECT id, name, url, SubclassOfTagClassId FROM read_parquet({{TagClass}}) ORDER BY id;

INSERT INTO Tag SELECT id, name, url, TypeTagClassId FROM read_parquet({{Tag}}) ORDER BY id;

INSERT INTO Country
SELECT id, name, url, PartOfPlaceId FROM read_parquet({{Place}}) WHERE type = 'Country' ORDER BY id;

INSERT INTO City SELECT id, name, url, PartOfPlaceId FROM read_parquet({{Place}}) WHERE type = 'City' ORDER BY id;

INSERT INTO Company
SELECT id, name, url, LocationPlaceId FROM read_parquet({{Organisation}}) WHERE type = 'Company' ORDER BY id;

INSERT INTO University
SELECT id, name, url, LocationPlaceId FROM read_parquet({{Organisation}}) WHERE type = 'University' ORDER BY id;

INSERT INTO Person
SELECT creationDate, id, firstName, lastName, gender, birthday, locationIP, browserUsed, LocationCityId, language, email
FROM read_parquet({{Person}})
ORDER BY id;

INSERT INTO Forum SELECT creationDate, id, title, ModeratorPersonId FROM read_parquet({{Forum}}) ORDER BY id;

INSERT INTO Message
WITH RECURSIVE thread(MessageId, RootPostId, RootPostLanguage, ContainerForumId) AS (
    SELECT id, id, language, ContainerForumId FROM read_parquet({{Post}})
    UNION ALL
    SELECT c.id, t.RootPostId, t.RootPostLanguage, t.ContainerForumId
    FROM read_parquet({{Comment}}) AS c
    JOIN thread AS t ON t.MessageId = coalesce(c.ParentPostId, c.ParentCommentId)
)
SELECT *
FROM (
    SELECT creationDate, id AS MessageId, id AS RootPostId, language AS RootPostLanguage, content, imageFile, locationIP,
           browserUsed, length, CreatorPersonId, ContainerForumId, LocationCountryId, NULL AS ParentMessageId
    FROM read_parquet({{Post}})
    UNION ALL
    SELECT c.creationDate, c.id, t.RootPostId, t.RootPostLanguage, c.content, NULL, c.locationIP, c.browserUsed, c.length,
           c.CreatorPersonId, t.ContainerForumId, c.LocationCountryId, coalesce(c.ParentPostId, c.ParentCommentId)
    FROM thread AS t
    JOIN read_parquet({{Comment}}) AS c ON c.id = t.MessageId
)
ORDER BY MessageId;

INSERT INTO Person_knows_Person
SELECT creationDate, a, b
FROM (
    SELECT creationDate, Person1Id AS a, Person2Id AS b FROM read_parquet({{Person_knows_Person}})
    UNION ALL
    SELECT creationDate, Person2Id, Person1Id FROM read_parquet({{Person_knows_Person}})
)
ORDER BY a, b;

INSERT INTO Forum_hasMember_Person
SELECT creationDate, ForumId, PersonId FROM read_parquet({{Forum_hasMember_Person}}) ORDER BY ForumId, PersonId;

INSERT INTO Person_hasInterest_Tag
SELECT creationDate, PersonId, TagId FROM read_parquet({{Person_hasInterest_Tag}}) ORDER BY PersonId, TagId;

INSERT INTO Person_likes_Message
SELECT creationDate, PersonId, MessageId
FROM (
    SELECT creationDate, PersonId, PostId AS MessageId FROM read_parquet({{Person_likes_Post}})
    UNION ALL
    SELECT creationDate, PersonId, CommentId FROM read_parquet({{Person_likes_Comment}})
)
ORDER BY PersonId, MessageId;

INSERT INTO Message_hasTag_Tag
SELECT creationDate, MessageId, TagId
FROM (
    SELECT creationDate, PostId AS MessageId, TagId FROM read_parquet({{Post_hasTag_Tag}})
    UNION ALL
    SELECT creationDate, CommentId, TagId FROM read_parquet({{Comment_hasTag_Tag}})
)
ORDER BY MessageId, TagId;

INSERT INTO Person_studyAt_University
SELECT creationDate, PersonId, UniversityId, classYear
FROM read_parquet({{Person_studyAt_University}})
ORDER BY PersonId, UniversityId;

INSERT INTO Person_workAt_Company
SELECT creationDate, PersonId, CompanyId, workFrom FROM read_parquet({{Person_workAt_Company}}) ORDER BY PersonId, CompanyId;

INSERT INTO Person_interacts_Person
WITH reply AS (
    SELECT least(m.CreatorPersonId, c.CreatorPersonId) AS a, greatest(m.CreatorPersonId, c.CreatorPersonId) AS b, count(*) AS replies
    FROM Message AS m
    JOIN Message AS c ON c.ParentMessageId = m.MessageId
    GROUP BY a, b
)
SELECT k.Person1Id, k.Person2Id, greatest(round(40 - sqrt(r.replies)), 1)
FROM Person_knows_Person AS k
JOIN reply AS r ON r.a = least(k.Person1Id, k.Person2Id) AND r.b = greatest(k.Person1Id, k.Person2Id)
ORDER BY k.Person1Id, k.Person2Id;

INSERT INTO Person_studiedWith_Person
SELECT k.Person1Id, k.Person2Id, min(abs(a.classYear - b.classYear)) + 1
FROM Person_knows_Person AS k
JOIN Person_studyAt_University AS a ON a.PersonId = k.Person1Id
JOIN Person_studyAt_University AS b ON b.PersonId = k.Person2Id AND b.UniversityId = a.UniversityId
GROUP BY k.Person1Id, k.Person2Id
ORDER BY k.Person1Id, k.Person2Id;

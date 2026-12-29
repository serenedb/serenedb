CREATE TABLE TagClass (id BIGINT PRIMARY KEY, name TEXT, url TEXT, SubclassOfTagClassId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Tag (id BIGINT PRIMARY KEY, name TEXT, url TEXT, TypeTagClassId BIGINT) WITH (compaction_interval = 0);

CREATE TABLE Country (id BIGINT PRIMARY KEY, name TEXT, url TEXT, PartOfContinentId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE City (id BIGINT PRIMARY KEY, name TEXT, url TEXT, PartOfCountryId BIGINT) WITH (compaction_interval = 0);

CREATE TABLE Company (id BIGINT PRIMARY KEY, name TEXT, url TEXT, LocationPlaceId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE University (id BIGINT PRIMARY KEY, name TEXT, url TEXT, LocationPlaceId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Person (
    creationDate TIMESTAMPTZ,
    id BIGINT PRIMARY KEY,
    firstName TEXT,
    lastName TEXT,
    gender TEXT,
    birthday DATE,
    locationIP TEXT,
    browserUsed TEXT,
    LocationCityId BIGINT,
    speaks TEXT,
    email TEXT
) WITH (compaction_interval = 0);

CREATE TABLE Forum (creationDate TIMESTAMPTZ, id BIGINT PRIMARY KEY, title TEXT, ModeratorPersonId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Message (
    creationDate TIMESTAMPTZ,
    MessageId BIGINT PRIMARY KEY,
    RootPostId BIGINT,
    RootPostLanguage TEXT,
    content TEXT,
    imageFile TEXT,
    locationIP TEXT,
    browserUsed TEXT,
    length INTEGER,
    CreatorPersonId BIGINT,
    ContainerForumId BIGINT,
    LocationCountryId BIGINT,
    ParentMessageId BIGINT
) WITH (compaction_interval = 0);

CREATE TABLE Person_knows_Person (creationDate TIMESTAMPTZ, Person1Id BIGINT, Person2Id BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Forum_hasMember_Person (creationDate TIMESTAMPTZ, ForumId BIGINT, PersonId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Person_hasInterest_Tag (creationDate TIMESTAMPTZ, PersonId BIGINT, TagId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Person_likes_Message (creationDate TIMESTAMPTZ, PersonId BIGINT, MessageId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Message_hasTag_Tag (creationDate TIMESTAMPTZ, MessageId BIGINT, TagId BIGINT)
WITH (compaction_interval = 0);

CREATE TABLE Person_studyAt_University (creationDate TIMESTAMPTZ, PersonId BIGINT, UniversityId BIGINT, classYear INTEGER)
WITH (compaction_interval = 0);

CREATE TABLE Person_workAt_Company (creationDate TIMESTAMPTZ, PersonId BIGINT, CompanyId BIGINT, workFrom INTEGER)
WITH (compaction_interval = 0);

CREATE TABLE Person_interacts_Person (Person1Id BIGINT, Person2Id BIGINT, weight DOUBLE)
WITH (compaction_interval = 0);

CREATE TABLE Person_studiedWith_Person (Person1Id BIGINT, Person2Id BIGINT, weight DOUBLE)
WITH (compaction_interval = 0);

CREATE VIEW Person_trusts_Person AS
WITH reply AS (
    SELECT least(m.CreatorPersonId, c.CreatorPersonId) AS a, greatest(m.CreatorPersonId, c.CreatorPersonId) AS b,
           sum(CASE WHEN m.ParentMessageId IS NULL THEN 1 ELSE 0.5 END) AS score
    FROM Forum AS f
    JOIN Message AS m ON m.ContainerForumId = f.id
    JOIN Message AS c ON c.ParentMessageId = m.MessageId
    WHERE f.creationDate BETWEEN TIMESTAMPTZ '2011-01-01 00:00:00+00' AND TIMESTAMPTZ '2012-01-01 00:00:00+00'
    GROUP BY a, b
)
SELECT k.Person1Id, k.Person2Id, 1 / (1 + coalesce(r.score, 0)::DOUBLE) AS weight
FROM Person_knows_Person AS k
LEFT JOIN reply AS r ON r.a = least(k.Person1Id, k.Person2Id) AND r.b = greatest(k.Person1Id, k.Person2Id);

CREATE PROPERTY GRAPH snb
    VERTEX TABLES (
        Person LABEL Person,
        Forum LABEL Forum,
        Message LABEL Message,
        Tag LABEL Tag,
        TagClass LABEL TagClass,
        City LABEL City,
        Country LABEL Country,
        Company LABEL Company,
        University LABEL University
    )
    EDGE TABLES (
        Person_knows_Person AS knows KEY (Person1Id, Person2Id)
            SOURCE KEY (Person1Id) REFERENCES Person (id)
            DESTINATION KEY (Person2Id) REFERENCES Person (id)
            LABEL knows,
        Person_interacts_Person AS interacts KEY (Person1Id, Person2Id)
            SOURCE KEY (Person1Id) REFERENCES Person (id)
            DESTINATION KEY (Person2Id) REFERENCES Person (id)
            LABEL interacts,
        Person_studiedWith_Person AS studiedWith KEY (Person1Id, Person2Id)
            SOURCE KEY (Person1Id) REFERENCES Person (id)
            DESTINATION KEY (Person2Id) REFERENCES Person (id)
            LABEL studiedWith,
        Person_trusts_Person AS trusts KEY (Person1Id, Person2Id)
            SOURCE KEY (Person1Id) REFERENCES Person (id)
            DESTINATION KEY (Person2Id) REFERENCES Person (id)
            LABEL trusts,
        Forum_hasMember_Person AS hasMember KEY (ForumId, PersonId)
            SOURCE KEY (ForumId) REFERENCES Forum (id)
            DESTINATION KEY (PersonId) REFERENCES Person (id)
            LABEL hasMember,
        Person_hasInterest_Tag AS hasInterest KEY (PersonId, TagId)
            SOURCE KEY (PersonId) REFERENCES Person (id)
            DESTINATION KEY (TagId) REFERENCES Tag (id)
            LABEL hasInterest,
        Person_likes_Message AS likes KEY (PersonId, MessageId)
            SOURCE KEY (PersonId) REFERENCES Person (id)
            DESTINATION KEY (MessageId) REFERENCES Message (MessageId)
            LABEL likes,
        Message_hasTag_Tag AS hasTag KEY (MessageId, TagId)
            SOURCE KEY (MessageId) REFERENCES Message (MessageId)
            DESTINATION KEY (TagId) REFERENCES Tag (id)
            LABEL hasTag,
        Person_studyAt_University AS studyAt KEY (PersonId, UniversityId)
            SOURCE KEY (PersonId) REFERENCES Person (id)
            DESTINATION KEY (UniversityId) REFERENCES University (id)
            LABEL studyAt,
        Person_workAt_Company AS workAt KEY (PersonId, CompanyId)
            SOURCE KEY (PersonId) REFERENCES Person (id)
            DESTINATION KEY (CompanyId) REFERENCES Company (id)
            LABEL workAt,
        Message AS hasCreator KEY (MessageId)
            SOURCE KEY (MessageId) REFERENCES Message (MessageId)
            DESTINATION KEY (CreatorPersonId) REFERENCES Person (id)
            LABEL hasCreator NO PROPERTIES,
        Message AS replyOf KEY (MessageId)
            SOURCE KEY (MessageId) REFERENCES Message (MessageId)
            DESTINATION KEY (ParentMessageId) REFERENCES Message (MessageId)
            LABEL replyOf NO PROPERTIES,
        Message AS containerOf KEY (MessageId)
            SOURCE KEY (ContainerForumId) REFERENCES Forum (id)
            DESTINATION KEY (MessageId) REFERENCES Message (MessageId)
            LABEL containerOf NO PROPERTIES,
        Message AS messageIsLocatedIn KEY (MessageId)
            SOURCE KEY (MessageId) REFERENCES Message (MessageId)
            DESTINATION KEY (LocationCountryId) REFERENCES Country (id)
            LABEL isLocatedIn NO PROPERTIES,
        Person AS personIsLocatedIn KEY (id)
            SOURCE KEY (id) REFERENCES Person (id)
            DESTINATION KEY (LocationCityId) REFERENCES City (id)
            LABEL isLocatedIn NO PROPERTIES,
        Company AS companyIsLocatedIn KEY (id)
            SOURCE KEY (id) REFERENCES Company (id)
            DESTINATION KEY (LocationPlaceId) REFERENCES Country (id)
            LABEL isLocatedIn NO PROPERTIES,
        University AS universityIsLocatedIn KEY (id)
            SOURCE KEY (id) REFERENCES University (id)
            DESTINATION KEY (LocationPlaceId) REFERENCES City (id)
            LABEL isLocatedIn NO PROPERTIES,
        City AS isPartOf KEY (id)
            SOURCE KEY (id) REFERENCES City (id)
            DESTINATION KEY (PartOfCountryId) REFERENCES Country (id)
            LABEL isPartOf NO PROPERTIES,
        Tag AS hasType KEY (id)
            SOURCE KEY (id) REFERENCES Tag (id)
            DESTINATION KEY (TypeTagClassId) REFERENCES TagClass (id)
            LABEL hasType NO PROPERTIES,
        TagClass AS isSubclassOf KEY (id)
            SOURCE KEY (id) REFERENCES TagClass (id)
            DESTINATION KEY (SubclassOfTagClassId) REFERENCES TagClass (id)
            LABEL isSubclassOf NO PROPERTIES,
        Forum AS hasModerator KEY (id)
            SOURCE KEY (id) REFERENCES Forum (id)
            DESTINATION KEY (ModeratorPersonId) REFERENCES Person (id)
            LABEL hasModerator NO PROPERTIES
    );

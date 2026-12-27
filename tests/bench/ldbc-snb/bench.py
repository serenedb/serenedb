import json
import shutil
import subprocess

from testlib.bench import api

DATASETS = "https://datasets.ldbcouncil.org/bi-pre-audit"
SNAPSHOT = "graphs/csv/bi/composite-merged-fk/initial_snapshot"
STAMP = "'creationDate': 'TIMESTAMPTZ'"
ENTITIES = {
    "static/Organisation": "'id': 'BIGINT', 'type': 'VARCHAR', 'name': 'VARCHAR', 'url': 'VARCHAR', "
                           "'LocationPlaceId': 'BIGINT'",
    "static/Place": "'id': 'BIGINT', 'name': 'VARCHAR', 'url': 'VARCHAR', 'type': 'VARCHAR', 'PartOfPlaceId': 'BIGINT'",
    "static/Tag": "'id': 'BIGINT', 'name': 'VARCHAR', 'url': 'VARCHAR', 'TypeTagClassId': 'BIGINT'",
    "static/TagClass": "'id': 'BIGINT', 'name': 'VARCHAR', 'url': 'VARCHAR', 'SubclassOfTagClassId': 'BIGINT'",
    "dynamic/Person": f"{STAMP}, 'id': 'BIGINT', 'firstName': 'VARCHAR', 'lastName': 'VARCHAR', 'gender': 'VARCHAR', "
                      "'birthday': 'DATE', 'locationIP': 'VARCHAR', 'browserUsed': 'VARCHAR', "
                      "'LocationCityId': 'BIGINT', 'language': 'VARCHAR', 'email': 'VARCHAR'",
    "dynamic/Forum": f"{STAMP}, 'id': 'BIGINT', 'title': 'VARCHAR', 'ModeratorPersonId': 'BIGINT'",
    "dynamic/Post": f"{STAMP}, 'id': 'BIGINT', 'imageFile': 'VARCHAR', 'locationIP': 'VARCHAR', "
                    "'browserUsed': 'VARCHAR', 'language': 'VARCHAR', 'content': 'VARCHAR', 'length': 'INTEGER', "
                    "'CreatorPersonId': 'BIGINT', 'ContainerForumId': 'BIGINT', 'LocationCountryId': 'BIGINT'",
    "dynamic/Comment": f"{STAMP}, 'id': 'BIGINT', 'locationIP': 'VARCHAR', 'browserUsed': 'VARCHAR', "
                       "'content': 'VARCHAR', 'length': 'INTEGER', 'CreatorPersonId': 'BIGINT', "
                       "'LocationCountryId': 'BIGINT', 'ParentPostId': 'BIGINT', 'ParentCommentId': 'BIGINT'",
    "dynamic/Person_knows_Person": f"{STAMP}, 'Person1Id': 'BIGINT', 'Person2Id': 'BIGINT'",
    "dynamic/Forum_hasMember_Person": f"{STAMP}, 'ForumId': 'BIGINT', 'PersonId': 'BIGINT'",
    "dynamic/Person_hasInterest_Tag": f"{STAMP}, 'PersonId': 'BIGINT', 'TagId': 'BIGINT'",
    "dynamic/Person_likes_Post": f"{STAMP}, 'PersonId': 'BIGINT', 'PostId': 'BIGINT'",
    "dynamic/Person_likes_Comment": f"{STAMP}, 'PersonId': 'BIGINT', 'CommentId': 'BIGINT'",
    "dynamic/Post_hasTag_Tag": f"{STAMP}, 'PostId': 'BIGINT', 'TagId': 'BIGINT'",
    "dynamic/Comment_hasTag_Tag": f"{STAMP}, 'CommentId': 'BIGINT', 'TagId': 'BIGINT'",
    "dynamic/Person_studyAt_University": f"{STAMP}, 'PersonId': 'BIGINT', 'UniversityId': 'BIGINT', "
                                         "'classYear': 'INTEGER'",
    "dynamic/Person_workAt_Company": f"{STAMP}, 'PersonId': 'BIGINT', 'CompanyId': 'BIGINT', 'workFrom': 'INTEGER'",
}
NAMES = [entity.split("/")[1] for entity in ENTITIES]
PARAMETERS = """
CREATE TABLE knows AS
SELECT Person1Id AS a, Person2Id AS b FROM 'Person_knows_Person.parquet'
UNION ALL
SELECT Person2Id, Person1Id FROM 'Person_knows_Person.parquet';
CREATE TABLE start AS SELECT a AS id FROM knows GROUP BY a ORDER BY count(*) DESC, a LIMIT 1;
CREATE TABLE reached AS
WITH RECURSIVE step(id, hops) AS (
    SELECT id, 0 FROM start
    UNION
    SELECT k.b, s.hops + 1 FROM step AS s JOIN knows AS k ON k.a = s.id WHERE s.hops < 6
)
SELECT id, min(hops) AS hops FROM step GROUP BY id;
CREATE TABLE reply AS
SELECT DISTINCT c.CreatorPersonId AS a, coalesce(p.CreatorPersonId, r.CreatorPersonId) AS b
FROM 'Comment.parquet' AS c
LEFT JOIN 'Post.parquet' AS p ON p.id = c.ParentPostId
LEFT JOIN 'Comment.parquet' AS r ON r.id = c.ParentCommentId;
CREATE TABLE crowded AS
SELECT LocationCityId AS id, row_number() OVER (ORDER BY count(*) DESC, LocationCityId) AS place
FROM 'Person.parquet'
GROUP BY LocationCityId;
CREATE TABLE classmate AS
SELECT DISTINCT k.a, k.b
FROM knows AS k
JOIN 'Person_studyAt_University.parquet' AS s ON s.PersonId = k.a
JOIN 'Person_studyAt_University.parquet' AS t ON t.PersonId = k.b AND t.UniversityId = s.UniversityId;
CREATE TABLE student AS SELECT a AS id FROM classmate GROUP BY a ORDER BY count(*) DESC, a LIMIT 1;
CREATE TABLE fellow AS
WITH RECURSIVE near(id) AS (
    SELECT id FROM student
    UNION
    SELECT c.b FROM near AS n JOIN classmate AS c ON c.a = n.id
)
SELECT id FROM near;
SELECT
    (SELECT id FROM start) AS person_id,
    (SELECT c.ParentPostId
     FROM 'Comment.parquet' AS c
     JOIN 'Post.parquet' AS p ON p.id = c.ParentPostId
     WHERE p.CreatorPersonId = (SELECT id FROM start)
     GROUP BY c.ParentPostId
     ORDER BY count(*) DESC, c.ParentPostId
     LIMIT 1) AS message_id,
    (SELECT p.firstName
     FROM (SELECT DISTINCT k3.b AS id
           FROM knows AS k1
           JOIN knows AS k2 ON k2.a = k1.b
           JOIN knows AS k3 ON k3.a = k2.b
           WHERE k1.a = (SELECT id FROM start)
           UNION
           SELECT k2.b FROM knows AS k1 JOIN knows AS k2 ON k2.a = k1.b WHERE k1.a = (SELECT id FROM start)
           UNION
           SELECT b FROM knows WHERE a = (SELECT id FROM start)) AS near
     JOIN 'Person.parquet' AS p ON p.id = near.id
     WHERE near.id <> (SELECT id FROM start)
     GROUP BY p.firstName
     ORDER BY count(*) DESC, p.firstName
     LIMIT 1) AS first_name,
    (SELECT r.id
     FROM reached AS r
     WHERE EXISTS (SELECT 1 FROM knows AS k JOIN reply AS x ON x.a = k.a AND x.b = k.b WHERE k.a = r.id)
     ORDER BY r.hops DESC, r.id
     LIMIT 1) AS far_person_id,
    (SELECT id FROM crowded WHERE place = 1) AS city1_id,
    (SELECT id FROM crowded WHERE place = 2) AS city2_id,
    (SELECT id FROM student) AS student_id,
    (SELECT o.name
     FROM fellow AS f
     JOIN 'Person_workAt_Company.parquet' AS w ON w.PersonId = f.id
     JOIN 'Organisation.parquet' AS o ON o.id = w.CompanyId
     WHERE o.id NOT IN (SELECT CompanyId
                        FROM 'Person_workAt_Company.parquet'
                        WHERE PersonId = (SELECT id FROM student))
     GROUP BY o.id, o.name
     ORDER BY count(*) DESC, o.id
     LIMIT 1) AS company
"""


class SnbInstance(api.SqlInstance):
    def bind(self, parameters):
        self.parameters = parameters
        return self

    def run(self, case):
        sql = api.substitute(case.sql, self.parameters)
        return api.Outcome(api.digest(self.conn.query(sql), case.check))

    def explain(self, case):
        return super().explain(api.Case(case.id, api.substitute(case.sql, self.parameters)))


class LdbcSnb(api.SqlBenchmark):
    name = "ldbc-snb"
    scales = {"smoke": ("sf0.1",), "ci": ("sf0.1",), "sf1": ("sf1",)}
    large_scale = "sf1"
    cost = {"smoke": 600.0, "ci": 1200.0, "sf1": 3600.0}
    disk_gb = {"smoke": (0.1, 1.0), "ci": (0.1, 1.0), "sf1": (0.5, 6.0)}
    instance = SnbInstance

    def prepare(self, env):
        (sf,) = env.params
        archive = env.download(f"{DATASETS}/bi-{sf}-composite-merged-fk.tar.zst")

        def build(tmp):
            raw = tmp / "raw"
            raw.mkdir()
            subprocess.run(["tar", "--zstd", "-xf", str(archive), "-C", str(raw), "--strip-components=1",
                            "--exclude=*.crc", "--wildcards", f"*/{SNAPSHOT}/*.csv*"], check=True)
            env.shell("".join(f"COPY (SELECT * FROM read_csv('raw/{SNAPSHOT}/{entity}/*.csv*', delim = '|', "
                              f"header = true, columns = {{{columns}}})) TO '{entity.split('/')[1]}.parquet' "
                              f"(FORMAT parquet); " for entity, columns in ENTITIES.items()), tmp)
            shutil.rmtree(raw)
            (tmp / "parameters.json").write_text(json.dumps(env.shell(PARAMETERS, tmp)[-1]))

        self.folder = env.prepared(f"bi-{sf}_{api.file_digest(__file__)[:12]}", build)

    def inputs(self, env):
        return tuple(self.folder / f"{name}.parquet" for name in NAMES)

    def substitutions(self, env):
        return {name: api.sql_string(self.folder / f"{name}.parquet") for name in NAMES}

    def open(self, env, side):
        parameters = json.loads((self.folder / "parameters.json").read_text())
        return super().open(env, side).bind({k: api.sql_string(v) if isinstance(v, str) else v
                                             for k, v in parameters.items()})

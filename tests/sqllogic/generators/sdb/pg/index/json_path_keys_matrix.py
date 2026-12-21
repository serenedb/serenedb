import json

from sqllogic_gen import Test

t = Test("Searches on the paths of a JSON column against the same searches on "
         "an index that names each path as an expression key: the rows and "
         "their BM25 scores are the same, over three segments and again after "
         "deletes and a merge.", seed=29)
rng = t.rng

VOCAB = ["quick", "quack", "quiet", "brown", "brawn", "fox", "box", "fix",
         "the", "dog", "dot", "red", "car", "auto", "automobile", "Fox"]
WORDS = [
    "'fox'", "'the'", "'absent'",
    "ts_phrase('quick brown')", "ts_phrase('the', 1, 'fox')",
    "ts_phrase('the', [0, 2], 'dog')", "ts_phrase('fox brown', slop := 3)",
    "ts_starts_with('qu')", "ts_like('b%n')", "ts_like('%o%')",
    "ts_regexp('qu.*k')", "ts_levenshtein('quik', 1)",
    "ts_levenshtein('brwn', 1)", "ts_between('b', 'd', true, false)",
    "ts_lt('car')", "ts_ge('red')",
    "ts_any(['fox', 'red', 'absent'])", "ts_any(['fox', 'red', 'the'], 2)",
    "ts_all(['fox', 'the'])", "('fox'::TSQUERY || 'dog')",
    "('fox'::TSQUERY && 'the')", "(ts_phrase('quick') ## ts_like('br%n'))",
    "(ts_starts_with('qu') ## ts_phrase('fox'))",
    "to_tsquery('fox AND (red OR \"the dog\")')",
    "plainto_tsquery('quick fox')", "phraseto_tsquery('the dog')",
    "websearch_to_tsquery('fox or \"red car\"')",
]
SCORED = ["'fox'", "'the'", "ts_phrase('quick brown')",
          "ts_any(['fox', 'red', 'the'])", "ts_all(['fox', 'the'])",
          "ts_starts_with('qu')", "('fox'::TSQUERY ^ 2 || 'dog')"]
TITLE = "(doc->'title')"
TEXT = "(doc->'body'->'text')"
TAGS = "(doc->'tags')::JSON[]"
SCORE = "(doc->'score')::DOUBLE"


def sentence(low, high):
    return " ".join(rng.choice(VOCAB) for _ in range(rng.randint(low, high)))


def document():
    doc = {}
    if rng.random() < 0.85:
        doc["title"] = None if rng.random() < 0.05 else sentence(1, 5)
    if rng.random() < 0.8:
        body = {"lang": rng.choice(["en", "de"])}
        if rng.random() < 0.9:
            body["text"] = sentence(4, 14)
        doc["body"] = body
    if rng.random() < 0.7:
        doc["tags"] = None if rng.random() < 0.05 else [
            rng.choice([sentence(1, 2), rng.randint(0, 5),
                        None if rng.random() < 0.4 else sentence(1, 2)])
            for _ in range(rng.randint(0, 4))]
    if rng.random() < 0.7:
        doc["score"] = rng.choice([1, 2.5, 7, -3, 1e3, None])
    keys = list(doc)
    rng.shuffle(keys)
    return {key: doc[key] for key in keys}


def same(condition):
    t.same_rows(f"SELECT id FROM jpk_paths WHERE {condition}",
                f"SELECT id FROM jpk_keys WHERE {condition}")


def same_scores(condition):
    def scored(index):
        return (f"SELECT id, round(BM25({index}.tableoid)::numeric, 5) AS s "
                f"FROM {index} WHERE {condition}")
    t.same_scores(scored("jpk_paths"), scored("jpk_keys"))


def check_all():
    for query in WORDS:
        for path in (TITLE, TEXT, TAGS):
            same(f"{path} @@ {query}")
    for query in SCORED:
        for path in (TITLE, TEXT, TAGS):
            same_scores(f"{path} @@ {query}")
    for path in (TITLE, TEXT, TAGS):
        for query in WORDS:
            same(f"NOT ({path} @@ {query})")
        same(f"{path} @@ !!'fox'::TSQUERY")
        same(f"{path} @@ ('the'::TSQUERY && !!'fox'::TSQUERY)")
        same(f"{path} @@ ('the'::TSQUERY || !!'fox'::TSQUERY)")
        same(f"{path} @@ 'the' AND NOT ({path} @@ 'fox')")
        same_scores(f"{path} @@ 'the' AND NOT ({path} @@ 'fox')")
        same_scores(f"NOT ({path} @@ 'fox')")
        same_scores(f"{path} @@ 'fox' OR {path} IS NULL")
    for path in (TITLE, TEXT, TAGS, SCORE):
        same(f"{path} IS NULL")
        same(f"{path} IS NOT NULL")
        same_scores(f"{path} IS NULL")
        same_scores(f"{path} IS NOT NULL")
        same(f"{path} IS NULL AND {TITLE} @@ 'fox'")
        same(f"{path} IS NOT NULL AND {TITLE} @@ 'fox'")
        same(f"{path} IS NULL OR {TITLE} @@ 'fox'")
        same(f"NOT ({path} IS NULL OR {TITLE} @@ 'fox')")
        same(f"NOT ({path} IS NULL AND {TITLE} @@ 'fox')")
    for query in ("ts_ge(4)", "ts_between(1, 3, true, true)"):
        same(f"NOT (({TAGS})::DOUBLE[] @@ {query})")
        same(f"({TAGS})::DOUBLE[] @@ {query} AND NOT ({TAGS} @@ 'fox')")
        same(f"NOT (({TAGS})::DOUBLE[] @@ {query} OR {TITLE} @@ 'fox')")
        same(f"NOT (({TAGS})::DOUBLE[] @@ {query} AND {TITLE} @@ 'fox')")
    same(f"{SCORE} <> 7")
    same(f"NOT ({SCORE} = 7)")
    same(f"{SCORE} NOT IN (1, 7)")
    same(f"NOT ({SCORE} > 2)")
    same(f"{SCORE} NOT BETWEEN 2 AND 7")
    same(f"{SCORE} <> 7 AND {TITLE} @@ 'fox'")
    same_scores(f"{SCORE} <> 7 AND {TITLE} @@ 'fox'")
    same(f"NOT ({TITLE} @@ 'fox' OR {TEXT} @@ 'dog')")
    same(f"NOT ({TITLE} @@ 'fox' AND {TEXT} @@ 'dog')")
    same(f"NOT ({TITLE} @@ 'fox' OR {SCORE} = 7 OR {TAGS} @@ 'red')")
    same(f"NOT ({TITLE} @@ 'fox' AND {SCORE} > 1 AND {TAGS} @@ 'red')")
    same(f"NOT ({TITLE} @@ 'fox' OR ({TEXT} @@ 'the' AND {SCORE} > 1))")
    same(f"NOT ({TITLE} @@ 'fox' OR id < 40)")
    same(f"NOT ({TITLE} @@ 'fox' AND id < 40)")
    same(f"{TITLE} @@ 'fox' OR NOT ({TEXT} @@ 'the')")
    same(f"NOT ({SCORE} = 7 OR ({TITLE} @@ 'fox' OR {TEXT} @@ 'the' "
         f"OR {TAGS} @@ 'red')::min_match(2))")
    for low, high in ((2, 7), (-3, 1), (8, 9)):
        same(f"{SCORE} BETWEEN {low} AND {high}")
        same(f"{SCORE} > {low} AND {SCORE} < {high}")
        same(f"({TAGS})::DOUBLE[] @@ ts_between({low}, {high}, true, true)")
    same(f"{SCORE} IN (1, 7, 1000)")
    same(f"({TAGS})::DOUBLE[] @@ ts_ge(4) AND ({TAGS})::DOUBLE[] @@ ts_le(1)")
    same(f"{TAGS} @@ ts_ge('q') AND {TAGS} @@ ts_le('c')")
    same(f"{TITLE} @@ 'fox' AND {TEXT} @@ 'fox'")
    same(f"{TITLE} @@ 'fox' OR {TEXT} @@ 'dog'")
    same(f"{TITLE} @@ ts_starts_with('b') OR {TEXT} @@ ts_starts_with('br')")
    same(f"{TITLE} @@ ts_ge('f') AND {TEXT} @@ ts_le('b')")
    same(f"({TITLE} @@ 'fox' OR {TEXT} @@ 'the' OR {TAGS} @@ 'red')"
         "::min_match(2)")
    same(f"({TITLE} @@ 'fox' OR {SCORE} = 7) AND id % 3 = 1")
    same(f"{TEXT} @@ 'the' AND {SCORE} > 1 AND {TITLE} @@ ts_like('%o%')")
    same_scores(f"{TITLE} @@ 'fox' OR {TEXT} @@ 'the'")
    same_scores(f"{TITLE} @@ 'fox' AND {TEXT} @@ 'the' AND {SCORE} > 1")


t.dictionary("jpk_en", "split_text() | normalize_tokens('en_US.UTF-8', "
             "accent := false) WITH (frequency, position, norm)")
t.dictionary("jpk_kw", "keyword()")
t.table("jpk", "id INTEGER PRIMARY KEY, doc JSON")
t.index("jpk_paths", "jpk", "id, doc jpk_en")
t.index("jpk_keys", "jpk", f"id, ({TITLE}) jpk_en, ({TEXT}) jpk_en, "
        f"({TAGS}) jpk_en, (doc->'score') jpk_kw")
for batch in range(3):
    t.insert("jpk", [f"({batch * 60 + i}, '{json.dumps(document())}')"
                     for i in range(60)])
    t.statement("VACUUM (FLUSH_TABLE) jpk")

t.section("Three segments.")
check_all()

t.section("After deletes and a merge.")
t.statement("DELETE FROM jpk WHERE id % 4 = 0")
t.statement("VACUUM (COMPACT_TABLE) jpk")
check_all()
t.write()

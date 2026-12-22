import json

from sqllogic_gen import Test, lit

t = Test("A search of a whole JSON column whose documents are indexed by "
         "path, against the rows a model of the documents finds: a word, a "
         "pattern or a range matches in any string at any path, a phrase in "
         "one string or in the strings of one array, keys and other values "
         "never match, and AND, OR and NOT combine rows. Several segments "
         "with paths of their own, then deletes, updates and a merge.",
         seed=59)
rng = t.rng

WORDS = ["ant", "ants", "bee", "beet", "cat", "cot", "dog", "eel"]
KEYS = ["title", "body", "user", "tags", "ant", "bee", "a.b", ""]
OTHER = [7, 0.5, True, False, None]
NULL = object()


def text():
    return " ".join(rng.choices(WORDS, k=rng.choice([0, 1, 1, 2, 3, 5])))


def value(depth, keys):
    kind = rng.random()
    if depth == 0 or kind < 0.55:
        return text() if rng.random() < 0.75 else rng.choice(OTHER)
    if kind < 0.75:
        return [value(depth - 1, keys) for _ in range(rng.randrange(4))]
    return document(depth - 1, keys)


def document(depth, keys):
    return {key: value(depth, keys)
            for key in rng.sample(keys, min(len(keys), rng.choice([0, 1, 2, 3])))}


def row(keys):
    kind = rng.random()
    if kind < 0.05:
        return NULL
    if kind < 0.2:
        return value(0, keys)
    if kind < 0.3:
        return [value(2, keys) for _ in range(rng.randrange(4))]
    return document(3, keys)


def strings(node, path=()):
    if isinstance(node, str):
        yield path, node.split()
    elif isinstance(node, dict):
        for key, member in node.items():
            yield from strings(member, (*path, key))
    elif isinstance(node, list):
        for element in node:
            yield from strings(element, (*path, None))


def texts(doc):
    found = {}
    for path, words in strings(doc):
        found.setdefault(path, []).extend(words)
    return list(found.values())


def distance(left, right):
    line = list(range(len(right) + 1))
    for i, a in enumerate(left, 1):
        corner, line[0] = line[0], i
        for j, b in enumerate(right, 1):
            corner, line[j] = line[j], min(line[j] + 1, line[j - 1] + 1,
                                           corner + (a != b))
    return line[-1]


def any_word(accepts):
    return lambda found: any(accepts(word) for words in found for word in words)


def word(name):
    return any_word(lambda other: other == name)


def phrase(*parts):
    def follows(words):
        return any(all(at + i < len(words) and words[at + i] == part
                       for i, part in enumerate(parts) if part is not None)
                   and at + len(parts) <= len(words)
                   for at in range(len(words)))
    return lambda found: any(follows(words) for words in found)


def at_least(count, *leaves):
    return lambda found: sum(leaf(found) for leaf in leaves) >= count


def negated(leaf):
    return lambda found: not leaf(found)


LEAVES = [
    *((f"'{name}'", word(name)) for name in WORDS + ["title", "7", "true"]),
    ("ts_starts_with('be')", any_word(lambda w: w.startswith("be"))),
    ("ts_starts_with('ant')", any_word(lambda w: w.startswith("ant"))),
    ("ts_starts_with('x')", any_word(lambda w: w.startswith("x"))),
    ("ts_like('c_t')", any_word(lambda w: w in ("cat", "cot"))),
    ("ts_like('%ee%')", any_word(lambda w: "ee" in w)),
    ("ts_like('%t')", any_word(lambda w: w.endswith("t"))),
    ("ts_regexp('ants?')", any_word(lambda w: w in ("ant", "ants"))),
    ("ts_regexp('(c.t|do.*)')", any_word(lambda w: w in ("cat", "cot", "dog"))),
    ("ts_levenshtein('cat', 1)", any_word(lambda w: distance("cat", w) <= 1)),
    ("ts_levenshtein('bee', 1)", any_word(lambda w: distance("bee", w) <= 1)),
    ("ts_ge('dog')", any_word(lambda w: w >= "dog")),
    ("ts_lt('bee')", any_word(lambda w: w < "bee")),
    ("ts_between('bee', 'cat', true, true)",
     any_word(lambda w: "bee" <= w <= "cat")),
    ("ts_phrase('ant bee')", phrase("ant", "bee")),
    ("ts_phrase('dog dog')", phrase("dog", "dog")),
    ("ts_phrase('cat', 1, 'dog')", phrase("cat", None, "dog")),
    ("ts_any(['ant', 'eel'])", at_least(1, word("ant"), word("eel"))),
    ("ts_all(['ant', 'eel'])", at_least(2, word("ant"), word("eel"))),
    ("ts_any(['ant', 'bee', 'cat', 'dog'], 2)",
     at_least(2, *map(word, ("ant", "bee", "cat", "dog")))),
    ("ts_any(['ant', 'bee', 'cat', 'dog'], 3)",
     at_least(3, *map(word, ("ant", "bee", "cat", "dog")))),
    ("to_tsquery('ant AND dog')", at_least(2, word("ant"), word("dog"))),
    ("to_tsquery('ant OR dog')", at_least(1, word("ant"), word("dog"))),
    ("to_tsquery('ant AND NOT dog')",
     at_least(2, word("ant"), negated(word("dog")))),
    ("to_tsquery('\"ant bee\" OR do*')",
     at_least(1, phrase("ant", "bee"),
              any_word(lambda w: w.startswith("do")))),
    ("plainto_tsquery('ant dog')", at_least(2, word("ant"), word("dog"))),
    ("phraseto_tsquery('ant bee')", phrase("ant", "bee")),
    ("websearch_to_tsquery('\"ant bee\" -dog')",
     at_least(2, phrase("ant", "bee"), negated(word("dog")))),
]


def conditions():
    for query, accepts in LEAVES:
        yield f"doc @@ {query}", accepts
        yield f"NOT (doc @@ {query})", negated(accepts)
    for _ in range(120):
        picked = [rng.choice(LEAVES) for _ in range(rng.choice([2, 2, 3]))]
        parts, leaves = [], []
        for query, accepts in picked:
            if rng.random() < 0.3:
                parts.append(f"NOT (doc @@ {query})")
                leaves.append(negated(accepts))
            else:
                parts.append(f"doc @@ {query}")
                leaves.append(accepts)
        if rng.random() < 0.5:
            yield " AND ".join(parts), at_least(len(leaves), *leaves)
        else:
            yield " OR ".join(parts), at_least(1, *leaves)


def json_row(id_, doc):
    if doc is NULL:
        return f"({id_}, NULL)"
    return f"({id_}, '{lit(json.dumps(doc, separators=(',', ':')))}')"


CONDITIONS = list(conditions())


def check(rows):
    for condition, accepts in CONDITIONS:
        found = [id_ for id_, doc in rows.items()
                 if doc is not NULL and accepts(texts(doc))]
        listed = ",".join(map(str, sorted(found))) or "NULL"
        t.query("SELECT count(*) AS found, "
                "string_agg(id::VARCHAR, ',' ORDER BY id) AS ids "
                f"FROM jwx_idx WHERE {condition}",
                ["found", "ids"], [[len(found), listed]])


t.dictionary("jwx_words", "split_text() WITH (frequency, position)")
t.statement("CREATE TABLE jwx (id INTEGER PRIMARY KEY, doc JSON) "
            "WITH (compaction_interval = 0)")
t.index("jwx_idx", "jwx", "id, doc jwx_words")

rows = {}
for keys in (KEYS[:3], KEYS[2:], ["only"], KEYS):
    batch = {len(rows) + i: row(keys) for i in range(1, 41)}
    rows |= batch
    t.insert("jwx", [json_row(*item) for item in batch.items()], chunk=None)
    t.statement("VACUUM (FLUSH_TABLE) jwx")

t.section("Four segments with paths of their own.")
check(rows)

t.section("Deleted and updated rows.")
gone = rng.sample(sorted(rows), 40)
t.statement(f"DELETE FROM jwx WHERE id IN ({', '.join(map(str, gone))})")
for id_ in gone:
    del rows[id_]
for id_ in rng.sample(sorted(rows), 10):
    rows[id_] = row(KEYS)
    doc = json_row(id_, rows[id_])[:-1].split(", ", 1)[1]
    t.statement(f"UPDATE jwx SET doc = {doc} WHERE id = {id_}")
check(rows)

t.section("One segment after a merge.")
t.statement("VACUUM (COMPACT_TABLE) jwx")
check(rows)

t.write()

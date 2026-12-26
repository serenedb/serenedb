import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2]
IDENTITY = ["-c", "user.name=test", "-c", "user.email=test@example.com"]
COPIED = "the quick brown fox jumps over the lazy dog while the cat sleeps on the warm mat"


@pytest.fixture
def check(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(SCRIPTS))
    spec = importlib.util.spec_from_file_location("check_docs_under_test", SCRIPTS / "check_docs.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    root = tmp_path / "repo"
    (root / "docs").mkdir(parents=True)
    (root / "tests" / "sqllogic").mkdir(parents=True)
    (root / "scripts").mkdir()
    monkeypatch.setattr(module, "ROOT", root)
    monkeypatch.setattr(module, "DOCS", root / "docs")
    monkeypatch.setattr(module, "TESTS", root / "tests" / "sqllogic")
    monkeypatch.setattr(module, "EXCEPTIONS", root / "scripts" / "check_docs.txt")
    monkeypatch.setattr(module, "CACHE", tmp_path / "cache")
    return module


def git(root, *args):
    return subprocess.run(["git", *IDENTITY, "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def write(root, path, text):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)


def commit(root):
    git(root, "add", "-A")
    git(root, "commit", "-q", "-m", "change")


def problems_of(check, *calls):
    problems = []
    for call in calls:
        call(problems)
    return problems


@pytest.mark.parametrize("config", [None, "diff.noprefix=true", "diff.mnemonicPrefix=true", "diff.external=true",
                                    "diff.interHunkContext=10", "diff.context=5", "diff.renames=false",
                                    "color.diff=always"])
def test_added_lines_are_checked_for_wraps_and_history_words(check, config):
    root = check.ROOT
    git(root, "init", "-q")
    if config:
        git(root, "config", *config.split("="))
    old = "---\ntitle: Old\n---\n\nAn old paragraph\nwrapped before the change.\n\nA line.\n"
    write(root, "docs/old.md", old.replace("Old", "Older"))
    write(root, "docs/moved.md", "Kept as it was\nwhen it moved.\n")
    commit(root)
    write(root, "docs/old.md", old + "\nCurrently not supported.\nAnd this wraps.\n\n- An item\n  that wraps.\n"
                                      "- Another item.\n\n```sql\nSELECT 1\nFROM t;\n```\n\n<SqlLogicTest\n  id=\"x\"\n"
                                      "  hideResult\n/>\n\nTwo spaces at the end  \nmake a line break.\n\n<!--\n"
                                      "A hidden\nnote.\n-->\n")
    git(root, "mv", "docs/moved.md", "docs/renamed.md")
    write(root, "docs/new.md", "---\ndescription: \"Added in a future release.\"\n---\n\nWrapped\ntext.\n")
    write(root, "docs/releases/notes.md", "This is no longer supported.\n")
    problems = []
    for page, added in sorted(check.added_lines().items()):
        check.check_wording(page, added, problems)
    assert problems == [
        "docs/new.md:2: 'in a future release': a page says how things are, without history or plans "
        "(.claude/rules/docs.md)",
        "docs/new.md:6: the paragraph above continues on this line: write each paragraph and list item on one line "
        "(.claude/rules/docs.md)",
        "docs/old.md:10: 'Currently not supported': a page says how things are, without history or plans "
        "(.claude/rules/docs.md)",
        "docs/old.md:11: the paragraph above continues on this line: write each paragraph and list item on one line "
        "(.claude/rules/docs.md)",
        "docs/old.md:14: the paragraph above continues on this line: write each paragraph and list item on one line "
        "(.claude/rules/docs.md)",
    ]


def test_wording_patterns_name_history_and_plans(check):
    flagged = ["It is no longer supported.", "The option is currently limited.", "Not yet implemented.",
               "Starting with version 26.10 it works.", "This was added in 26.9.", "Previously, it failed.",
               "As of v26 the default changed."]
    kept = ["Rows that no longer match are dropped.", "The currently running query.", "Rows not yet flushed.",
            "Create a new table.", "It is now time to insert rows."]
    assert all(any(p.search(line) for p in check.WORDING) for line in flagged)
    assert not any(p.search(line) for p in check.WORDING for line in kept)


def test_pages_are_checked_against_the_corpora_and_the_list(check, monkeypatch):
    root = check.ROOT
    write(root, "docs/copied.md", f"---\ntitle: Copied\n---\n\n{COPIED}.\n")
    write(root, "docs/own.md", "---\ntitle: Own\n---\n\nThis page says everything in words of its own, "
                               "and links the [copied page](copied.md).\n")
    write(root, "docs/alone.md", "---\ntitle: Alone\n---\n\nNothing links to this page at all, and it links "
                                 "the [page of its own](./own.md).\n")
    monkeypatch.setattr(check, "duckdb_pages", lambda: {"DuckDB 2.0 docs, guides/fox": f"Intro. {COPIED}."})
    monkeypatch.setattr(check, "postgres_pages", lambda: {"PostgreSQL docs, intro.sgml": "Unrelated words here."})
    write(root, "scripts/check_docs.txt", "")
    assert problems_of(check, check.check_pages) == [
        "docs/copied.md: 100% of its 8-word sequences are in other docs, most in DuckDB 2.0 docs, guides/fox; "
        "the limit is 25%: write it in your own words",
        "docs/alone.md: no other page links to it: link it from the pages about its topic",
    ]
    write(root, "scripts/check_docs.txt", "copied.md copied\nalone.md unlinked\n")
    assert problems_of(check, check.check_pages) == []
    write(root, "scripts/check_docs.txt", "copied.md copied\nalone.md unlinked\nown.md copied\nown.md unlinked\n"
                                          "gone.md copied\nown.md\nalone.md unlinked\n")
    assert problems_of(check, check.check_pages) == [
        "scripts/check_docs.txt:6: expected '<page> copied|unlinked' or '<link or function> dropped'",
        "scripts/check_docs.txt:7: alone.md is listed twice",
        "docs/gone.md: no such page, remove it from scripts/check_docs.txt",
        "docs/own.md: 0% copied, within the limit: remove its 'copied' line from scripts/check_docs.txt",
        "docs/own.md: other pages link to it: remove its 'unlinked' line from scripts/check_docs.txt",
    ]


def test_drafts_are_left_out_of_the_links(check, monkeypatch):
    root = check.ROOT
    monkeypatch.setattr(check, "duckdb_pages", lambda: {})
    monkeypatch.setattr(check, "postgres_pages", lambda: {})
    write(root, "docs/index.md", "---\ntitle: Home\n---\n\nRead [the guide](guide.md) and "
                                 "[the plan](plans/draft.md#steps).\n")
    write(root, "docs/guide.md", "---\ntitle: Guide\n---\n\nBack to [the home page](index.md).\n")
    write(root, "docs/only.md", "---\ntitle: Only\n---\n\nOnly a draft links to this page.\n")
    write(root, "docs/plans/draft.md", "---\ntitle: Draft\ndraft: true\n---\n\nRead [the other draft](other.md) and "
                                       "[the page only a draft links](../only.md).\n")
    write(root, "docs/plans/other.md", "---\ntitle: Other\ndraft: true\n---\n\nBack to [the draft](draft.md).\n")
    write(root, "scripts/check_docs.txt", "plans/other.md unlinked\n")
    assert problems_of(check, check.check_pages) == [
        "docs/only.md: no other page links to it: link it from the pages about its topic",
        "docs/plans/other.md: a draft, which the site leaves out: remove its 'unlinked' line from "
        "scripts/check_docs.txt",
        "docs/index.md: links to the draft docs/plans/draft.md, which the site leaves out: link a published page "
        "instead",
    ]


def test_a_link_to_a_page_that_does_not_exist_fails_the_check(check, monkeypatch):
    root = check.ROOT
    monkeypatch.setattr(check, "duckdb_pages", lambda: {})
    monkeypatch.setattr(check, "postgres_pages", lambda: {})
    # A page moved since the link was written, as #3383 moved docs/sql/statements/ under docs/reference/.
    write(root, "docs/index.md", "---\ntitle: Home\n---\n\nRead [the guide](guide.md) and "
                                 "[CREATE SUBSCRIPTION](sql/statements/create_subscription/index.md#create-subscription)."
                                 " Another site's page is no page of ours: [the spec]"
                                 "(https://github.com/apache/parquet-format/blob/master/Encryption.md)."
                                 "\n\n```md\nA link in a code block is text: [example](nowhere.md)\n```\n")
    write(root, "docs/guide.md", "---\ntitle: Guide\n---\n\nBack to [the home page](./index.md) and "
                                 "[the statement](reference/sql/statements/create-subscription.md).\n")
    write(root, "docs/reference/sql/statements/create-subscription.md",
          "---\ntitle: CREATE SUBSCRIPTION\n---\n\nSee [the guide](../../../guide.md).\n")
    # The site leaves a draft out, so its links cannot fail the build.
    write(root, "docs/plans/draft.md", "---\ntitle: Draft\ndraft: true\n---\n\nRead [the page](../gone.md).\n")
    write(root, "scripts/check_docs.txt", "")
    assert problems_of(check, check.check_pages) == [
        "docs/index.md: links to docs/sql/statements/create_subscription/index.md, which does not exist, and the "
        "site's build fails on it: link the page where it is now",
    ]
    write(root, "docs/index.md", "---\ntitle: Home\n---\n\nRead [the guide](guide.md) and [CREATE SUBSCRIPTION]"
                                 "(reference/sql/statements/create-subscription.md#create-subscription).\n")
    assert problems_of(check, check.check_pages) == []


def test_corpora_come_from_the_pinned_commits(check, monkeypatch, tmp_path):
    fetched = []

    def fetch(url, commit, paths, name):
        fetched.append((url, commit, paths, name))
        return tmp_path / name

    monkeypatch.setattr(check, "fetch", fetch)
    write(tmp_path, "duckdb-web/docs/1.4/fox.md", "Fox.\n")
    write(tmp_path, "duckdb-web/docs/1.5/fox.md", "Fox.\n")
    write(tmp_path, "duckdb-web/docs/2.0/guides/fox.md", "---\ntitle: Fox\n---\n{% include x %}<b>Fox</b> text.\n")
    write(tmp_path, "postgres/doc/src/sgml/intro.sgml", "<!-- note --><para>Intro &mdash; text.</para>\n")
    assert {name: " ".join(text.split()) for name, text in check.duckdb_pages().items()} == {
        "DuckDB 1.4 docs, fox": "Fox.", "DuckDB 1.5 docs, fox": "Fox.", "DuckDB 2.0 docs, guides/fox": "Fox text."}
    assert {name: " ".join(text.split()) for name, text in check.postgres_pages().items()} == {
        "PostgreSQL docs, intro.sgml": "Intro text."}
    assert fetched == [
        (check.DUCKDB_URL, check.DUCKDB_COMMIT, ["/docs/1.4/", "/docs/1.5/", "/docs/2.0/"], "duckdb-web"),
        (check.POSTGRES_URL, check.POSTGRES_COMMIT, ["/doc/src/sgml/"], "postgres"),
    ]


def test_a_corpus_without_pages_fails_the_check(check, monkeypatch, tmp_path):
    source = tmp_path / "source"
    git(tmp_path, "init", "-q", str(source))
    write(source, "src/libpq.c", "int x;\n")
    write(source, "docs/1.4/a.md", "A page.\n")
    write(source, "docs/2.0/a.md", "A page.\n")
    commit(source)
    sha = git(source, "rev-parse", "HEAD").strip()
    for corpus in ("DUCKDB", "POSTGRES"):
        monkeypatch.setattr(check, f"{corpus}_URL", str(source))
        monkeypatch.setattr(check, f"{corpus}_COMMIT", sha)
    with pytest.raises(SystemExit) as duckdb:
        check.duckdb_pages()
    with pytest.raises(SystemExit) as postgres:
        check.postgres_pages()
    assert [str(duckdb.value), str(postgres.value)] == [
        f"no pages in {check.CACHE}/duckdb-web-{sha}/docs/1.5, checked out from {source} at {sha}",
        f"no pages in {check.CACHE}/postgres-{sha}/doc/src/sgml, checked out from {source} at {sha}",
    ]


def test_fetch_checks_out_the_listed_paths_once(check, tmp_path):
    source = tmp_path / "source"
    git(tmp_path, "init", "-q", str(source))
    write(source, "docs/2.0/a.md", "kept\n")
    write(source, "other/b.md", "left out\n")
    commit(source)
    sha = git(source, "rev-parse", "HEAD").strip()
    target = check.fetch(str(source), sha, ["/docs/"], "web")
    assert (target / "docs" / "2.0" / "a.md").read_text() == "kept\n"
    assert not (target / "other").exists()
    subprocess.run(["rm", "-rf", str(source)], check=True)
    assert check.fetch(str(source), sha, ["/docs/"], "web") == target
    with pytest.raises(SystemExit, match="cannot fetch"):
        check.fetch(str(source), "2" * 40, ["/docs/"], "web")


def test_fetch_uses_the_copy_another_run_fetched_meanwhile(check, monkeypatch, tmp_path):
    source = tmp_path / "source"
    git(tmp_path, "init", "-q", str(source))
    write(source, "docs/a.md", "ours\n")
    commit(source)
    sha = git(source, "rev-parse", "HEAD").strip()
    write(check.CACHE, f"file-{sha}", "not a directory\n")
    with pytest.raises(NotADirectoryError):
        check.fetch(str(source), sha, ["/docs/"], "file")
    run = subprocess.run

    def checkout_beside_another_run(args, **kwargs):
        if args[-1] == "FETCH_HEAD":
            write(check.CACHE, f"web-{sha}/docs/a.md", "theirs\n")
        return run(args, **kwargs)

    monkeypatch.setattr(check.subprocess, "run", checkout_beside_another_run)
    target = check.fetch(str(source), sha, ["/docs/"], "web")
    assert (target / "docs" / "a.md").read_text() == "theirs\n"
    assert sorted(path.name for path in check.CACHE.iterdir()) == [f"file-{sha}", f"web-{sha}"]


def test_main_checks_only_changes_that_touch_the_docs(check, monkeypatch):
    root = check.ROOT
    git(root, "init", "-q")
    write(root, "server/a.cpp", "int a;\n")
    write(root, "docs/page.md", "Text.\n")
    commit(root)
    calls = []
    monkeypatch.setattr(check, "check_pages", lambda problems: calls.append("pages") or {"dropped": {"x"}})
    monkeypatch.setattr(check, "check_removed", lambda problems, dropped: calls.append(("removed", dropped)))
    monkeypatch.setattr(sys, "argv", ["check_docs.py"])
    write(root, "server/a.cpp", "int b;\n")
    assert check.main() == 0
    assert calls == []
    monkeypatch.setattr(sys, "argv", ["check_docs.py", "--all"])
    assert check.main() == 0
    assert calls == ["pages", ("removed", {"x"})]
    monkeypatch.setattr(sys, "argv", ["check_docs.py"])
    write(root, "docs/page.md", "Text\nwrapped.\n")
    write(root, "docs/_category_.json", "{}\n")
    assert check.main() == 1
    assert calls == ["pages", ("removed", {"x"})] * 2


def test_content_a_change_removes_stays_on_a_page(check):
    root = check.ROOT
    git(root, "init", "-q")
    write(root, "docs/guide.md", "---\ntitle: Guide\n---\n\n# Guide\n\n## Setup {#start}\n\nCall `make_it(x)` and read "
                                 "[the spec](https://example.com/spec).\n\n## Use `run(x)`\n\n<a id=\"old-name\"></a>\n\n"
                                 "```sql\n# not a heading\n```\n")
    write(root, "docs/kept.md", "---\ntitle: Kept\n---\n\n## First steps\n\nSee [the site](<https://example.com/site>).\n")
    write(root, "docs/gone.md", "---\ntitle: Gone\n---\n\n## Gone section\n\nUse `vanish()`.\n")
    write(root, "docs/plans/draft.md", "---\ntitle: Draft\ndraft: true\n---\n\nSee [a plan](https://example.com/plan) "
                                       "and `plan_it()`.\n")
    write(root, "docs/same.md", "---\ntitle: Same\n---\n\n## Same section\n\nText.\n")
    commit(root)
    git(root, "rm", "-q", "docs/guide.md", "docs/gone.md", "docs/plans/draft.md")
    write(root, "docs/new/guide.md", "---\nredirect_from:\n    - /docs/guide\ntitle: New guide\n---\n\n# New guide\n\n"
                                     "## Setup\n\nCall `make_it(x)`.\n")
    write(root, "docs/kept.md", "---\ntitle: Kept\n---\n\n## Getting started\n\nNo link.\n")
    write(root, "docs/same.md", "---\ntitle: Same\n---\n\n## Same section\n\nOther text.\n")
    git(root, "add", "-A")
    problems = []
    check.check_removed(problems, set())
    assert problems == [
        "docs/gone.md: no page lists /docs/gone in redirect_from: add it to the page that took its content "
        "(.claude/rules/docs.md)",
        "docs/gone.md: `vanish` is on no page: keep it with its content, or list 'vanish dropped' in "
        "scripts/check_docs.txt if it is wrong (.claude/rules/docs.md)",
        "docs/new/guide.md: the anchor #old-name of docs/guide.md is gone: put <a id=\"old-name\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/new/guide.md: the anchor #start of docs/guide.md is gone: put <a id=\"start\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/new/guide.md: the anchor #use-runx of docs/guide.md is gone: put <a id=\"use-runx\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/guide.md: the link to https://example.com/spec is on no page: keep it with its content, or list "
        "'https://example.com/spec dropped' in scripts/check_docs.txt if it is wrong (.claude/rules/docs.md)",
        "docs/guide.md: `run` is on no page: keep it with its content, or list 'run dropped' in "
        "scripts/check_docs.txt if it is wrong (.claude/rules/docs.md)",
        "docs/kept.md: the anchor #first-steps of docs/kept.md is gone: put <a id=\"first-steps\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/kept.md: the link to https://example.com/site is on no page: keep it with its content, or list "
        "'https://example.com/site dropped' in scripts/check_docs.txt if it is wrong (.claude/rules/docs.md)",
    ]
    problems = []
    check.check_removed(problems, {"https://example.com/spec", "https://example.com/site", "run", "vanish",
                                   "make_it", "https://example.com/new/guide"})
    assert problems == [
        "make_it: on a page again: remove its 'dropped' line from scripts/check_docs.txt",
        "docs/gone.md: no page lists /docs/gone in redirect_from: add it to the page that took its content "
        "(.claude/rules/docs.md)",
        "docs/new/guide.md: the anchor #old-name of docs/guide.md is gone: put <a id=\"old-name\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/new/guide.md: the anchor #start of docs/guide.md is gone: put <a id=\"start\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/new/guide.md: the anchor #use-runx of docs/guide.md is gone: put <a id=\"use-runx\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
        "docs/kept.md: the anchor #first-steps of docs/kept.md is gone: put <a id=\"first-steps\"></a> above the "
        "heading that took its content (.claude/rules/docs.md)",
    ]
    write(root, "docs/new/guide.md", "---\nredirect_from:\n    - /docs/guide\n    - /docs/gone\ntitle: New guide\n---\n\n"
                                     "# New guide\n\n<a id=\"old-name\"></a>\n\n## Setup {#start}\n\nCall `make_it(x)` "
                                     "and read [the spec](https://example.com/spec).\n\n## Use `run(x)`\n\n"
                                     "### Gone section\n\nUse `vanish()`.\n")
    write(root, "docs/kept.md", "---\ntitle: Kept\n---\n\n<a id=\"first-steps\"></a>\n\n## Getting started\n\n"
                                "See [the site](https://example.com/site).\n")
    git(root, "add", "-A")
    problems = []
    check.check_removed(problems, set())
    assert problems == []

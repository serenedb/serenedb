#!/usr/bin/env python3
import argparse
import collections
import os
import pathlib
import re
import subprocess
import sys
import tempfile

import generate_docs
import sqllogic_snippets

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
TESTS = ROOT / "tests" / "sqllogic"
EXCEPTIONS = ROOT / "scripts" / "check_docs.txt"
CACHE = pathlib.Path(os.environ.get("XDG_CACHE_HOME") or pathlib.Path.home() / ".cache") / "serenedb-docs-check"

DUCKDB_URL = "https://github.com/duckdb/duckdb-web.git"
DUCKDB_COMMIT = "e10892a7fce20265a96fc3ef312b67325e6ea5a9"
DUCKDB_VERSIONS = ("1.4", "1.5", "2.0")
POSTGRES_URL = "https://github.com/postgres/postgres.git"
POSTGRES_COMMIT = "f5c41f6681c910b3f69951bf6fb97c6d74605d25"
POSTGRES_DOCS = "doc/src/sgml"

LIMIT = 0.25
WORDS = 8
PAGE_KINDS = ("copied", "unlinked")
KINDS = (*PAGE_KINDS, "dropped")

RELEVANT_RE = re.compile(
    r"^(docs/|tests/sqllogic/(sdb/pg|recovery)/site_docs/"
    r"|scripts/(check_docs\.(py|txt)|generate_docs\.py|sqllogic_snippets\.py)$)")
WORD_RE = re.compile(r"[a-z0-9_]+")
PRODUCT_RE = re.compile(r"\b(duckdb|serenedb|serened|postgresql|postgres|sdb)\b")
FRONTMATTER_RE = re.compile(r"\A---\n.*?\n---\n", re.S)
LIQUID_RE = re.compile(r"\{%.*?%\}|\{\{.*?\}\}", re.S)
TAG_RE = re.compile(r"<[^>]+>")
SGML_COMMENT_RE = re.compile(r"<!--.*?-->", re.S)
ENTITY_RE = re.compile(r"&[a-z0-9_.-]+;")
LINK_RE = re.compile(r"\]\(\s*<?([^)\s#>]*\.mdx?)>?(?:#[^)\s]*)?(?:\s+\"[^\"]*\")?\s*\)")
EXTERNAL_LINK_RE = re.compile(r"\]\(\s*<?(https?://[^)\s>]+)>?")
SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.-]*:", re.I)
FUNCTION_RE = re.compile(r"`([A-Za-z_][A-Za-z0-9_]*)\(")
NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
HEADING_RE = re.compile(r"^(#{1,6})\s+(.*?)\s*$")
ANCHOR_TAG_RE = re.compile(r"<a\s+(?:id|name)=\"([^\"]+)\"")
ANCHOR_DROP_RE = re.compile(r"[^\w\- ]")
HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")

FENCE_RE = re.compile(r"^\s*(```|~~~)")
OPEN_TAG_RE = re.compile(r"^\s*<[A-Za-z][^>]*$")
LIST_ITEM_RE = re.compile(r"^\s*([-*+]|\d+[.)])\s+\S")
TEXT_START_RE = re.compile(r"^\s*([A-Za-z0-9`(\"']|\[(?![^\]]*\]:\s)|\*\*|_)")
BLOCK_START_RE = re.compile(r"^\s*(#|\||>|<|:::|\$\$|import\s|export\s|!\[|\{)")
WORDING = (
    re.compile(r"\bno longer (supported|available|needed|required|necessary|works?|exists?)\b", re.I),
    re.compile(r"\b(is|are) currently\b|\bcurrently (not |un)?(supported|available|implemented|possible|limited)\b", re.I),
    re.compile(r"\bnot yet (supported|implemented|available|possible)\b|\b(supported|implemented|available) yet\b", re.I),
    re.compile(r"\b(in|with) (a|an|the) (future|upcoming|later|next) (release|version)s?\b", re.I),
    re.compile(r"\b(starting|beginning) (with|from|in) (version|release|v?\d)|\bas of (version|release|v?\d)", re.I),
    re.compile(r"\b(was|were) (added|introduced|removed|renamed|deprecated|changed) in\b|\bnew in\b", re.I),
    re.compile(r"^\s*(previously|formerly)\b", re.I),
)


def git(*args):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=True, capture_output=True, text=True).stdout


def untracked():
    return set(git("ls-files", "--others", "--exclude-standard").split())


def changed_files():
    return set(git("diff", "HEAD", "--name-only").split()) | untracked()


def added_lines():
    added = {path: None for path in untracked() if path.startswith("docs/")}
    current = None
    for line in git("diff", "HEAD", "-M", "-U0", "--inter-hunk-context=0", "--no-color", "--no-ext-diff",
                    "--src-prefix=a/", "--dst-prefix=b/", "--", "docs/").splitlines():
        if line.startswith("+++ "):
            current = line[len("+++ b/"):] if line.startswith("+++ b/") else None
            if current:
                added[current] = set()
        elif current and (match := HUNK_RE.match(line)):
            start = int(match.group(1))
            count = 1 if match.group(2) is None else int(match.group(2))
            added[current].update(range(start, start + count))
    return added


def fetch(url, commit, paths, name):
    target = CACHE / f"{name}-{commit}"
    if target.is_dir():
        return target
    CACHE.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=CACHE) as tmp:
        work = pathlib.Path(tmp) / name
        steps = (
            ["init", "-q", str(work)],
            ["-C", str(work), "sparse-checkout", "set", "--no-cone", *paths],
            ["-C", str(work), "fetch", "-q", "--depth", "1", "--filter=blob:none", url, commit],
            ["-C", str(work), "checkout", "-q", "FETCH_HEAD"],
        )
        for step in steps:
            result = subprocess.run(["git", *step], capture_output=True, text=True)
            if result.returncode:
                sys.exit(f"cannot fetch {url} at {commit}: {result.stderr.strip()}")
        try:
            work.rename(target)
        except OSError:
            if not target.is_dir():
                raise
    return target


def corpus_files(url, commit, base, pattern):
    files = sorted(base.rglob(pattern))
    if not files:
        sys.exit(f"no pages in {base}, checked out from {url} at {commit}")
    return files


def duckdb_pages():
    root = fetch(DUCKDB_URL, DUCKDB_COMMIT, [f"/docs/{version}/" for version in DUCKDB_VERSIONS], "duckdb-web")
    pages = {}
    for version in DUCKDB_VERSIONS:
        base = root / "docs" / version
        for path in corpus_files(DUCKDB_URL, DUCKDB_COMMIT, base, "*.md"):
            text = path.read_text(encoding="utf-8", errors="replace")
            text = TAG_RE.sub(" ", LIQUID_RE.sub(" ", FRONTMATTER_RE.sub("", text)))
            pages[f"DuckDB {version} docs, {path.relative_to(base).with_suffix('').as_posix()}"] = text
    return pages


def postgres_pages():
    root = fetch(POSTGRES_URL, POSTGRES_COMMIT, [f"/{POSTGRES_DOCS}/"], "postgres") / POSTGRES_DOCS
    pages = {}
    for path in corpus_files(POSTGRES_URL, POSTGRES_COMMIT, root, "*.sgml"):
        text = path.read_text(encoding="utf-8", errors="replace")
        text = ENTITY_RE.sub(" ", TAG_RE.sub(" ", SGML_COMMENT_RE.sub(" ", text)))
        pages[f"PostgreSQL docs, {path.relative_to(root).as_posix()}"] = text
    return pages


def shingles(text):
    words = WORD_RE.findall(PRODUCT_RE.sub(" dbname ", text.lower()))
    return {hash(" ".join(words[i:i + WORDS])) for i in range(len(words) - WORDS + 1)}


def doc_pages():
    return sorted(path.relative_to(DOCS).as_posix() for path in DOCS.rglob("*") if path.suffix in (".md", ".mdx"))


def copied(pages):
    sources = {}
    for corpus in (duckdb_pages(), postgres_pages()):
        for name, text in corpus.items():
            for shingle in shingles(text):
                sources.setdefault(shingle, name)
    snippets = sqllogic_snippets.load(TESTS)
    report = sqllogic_snippets.Report()
    shares = {}
    for page in pages:
        _, body = generate_docs.split_frontmatter((DOCS / page).read_text(encoding="utf-8"))
        own = shingles(generate_docs.clean(sqllogic_snippets.inline(body, snippets, page, report)))
        found = collections.Counter(sources[shingle] for shingle in own if shingle in sources)
        top = found.most_common(1)[0][0] if found else ""
        shares[page] = (sum(found.values()) / max(len(own), 1), top)
    return shares


def page_links(pages):
    drafts, links = set(), {}
    for page in pages:
        meta, body = generate_docs.split_frontmatter((DOCS / page).read_text(encoding="utf-8"))
        if meta.get("draft") == "true":
            drafts.add(page)
        links[page] = {generate_docs.linked_page(page, target) for target in LINK_RE.findall(body)} - {page}
    return drafts, links


def prose(body):
    """The page's text outside fenced code, where a markdown link is a link the site resolves."""
    kept, fence = [], False
    for line in body.splitlines():
        if FENCE_RE.match(line):
            fence = not fence
        elif not fence:
            kept.append(line)
    return "\n".join(kept)


def missing_links(pages, drafts):
    """Each published page's links to a page that does not exist: the site's build fails on every one of them."""
    known, missing = set(pages), {}
    for page in pages:
        if page in drafts:
            continue
        _, body = generate_docs.split_frontmatter((DOCS / page).read_text(encoding="utf-8"))
        targets = [target for target in LINK_RE.findall(prose(body)) if not SCHEME_RE.match(target)]
        gone = {generate_docs.linked_page(page, target) for target in targets} - known - {None}
        if gone:
            missing[page] = gone
    return missing


def unlinked(pages, drafts, links):
    published = [page for page in pages if page not in drafts]
    inbound = {target for page in published for target in links[page]}
    return {page for page in published if page not in inbound}


def read_exceptions(problems):
    listed = {kind: set() for kind in KINDS}
    for number, line in enumerate(EXCEPTIONS.read_text(encoding="utf-8").splitlines(), 1):
        fields = line.split()
        if len(fields) != 2 or fields[1] not in KINDS:
            problems.append(f"scripts/check_docs.txt:{number}: expected '<page> {'|'.join(PAGE_KINDS)}' "
                            f"or '<link or function> dropped'")
        elif fields[0] in listed[fields[1]]:
            problems.append(f"scripts/check_docs.txt:{number}: {fields[0]} is listed twice")
        else:
            listed[fields[1]].add(fields[0])
    return listed


def check_pages(problems):
    pages = doc_pages()
    listed = read_exceptions(problems)
    for kind in PAGE_KINDS:
        for page in sorted(listed[kind] - set(pages)):
            problems.append(f"docs/{page}: no such page, remove it from scripts/check_docs.txt")
    for page, (share, top) in copied(pages).items():
        if share > LIMIT and page not in listed["copied"]:
            problems.append(f"docs/{page}: {share:.0%} of its {WORDS}-word sequences are in other docs, most in "
                            f"{top}; the limit is {LIMIT:.0%}: write it in your own words")
        elif share <= LIMIT and page in listed["copied"]:
            problems.append(f"docs/{page}: {share:.0%} copied, within the limit: remove its 'copied' line "
                            f"from scripts/check_docs.txt")
    drafts, links = page_links(pages)
    orphans = unlinked(pages, drafts, links)
    for page in pages:
        if page in drafts and page in listed["unlinked"]:
            problems.append(f"docs/{page}: a draft, which the site leaves out: remove its 'unlinked' line "
                            f"from scripts/check_docs.txt")
        elif page in orphans and page not in listed["unlinked"]:
            problems.append(f"docs/{page}: no other page links to it: link it from the pages about its topic")
        elif page not in orphans and page in listed["unlinked"]:
            problems.append(f"docs/{page}: other pages link to it: remove its 'unlinked' line "
                            f"from scripts/check_docs.txt")
    for page in pages:
        if page not in drafts:
            for target in sorted(links[page] & drafts):
                problems.append(f"docs/{page}: links to the draft docs/{target}, which the site leaves out: "
                                f"link a published page instead")
    for page, gone in missing_links(pages, drafts).items():
        for target in sorted(gone):
            problems.append(f"docs/{page}: links to docs/{target}, which does not exist, and the site's build "
                            f"fails on it: link the page where it is now")
    return listed


def site_anchor(heading):
    return ANCHOR_DROP_RE.sub("", generate_docs.plain_heading(heading).lower()).replace(" ", "-")


def page_anchors(body, titles):
    found = set(ANCHOR_TAG_RE.findall(body))
    fence = False
    for line in body.splitlines():
        if FENCE_RE.match(line):
            fence = not fence
        elif not fence and (match := HEADING_RE.match(line)) and (titles or len(match.group(1)) > 1):
            explicit = generate_docs.HEADING_ANCHOR_RE.match(line)
            found.add(explicit.group(2) if explicit else site_anchor(match.group(2)))
    return found


def changed_pages():
    pages = []
    for line in git("diff", "HEAD", "-M", "--name-status", "--no-color", "--", "docs/").splitlines():
        status, path = line.split("\t")[:2]
        if status[0] in "DMR" and path.endswith((".md", ".mdx")):
            pages.append(path)
    return pages


def check_removed(problems, dropped):
    snippets = sqllogic_snippets.load(TESTS)
    report = sqllogic_snippets.Report()
    texts = {}
    for page in doc_pages():
        _, body = generate_docs.split_frontmatter((DOCS / page).read_text(encoding="utf-8"))
        texts[page] = sqllogic_snippets.inline(body, snippets, page, report)
    corpus = "\n".join(texts.values())
    names = set(NAME_RE.findall(corpus))
    for item in sorted(dropped):
        if item in corpus if "://" in item else item in names:
            problems.append(f"{item}: on a page again: remove its 'dropped' line from scripts/check_docs.txt")
    routes = {generate_docs.page_route(page): page for page in texts}
    routes = {**generate_docs.collect_redirects(DOCS), **routes}
    for path in changed_pages():
        meta, body = generate_docs.split_frontmatter(git("show", f"HEAD:{path}"))
        if meta.get("draft") == "true":
            continue
        page = path.removeprefix("docs/")
        route = generate_docs.page_route(page)
        target = routes.get(route)
        if not target:
            problems.append(f"{path}: no page lists {generate_docs.DOCS_PATH}{route} in redirect_from: "
                            f"add it to the page that took its content (.claude/rules/docs.md)")
        else:
            for anchor in sorted(page_anchors(body, False) - page_anchors(texts[target], True)):
                problems.append(f"docs/{target}: the anchor #{anchor} of {path} is gone: put "
                                f"<a id=\"{anchor}\"></a> above the heading that took its content (.claude/rules/docs.md)")
        for url in sorted(set(EXTERNAL_LINK_RE.findall(body)) - dropped):
            if url not in corpus:
                problems.append(f"{path}: the link to {url} is on no page: keep it with its content, or list "
                                f"'{url} dropped' in scripts/check_docs.txt if it is wrong (.claude/rules/docs.md)")
        for name in sorted(set(FUNCTION_RE.findall(body)) - dropped - names):
            problems.append(f"{path}: `{name}` is on no page: keep it with its content, or list "
                            f"'{name} dropped' in scripts/check_docs.txt if it is wrong (.claude/rules/docs.md)")


def text_lines(lines):
    kinds = []
    fence = tag = comment = False
    frontmatter = bool(lines) and lines[0] == "---"
    for number, line in enumerate(lines):
        kind = None
        if frontmatter:
            frontmatter = number == 0 or line != "---"
            kind = "frontmatter"
        elif FENCE_RE.match(line):
            fence = not fence
        elif fence or tag or comment:
            tag = tag and ">" not in line
            comment = comment and "-->" not in line
        elif "<!--" in line and "-->" not in line:
            comment = True
        elif OPEN_TAG_RE.match(line):
            tag = True
        elif LIST_ITEM_RE.match(line):
            kind = "item"
        elif TEXT_START_RE.match(line) and not BLOCK_START_RE.match(line):
            kind = "text"
        kinds.append(kind)
    return kinds


def check_wording(page, added, problems):
    lines = (ROOT / page).read_text(encoding="utf-8").splitlines()
    if added is None:
        added = set(range(1, len(lines) + 1))
    kinds = text_lines(lines)
    for number in sorted(added):
        line, kind = lines[number - 1], kinds[number - 1]
        prose = kind in ("text", "item") or (kind == "frontmatter" and line.startswith(("title:", "description:")))
        if prose and not page.startswith("docs/releases/"):
            for pattern in WORDING:
                match = pattern.search(line)
                if match:
                    problems.append(f"{page}:{number}: '{match.group(0)}': a page says how things are, "
                                    f"without history or plans (.claude/rules/docs.md)")
                    break
    for number in range(2, len(lines) + 1):
        if number not in added and number - 1 not in added:
            continue
        previous = lines[number - 2]
        if (kinds[number - 2] in ("text", "item") and kinds[number - 1] == "text"
                and not previous.endswith(("  ", "\\"))):
            problems.append(f"{page}:{number}: the paragraph above continues on this line: "
                            f"write each paragraph and list item on one line (.claude/rules/docs.md)")


def main():
    parser = argparse.ArgumentParser(
        description="Check the docs: pages copied from DuckDB's or PostgreSQL's docs, the links between pages, "
                    "content the change removes, and added lines that break the writing rules.")
    parser.add_argument("--all", action="store_true", help="check the pages even when the change touches no docs")
    args = parser.parse_args()
    changed = changed_files()
    if not args.all and not any(RELEVANT_RE.match(path) for path in changed):
        return 0
    problems = []
    listed = check_pages(problems)
    check_removed(problems, listed["dropped"])
    for page, added in sorted(added_lines().items()):
        if page.endswith((".md", ".mdx")):
            check_wording(page, added, problems)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

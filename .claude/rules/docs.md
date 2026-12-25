---
paths:
  - "docs/**"
  - "tests/sqllogic/sdb/pg/site_docs/**"
  - "tests/sqllogic/recovery/site_docs/**"
---

# Documentation

A user-visible change lands with its documentation in the same PR. New SQL syntax, functions, settings, CLI flags, catalog objects, wire-protocol behavior -- anything a user can reach -- is undocumented until `docs/` says so. Behavior that changes gets its existing page updated in the same PR.

- **Frontmatter:** every page needs `split`: `page` (index the whole page as one unit) or `headings` (index each heading separately -- use it for long reference pages). `title` defaults to the file name. `scripts/generate_docs.py` fails the build on any other `split`, on a `slug` key, and on two sections with the same heading path in a `headings` page.
- **Drafts:** a page with `draft: true` is left out of the site, and a published page that links to it breaks the site's build. The check below fails such a link, and counts only links between published pages.
- **New folder:** add a `_category_.json` beside the pages with `label` and `position`, or the sidebar falls back to the folder name.
- **Content:** only what a user can observe or rely on -- what works, what an option does, requirements, errors, trade-offs.
- **Merging, rewriting or removing a page:** every fact, option, default, example, caveat and link of the old page stays on some page, in the same or other words. Content goes only when it is wrong for SereneDB, shown by a query on a server. List the old page's content before writing, and have someone who didn't write the new page check each item against it. This rule comes before the style rules of this page.
- **SereneDB on its own terms:** don't cite other databases as design references or as the origin of a dataset. Other systems as data sources (connectors, ATTACH) are product features and belong in the docs, and so is where SereneDB behaves as PostgreSQL does or differs from it.
- **Style:** SQL keywords in UPPER CASE, multi-line formatted `SELECT`s rather than one-liners, one line per paragraph or list item (no hard wraps).
- **Check:** `scripts/check_docs.py`, a pre-commit hook, fails a docs change when a page has more than 25% of its 8-word sequences in DuckDB's or PostgreSQL's docs, when no other page links to a page, when the change loses what a page it deletes, moves or rewrites had, and when an added line carries history or plan words or continues the paragraph of the line above. Such a page keeps its URL in some page's `redirect_from` and its section anchors on the page that took its content, and each of its external links and function names stays on some page. `scripts/check_docs.txt` lists the pages that broke the first two rules before the check existed: a page leaves the list once it passes, and no page joins it. It also lists, as `<link or function> dropped`, the links and functions a change removed because they were wrong. serenedb-site's `docs | links` workflow checks `main` every morning against serenedb.com: the same 25% rule against the site's own pages, and the site's links into the docs. A page that moves keeps its old paths in `redirect_from`, which the site answers with a 301. A heading that is renamed or removed keeps its old anchor for links from outside: `{#old-anchor}` on the renamed heading, or `<a id="old-anchor"></a>` above the one that took its content. A link between pages points at a heading's anchor, because the site's build doesn't count an `<a id>` as a link target.

## What stays out

A page is user documentation, not a design note. Describe what users type and what they get back -- syntax, options, defaults, results, errors, limits -- and leave out:

- **How it works inside:** data structures, algorithms, buffers, caches, threads, scans and code paths ("Internally, we subtract the block header size", "`@@` is the single entry point that turns a `TSQUERY` into an inverted-index scan"). Keep only the effect a user sees: which queries get faster or slower, what costs more memory or disk, what a setting trades.
- **Names from the code:** source files, classes, functions, fields, constants and internal components (`Write()`, `kCapacity`, the binder). A name belongs on a page only when the user types it or sees it: SQL, settings, function names, error messages, output columns.
- **The change's history:** "now", "no longer", "previously", "new", "after the fix", PR and issue numbers. A page says how things are.
- **Engineering notes:** how a feature was tested, what CI checks, test file paths, "the worked example below verifies ...".
- **Plans and guesses:** "currently", "not yet", "planned", "in a future release". State a limitation as it is today: "`X` is not supported".

Check every sentence: could a user observe it or rely on it, without the source? If not, delete it.

Two kinds of pages are exempt in part: `docs/releases/` describes what changed between releases, and a benchmark page may explain why a result is what it is.

## Documenting with runnable examples

SQL examples are backed by sqllogic tests.

- Put the example in a test under `tests/sqllogic/sdb/pg/site_docs/` (or `tests/sqllogic/recovery/site_docs/`) and mark its block with a `# DOCS_TEST: <name>` comment.
- Reference it from the page as `<SqlLogicTest id="<file>/<name>" />`, where `<file>` is the test's path relative to `site_docs` with the extension dropped. So `tests/sqllogic/sdb/pg/site_docs/get-started/quick-start.test` plus `# DOCS_TEST: example_003` gives `id="get-started/quick-start/example_003"`.
- Import the component once per page with `import SqlLogicTest from "@site/src/components/SqlLogicTest";`, and pass `hideResult` to render the query without its output.
- An `id` that matches no marker renders **nothing** on the site; the build only prints a warning. Grep for the marker after you write the tag.

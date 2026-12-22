# parser

From SQL text to statements. Nothing here knows the catalog: a name is still a name, and finding out what it means is up to `server/planner`.

What the parser produces:

| Directory | What is in it |
|---|---|
| `constraints` | the constraints of a table |
| `expression` | expressions, one file per kind, class `<Name>Expression` |
| `parsed_data` | what a CREATE, ALTER, DROP or COPY says |
| `query_node` | the body of a query: SELECT, UNION, WITH |
| `statement` | statements, one file per kind, class `<Name>Statement` |
| `tableref` | what stands in FROM, class `<Name>Ref` |

How it gets there:

| Directory | What is in it |
|---|---|
| `peg` | the parser itself |
| `peg/ast` | parts of statements between the grammar and the classes above |
| `peg/grammar` | the grammar |
| `peg/grammar/keywords` | the keywords, by how freely they can be names |
| `peg/grammar/statements` | the rules, one file per statement |
| `peg/keyword_helper` | whether a word is a keyword |
| `peg/matcher` | matching text against a rule, one file per kind of rule |
| `peg/tokenizer` | from text to tokens, for the parser and for highlighting |
| `peg/transformer` | from a matched rule to a statement, one file per file of the grammar |

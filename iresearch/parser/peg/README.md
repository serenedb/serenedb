# The PEG grammar

This document describes the PEG (Parsing Expression Grammar) of the SQL parser: the grammar syntax, the build, and the transformers that turn a parse result into a tree.

## Grammar Syntax

Grammar rules are defined in `.gram` files in `grammar/statements/`. Each file typically corresponds to one SQL statement type (e.g., `select.gram`, `insert.gram`, `alter.gram`).

### Rule Definitions

Rules are defined with the `<-` operator:

```
RuleName <- RuleDefinition
```

### Literals

Keywords and operators are matched with single-quoted strings:

```
'CREATE'  'TABLE'  'SELECT'  ','  '('  ')'
```

Matching is case-insensitive by default for keyword literals.

### Choices (Ordered Alternatives)

The `/` operator tries alternatives left-to-right. The first successful match wins (PEG semantics — no ambiguity):

```
DistinctOrAll <- 'DISTINCT' / 'ALL'
LiteralExpression <- StringLiteral / NumberLiteral / ConstantLiteral
```

**Important**: Because PEG uses ordered choice, more specific alternatives must come before general ones. For example, compound interval types like `YEAR TO MONTH` must precede the simple `YEAR` keyword, otherwise the parser greedily consumes `YEAR` and fails on `TO MONTH`.

### Sequences

Elements listed one after another form a sequence — all must match in order:

```
CastExpression <- CastOrTryCast Parens(Expression 'AS' Type)
UpdateSetClause <- 'SET' List(UpdateSetExpression)
```

### Optional (`?`)

The `?` operator makes an element optional (zero or one):

```
CreateStatement <- 'CREATE' OrReplace? Persistence? CreateStatementVariation
SelectClause <- 'SELECT' DistinctClause? TargetList
```

### Repeat (`*` and `+`)

- `*` — zero or more occurrences
- `+` — one or more occurrences

```
LogicalNotExpression <- 'NOT'* IsExpression
CaseExpression <- 'CASE' Expression? CaseWhenThen+ CaseElse? 'END'
```

### Grouping with Parentheses

Parentheses group sub-expressions without creating a named rule:

```
Interval <- (YearKeyword 'TO' MonthKeyword) /
    (DayKeyword 'TO' HourKeyword) /
    YearKeyword /
    MonthKeyword
```

### Parameterized Rules (Macros)

Rules can accept parameters, acting as reusable templates. Two built-in macros are defined in `common.gram`:

```
List(D) <- D (',' D)* ','?
Parens(D) <- '(' D ')'
```

Usage:

```
Parens(List(Expression))                        -- (expr, expr, ...)
Parens(DistinctOrAll? List(FunctionArgument)?)   -- Nesting allowed
List(BaseTableName)                              -- table1, table2, ...
```

### Negative Lookahead (`!`)

The `!` operator asserts that a pattern does NOT match at the current position (without consuming input):

```
PlainIdentifier <- !ReservedKeyword <[a-z_]i[a-z0-9_]i*>
```

**Note**: Negative lookahead is parsed but currently ignored by the matcher.
TODO(Dtenwolde): Implement negative lookahead

### Special Tokens

Some rules are handled directly by the matcher rather than by grammar expansion. These include:

- `Identifier` / `ReservedIdentifier` — variable/identifier matching
- `TableName`, `ColumnName`, `SchemaName`, etc. — context-aware identifier matching
- `StringLiteral` — single-quoted string literals
- `NumberLiteral` — numeric literals
- `OperatorLiteral` — operator symbols

See `matcher.cpp` for a full list. 

### Comments

Lines starting with `#` are comments:

```
# Expression precedence levels
# LEVEL 1 (Lowest)
Expression <- LogicalOrExpression
```

### Keywords

Keywords are defined in list files under `grammar/keywords/`:

| File | Description |
|------|-------------|
| `reserved_keyword.list` | Cannot be used as identifiers (e.g., `SELECT`, `FROM`) |
| `unreserved_keyword.list` | Can be used as identifiers (e.g., `ABORT`, `ABSOLUTE`) |
| `column_name_keyword.list` | Allowed as column names |
| `func_name_keyword.list` | Allowed as function names |
| `type_name_keyword.list` | Allowed as type names |
| `bare_label_keyword.list` | Allowed as a column alias without `AS` (e.g. `SELECT 1 name`) |

A keyword must appear in exactly one of the category lists. The build script validates this.

`bare_label_keyword.list` is orthogonal to the categories, as PostgreSQL's `bare_label_keyword`: every entry must also
appear in the unreserved or column-name list, and only the keywords listed there can be used as an `AS`-less alias.
Keywords that can follow an expression or type are left out (interval units such as `DAY`, function suffixes such as
`FILTER` and `OVER`, type suffixes such as `VARYING` and `WITHOUT`, and star modifiers such as `EXCLUDE`), so
`SELECT d + 1 day` is a syntax error rather than a column named `day`. A new unreserved keyword goes into the list
unless it can trail an expression.

## Building the Grammar

The build runs `scripts/codegen/parser/inline_grammar.py` whenever a `.gram` file or keyword list changes, and writes into `iresearch/parser/peg/` of the build directory:

| File | Description |
|------|-------------|
| `inlined_grammar.gram` | Complete merged grammar (all `.gram` files + keywords), for reading |
| `inlined_grammar.hpp` | C++ header: `const char INLINED_PEG_GRAMMAR[]` |
| `keyword_map.cpp` | C++ keyword category lookup maps |

## Implementing Transformer Rules

Each grammar rule that produces a parse result needs a corresponding transformer function to convert it into a DuckDB AST node (`SQLStatement`, `QueryNode`, `ParsedExpression`, etc.).

### Generating Wrappers

The transformer generator (`scripts/codegen/parser/generate_transformer_trampoline.py`) reads
`scripts/codegen/parser/grammar_types.yml` to map grammar rules to C++ return types. The build runs it when a grammar file, its
configuration or a `transform_*.cpp` file changes, and writes into `iresearch/parser/peg/` of the build directory:

| File | Generated Content | Included by |
|------|-------------------|-------------|
| `transformer/peg_transformer_result_types.gen.inc` | Transform result types | `peg_transformer.hpp` |
| `transformer/peg_transformer_trampolines.gen.inc` | Transformer process declarations | `peg_transformer.hpp` |
| `transformer/transform_generated_trampoline.cpp` | Transformer process implementations and registration table | |
| `matcher_factory_packrat.gen.inc` | Packrat-memoized matcher rules | `matcher_factory.cpp` |
| `compiled_grammar_overrides.gen.inc` | Matcher rule overrides | `compiled_grammar.cpp` |

If a generated process needs a hand-written semantic body, add that implementation to the appropriate
`transform_*.cpp` file; the next build regenerates the wrappers. `--report` prints each rule's generation status and
`--preview` the generated code, for all grammar files or the ones `--grammar` names.

### Writing a transformer

The transformer of a rule is `PEGTransformerFactory::Transform<Rule>`. It takes the results of the rule's children in their order and returns the type that `grammar_types.yml` gives the rule. The generator finds it by its name and copies its declaration, so a signature names only types that `peg_transformer.hpp` includes, and no alias of an anonymous namespace.

| Grammar construct | Argument |
|---|---|
| `X` | the type of `X`: by value when its category says `by_value`, else by reference |
| `X?` | `std::optional<T>` |
| `X*` | `std::optional<std::vector<T>>` |
| `X+`, `List(X)` | `std::vector<T>` |
| `'WORD'?`, an optional rule without a value | `bool`: whether it was there |
| `'WORD'`, a rule without a value | none |

- A rule that is a choice of rules with the same type needs no transformer.
- A rule of one word with the type `std::string` gives the word.
- A rule takes one list or repetition. A second one becomes a rule of its own.
- A function that takes `ParseResult &` as its only argument gets the result as it was matched, of a choice the alternative that matched.

```cpp
std::unique_ptr<QueryNode> PEGTransformerFactory::TransformShowTables(
  PEGTransformer& transformer, const ShowType& type,
  const QualifiedName& target);
```

is the transformer of `ShowTables <- ShowOrDescribe 'TABLES' 'FROM' QualifiedName`.

### Parse Result Types

| Grammar Construct | Parse Result Type | Access Pattern |
|-------------------|-------------------|----------------|
| Sequence (`A B C`) | `ListParseResult` | `list_pr.Child<T>(index)`, `list_pr.GetChild(index)` |
| Choice (`A / B`) | `ChoiceParseResult` | `choice_pr.result` (the matched alternative) |
| Optional (`A?`) | `OptionalParseResult` | `opt_pr.HasResult()`, `opt_pr.optional_result` |
| Repeat (`A+` / `A*`) | `RepeatParseResult` | Iterable list of results |
| Identifier | `IdentifierParseResult` | `.result` (string) |
| String literal | `StringLiteralParseResult` | `.result` (string), `.ToExpression()` (ParsedExpression) |
| Number literal | `NumberParseResult` | `.result` (string) |
| Keyword | `KeywordParseResult` | `.keyword` (string) |

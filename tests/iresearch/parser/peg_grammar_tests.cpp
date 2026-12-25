////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <initializer_list>
#include <iresearch/common/error_data.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/peg/compiled_grammar.hpp>
#include <iresearch/parser/peg/tokenizer/parser_tokenizer.hpp>
#include <iresearch/parser/peg/transformer/peg_transformer.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/parser/token_iterator.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::CompiledGrammar;
using duckdb::ListParseResult;
using duckdb::ParsedGrammar;
using duckdb::ParseResult;
using duckdb::RuleTransform;

CompiledGrammar CompileWith(const std::string& rule) {
  auto grammar = ParsedGrammar::CreateDefault();
  grammar.ReplaceRule(rule);
  return CompiledGrammar::Compile(grammar);
}

ParsedGrammar SmallGrammar(std::string_view rules) {
  return ParsedGrammar::Parse(absl::StrCat("UnreservedKeyword <- 'KW1'\n"
                                           "ReservedKeyword <- 'KW2'\n"
                                           "TypeFuncKeyword <- 'KW3'\n"
                                           "ColumnNameKeyword <- 'KW4'\n"
                                           "TypeNameKeyword <- 'KW5'\n"
                                           "BareLabelKeyword <- 'KW6'\n"
                                           "Identifier <- 'KW7'\n",
                                           rules)
                                .c_str());
}

CompiledGrammar CompileSmall(
  std::string_view rules, std::initializer_list<const char*> collapsible = {}) {
  auto grammar = SmallGrammar(rules);
  for (const auto* rule : collapsible) {
    grammar.SetTransform(rule, {}, true);
  }
  return CompiledGrammar::Compile(grammar);
}

template<typename Function>
std::string ErrorOf(Function&& function) {
  try {
    function();
  } catch (const std::exception& e) {
    return duckdb::ErrorData{e}.RawMessage();
  }
  return {};
}

std::string CompileError(const std::string& rule) {
  return ErrorOf([&] { CompileWith(rule); });
}

template<typename Behavior = duckdb::ParserTokenizerBehavior>
std::vector<duckdb::MatcherToken> Tokenize(const CompiledGrammar& grammar,
                                           std::string_view sql) {
  std::vector<duckdb::MatcherToken> tokens;
  Behavior behavior{sql, tokens};
  grammar.GetTokenizer().TokenizeInput(behavior);
  return tokens;
}

bool Accepts(const CompiledGrammar& grammar, std::string_view sql) {
  auto tokens = Tokenize(grammar, sql);
  std::vector<duckdb::MatcherSuggestion> suggestions;
  duckdb::TokenIterator iterator{tokens, grammar.GetTokenizer().literal_table};
  duckdb::RecognizeStatements(grammar.GetMatchProgram(), iterator,
                              duckdb::Allocator::DefaultAllocator(),
                              suggestions);
  return iterator.Position() + 1 >= tokens.size();
}

class CursorTokenizerBehavior : public duckdb::ParserTokenizerBehavior {
 public:
  using ParserTokenizerBehavior::ParserTokenizerBehavior;

  duckdb::TokenType GetTerminator() const final {
    return duckdb::TokenType::END_OF_INPUT_AUTOCOMPLETE;
  }
};

std::vector<std::string> KeywordsAfter(const CompiledGrammar& grammar,
                                       std::string_view sql) {
  auto tokens = Tokenize<CursorTokenizerBehavior>(grammar, sql);
  std::vector<duckdb::MatcherSuggestion> suggestions;
  duckdb::TokenIterator iterator{tokens, grammar.GetTokenizer().literal_table};
  duckdb::RecognizeStatements(grammar.GetMatchProgram(), iterator,
                              duckdb::Allocator::DefaultAllocator(),
                              suggestions);
  std::vector<std::string> keywords;
  for (const auto& suggestion : suggestions) {
    keywords.push_back(suggestion.keyword.candidate);
  }
  return keywords;
}

struct Match {
  Match(const CompiledGrammar& grammar, std::string_view sql)
    : Match{grammar, sql, grammar} {}

  Match(const CompiledGrammar& grammar, std::string_view sql,
        const CompiledGrammar& tokenized_by)
    : tokens{Tokenize(tokenized_by, sql)},
      iterator{tokens, tokenized_by.GetTokenizer().literal_table} {
    duckdb::idx_t max_token_index = 0;
    result = duckdb::MatchStatement(
      grammar.GetMatchProgram(), iterator, allocator,
      duckdb::IdentifierCaseMode::PRESERVE_CASE, max_token_index);
  }

  std::string Tree() const { return result ? result->ToString() : ""; }

  std::vector<duckdb::MatcherToken> tokens;
  duckdb::TokenIterator iterator;
  duckdb::ParseResultAllocator allocator{duckdb::Allocator::DefaultAllocator()};
  ParseResult* result = nullptr;
};

TEST(PegGrammarTest, RuleThatCannotBeMatchedIsRejected) {
  EXPECT_EQ(CompileError("ListenStatement <- ListenStatement 'LISTEN'"),
            "Grammar rule 'ListenStatement' refers to itself before it matches "
            "a token");
  EXPECT_EQ(CompileError("ListenStatement <- Identifier? ListenStatement"),
            "Grammar rule 'ListenStatement' refers to itself before it matches "
            "a token");
  EXPECT_EQ(CompileError("ListenStatement <- 'LISTEN' (Identifier?)+"),
            "Grammar repeats '(Identifier?)', which can match nothing");
  EXPECT_EQ(CompileError("ListenStatement <- 'LISTEN' / Identifier?"),
            "Grammar uses the optional 'Identifier?' outside of a sequence");
  EXPECT_EQ(CompileError("ListenStatement <- 'LISTEN' ''"),
            "Grammar literal '' can't be matched");
  EXPECT_EQ(CompileError("ListenStatement <- 'LISTEN' Missing"),
            "Grammar rule 'ListenStatement' references missing rule 'Missing'");
}

TEST(PegGrammarTest, ListHasOneShape) {
  for (const std::string shape :
       {"D (',' D)*", "D ',' ','?", "D (',' D)* ','", "D (',' D)? ','?",
        "D (',' D)* Identifier?", "D ','* ','?", "D (',' D D)* ','?",
        "D (';' D)* ','?", "D (',' Identifier)* ','?"}) {
    EXPECT_EQ(CompileError("List(D) <- " + shape),
              "Grammar rule 'List' has to be written as D (',' D)* ','?")
      << shape;
  }
}

TEST(PegGrammarTest, OptionalOfAnOptionalIsRejected) {
  EXPECT_EQ(ErrorOf([] {
              auto grammar = SmallGrammar(
                "TopLevelStatement <- Maybe(Identifier?)\n"
                "Maybe(D) <- 'MAYBE' D?\n");
              CompiledGrammar::Compile(grammar);
            }),
            "Grammar uses the optional 'Identifier?\?' outside of a sequence");
}

TEST(PegGrammarTest, KeywordRuleIsAChoiceOfLiterals) {
  EXPECT_EQ(CompileError("BareLabelKeyword <- 'ABORT' / BareLabelKeyword"),
            "Keyword grammar rule 'BareLabelKeyword' contains a recursive "
            "reference to rule 'BareLabelKeyword'");
  EXPECT_EQ(CompileError("BareLabelKeyword <- 'ABORT' / List"),
            "Keyword grammar rule 'BareLabelKeyword' references parameterized "
            "rule 'List'");
  EXPECT_EQ(CompileError("BareLabelKeyword <- List('ABORT')"),
            "Keyword grammar rule 'BareLabelKeyword' contains unsupported "
            "token 'List' in rule 'BareLabelKeyword'");
  EXPECT_EQ(ErrorOf([] {
              auto grammar =
                ParsedGrammar::Parse("TopLevelStatement <- 'LISTEN'\n");
              CompiledGrammar::Compile(grammar);
            }),
            "No registered data exists for keyword rule 'UnreservedKeyword'");
}

TEST(PegGrammarTest, RuleNamesAreUnique) {
  auto grammar = ParsedGrammar::CreateDefault();
  EXPECT_EQ(ErrorOf([&] { grammar.AddRule("listenstatement <- 'LISTEN'"); }),
            "Grammar rule 'listenstatement' already exists");
  EXPECT_EQ(ErrorOf([] { ParsedGrammar::Parse("A <- 'X'\nA <- 'Y'\n"); }),
            "Grammar rule 'A' already exists");
}

TEST(PegGrammarTest, EveryLiteralIsFound) {
  constexpr size_t kLiterals = 5000;
  const auto literal = [](size_t i) {
    return absl::StrCat(i % 2 ? "LongKeyword_" : "K", i, "_LongKeyword");
  };
  std::string rule = "ListenStatement <- 'LISTEN' ('K'";
  for (size_t i = 0; i < kLiterals; ++i) {
    absl::StrAppend(&rule, " / '", literal(i), "'");
  }
  absl::StrAppend(&rule, ")");
  const auto grammar = CompileWith(rule);
  for (size_t i = 0; i < kLiterals; ++i) {
    ASSERT_TRUE(Accepts(grammar, absl::StrCat("listen ", literal(i)))) << i;
  }
  EXPECT_TRUE(Accepts(grammar, "LISTEN longKEYWORD_1_LONGkeyword"));
  EXPECT_FALSE(
    Accepts(grammar, absl::StrCat("LISTEN ", literal(kLiterals + 1))));
  EXPECT_FALSE(Accepts(grammar, "LISTEN channel"));
}

TEST(PegGrammarTest, LiteralsAreLimited) {
  std::string rule = "ListenStatement <- 'LISTEN' ('K'";
  for (size_t i = 0; i < duckdb::TokenSymbol::MAX_LITERAL_ID; ++i) {
    absl::StrAppend(&rule, " / 'K", i, "'");
  }
  absl::StrAppend(&rule, ")");
  EXPECT_EQ(CompileError(rule), "Grammar has too many distinct literals");
}

TEST(PegGrammarTest, WordsThatFollowADotKeepTheirMeaning) {
  const auto& base = CompiledGrammar::Base();
  EXPECT_TRUE(Accepts(base, "SELECT a.select, a.b.from, a.b.c.where FROM t"));
  EXPECT_TRUE(Accepts(base, "SELECT a.b(1), a.b.c(1), a.* FROM a.b.c"));
  EXPECT_FALSE(Accepts(base, "SELECT select.a FROM t"));
  EXPECT_FALSE(Accepts(base, "SELECT a.b c.d FROM t"));

  for (const std::string rule :
       {"ListenStatement <- 'LISTEN' (ColId '.' 'STATUS' 'ON' / "
        "ColId '.' ColLabel 'OFF')",
        "ListenStatement <- 'LISTEN' (ColId '.' ('STATUS' 'ON' / "
        "ColLabel 'OFF') / ColId)"}) {
    const auto listen = CompileWith(rule);
    EXPECT_TRUE(Accepts(listen, "LISTEN a.status ON")) << rule;
    EXPECT_TRUE(Accepts(listen, "LISTEN a.status OFF")) << rule;
    EXPECT_TRUE(Accepts(listen, "LISTEN a.b OFF")) << rule;
    EXPECT_FALSE(Accepts(listen, "LISTEN a.b ON")) << rule;
    EXPECT_FALSE(Accepts(listen, "LISTEN a.b")) << rule;
  }
}

TEST(PegGrammarTest, LiteralOfDigitsIsStillANumber) {
  const auto grammar = CompileWith("ListenStatement <- 'LISTEN' ('1' / '2')");
  EXPECT_TRUE(Accepts(grammar, "LISTEN 1; LISTEN 2; SELECT 1, 2, 3"));
  EXPECT_FALSE(Accepts(grammar, "LISTEN 3"));
}

TEST(PegGrammarTest, GrammarNeedsNoDot) {
  const auto grammar = CompileSmall(
    "TopLevelStatement <- (Identifier 'X' / Identifier Identifier 'Y') "
    "EndOfInput\n");
  EXPECT_TRUE(Accepts(grammar, "a x"));
  EXPECT_TRUE(Accepts(grammar, "a b y"));
  EXPECT_FALSE(Accepts(grammar, "a.b y"));
}

TEST(PegGrammarTest, ChoiceHasAnyNumberOfAlternatives) {
  constexpr size_t kAlternatives = 200;
  std::string rule = "ListenStatement <- 'LISTEN' (Identifier 'K0'";
  for (size_t i = 1; i < kAlternatives; ++i) {
    absl::StrAppend(&rule, " / Identifier 'K", i, "'");
  }
  absl::StrAppend(&rule, ")");
  const auto grammar = CompileWith(rule);
  for (size_t i = 0; i < kAlternatives; ++i) {
    EXPECT_TRUE(Accepts(grammar, absl::StrCat("LISTEN a k", i))) << i;
  }
  EXPECT_FALSE(Accepts(grammar, absl::StrCat("LISTEN a k", kAlternatives)));
}

TEST(PegGrammarTest, CatchAllRuleSuggestsNothing) {
  EXPECT_EQ(
    KeywordsAfter(CompileWith("ListenStatement <- 'LISTEN' 'NOW'"), "LISTEN "),
    (std::vector<std::string>{"NOW", ";"}));
  EXPECT_EQ(
    KeywordsAfter(CompileWith("ExpressionStatement <- 'ZZZ' 'NOW'"), "ZZZ "),
    std::vector<std::string>{});
}

TEST(PegGrammarTest, LevelWithoutAnOperatorLeavesOnlyItsOperand) {
  const auto grammar = CompileSmall(
    "TopLevelStatement <- Sum EndOfInput\n"
    "Sum <- Product SumTail*\n"
    "SumTail <- '+' Product\n"
    "Product <- 'TWICE'? Factor ProductTail*\n"
    "ProductTail <- '*' Factor\n"
    "Factor <- '-'? 'X' '!'?\n",
    {"Sum", "Product", "Factor"});
  EXPECT_EQ(Match(grammar, "x").Tree(),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (Factor) [3 children]
   │  ├─ OPTIONAL [empty]
   │  ├─ KEYWORD: "x"
   │  └─ OPTIONAL [empty]
   └─ END_OF_INPUT
)");
  EXPECT_EQ(Match(grammar, "x! * x").Tree(),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (Product) [3 children]
   │  ├─ OPTIONAL [empty]
   │  ├─ LIST (Factor) [3 children]
   │  │  ├─ OPTIONAL [empty]
   │  │  ├─ KEYWORD: "x"
   │  │  └─ KEYWORD: "!"
   │  └─ REPEAT [1 children]
   │     └─ LIST (ProductTail) [2 children]
   │        ├─ KEYWORD: "*"
   │        └─ LIST (Factor) [3 children]
   │           ├─ OPTIONAL [empty]
   │           ├─ KEYWORD: "x"
   │           └─ OPTIONAL [empty]
   └─ END_OF_INPUT
)");
  EXPECT_EQ(Match(grammar, "TWICE -x + x").Tree(),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (Sum) [2 children]
   │  ├─ LIST (Product) [3 children]
   │  │  ├─ KEYWORD: "TWICE"
   │  │  ├─ LIST (Factor) [3 children]
   │  │  │  ├─ KEYWORD: "-"
   │  │  │  ├─ KEYWORD: "x"
   │  │  │  └─ OPTIONAL [empty]
   │  │  └─ OPTIONAL [empty]
   │  └─ REPEAT [1 children]
   │     └─ LIST (SumTail) [2 children]
   │        ├─ KEYWORD: "+"
   │        └─ LIST (Factor) [3 children]
   │           ├─ OPTIONAL [empty]
   │           ├─ KEYWORD: "x"
   │           └─ OPTIONAL [empty]
   └─ END_OF_INPUT
)");
  EXPECT_EQ(Match(grammar, "x * + x").result, nullptr);
}

TEST(PegGrammarTest, CollapsibleRuleHasAnyShape) {
  const auto tree = [](const char* rule, std::string_view shape,
                       std::string_view sql) {
    const auto grammar =
      CompileSmall(absl::StrCat("TopLevelStatement <- ", rule, " EndOfInput\n",
                                rule, " <- ", shape, "\n"),
                   {rule});
    return Match(grammar, sql).Tree();
  };
  EXPECT_EQ(tree("Pair", "'A' 'B'", "a b"),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (Pair) [2 children]
   │  ├─ KEYWORD: "a"
   │  └─ KEYWORD: "b"
   └─ END_OF_INPUT
)");
  EXPECT_EQ(tree("Group", "('A' / 'B')", "b"),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (Group) [1 children]
   │  └─ [CHOICE (idx: 1)] ->
   │     └─ KEYWORD: "b"
   └─ END_OF_INPUT
)");
  EXPECT_EQ(tree("GroupAndTail", "('A' / 'B') 'C'?", "a"),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (GroupAndTail) [2 children]
   │  ├─ LIST [1 children]
   │  │  └─ [CHOICE (idx: 0)] ->
   │  │     └─ KEYWORD: "a"
   │  └─ OPTIONAL [empty]
   └─ END_OF_INPUT
)");
  EXPECT_EQ(tree("ExpressionStatement", "'A'", "a"),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (ExpressionStatement) [1 children]
   │  └─ KEYWORD: "a"
   └─ END_OF_INPUT
)");
}

TEST(PegGrammarTest, SkippedLevelsReturnTheirOnlyChild) {
  auto grammar = ParsedGrammar::CreateDefault();
  for (const auto& rule :
       duckdb::PEGTransformerFactory::GeneratedTransforms()) {
    if (rule.collapsible && rule.transform) {
      grammar.SetTransform(rule.rule_name, rule.transform);
    }
  }
  const auto every_level = CompiledGrammar::Compile(grammar);
  const auto parse = [](const CompiledGrammar& grammar, std::string_view sql) {
    auto options = duckdb::ParserOptions::Builtin();
    options.grammar = &grammar;
    duckdb::Parser parser{options};
    parser.ParseQuery(sql);
    return parser.statements[0]->ToString();
  };
  for (const std::string_view sql :
       {"SELECT 1, a, t.b, f(c), 'd', (SELECT 2), [3], {'k': 4} FROM t",
        "SELECT a OR b AND NOT c IS NULL, a IS DISTINCT FROM b, a <> b",
        "SELECT a BETWEEN 1 AND 2, a IN (1, 2), a LIKE 'b' ESCAPE 'c', a || b",
        "SELECT a & b << 1, ~a, a + b - c, a * b / c % d, a ^ b, -a, @a",
        "SELECT a::INT[], b[1:2], c.d.e, x -> 'y' ->> 'z', a COLLATE \"C\"",
        "SELECT a AT TIME ZONE 'UTC', INTERVAL '1' DAY, INTERVAL 2 HOURS",
        "SELECT * FROM a JOIN b USING (i), c NATURAL JOIN d WHERE x GROUP BY y",
        "SELECT * FROM (VALUES (1), (2)) v(i) PIVOT (sum(i) FOR i IN (1, 2))",
        "SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 ORDER BY 1 LIMIT 4 OFFSET "
        "5",
        "INSERT INTO t VALUES (1, DEFAULT) RETURNING a + 1",
        "UPDATE t SET a = b + 1, (c, d) = (1, 2) WHERE e",
        "CREATE TABLE t (a INT DEFAULT 1 + 2 CHECK (a > 0), b TEXT NOT NULL)",
        "SET search_path = a, b"}) {
    EXPECT_EQ(parse(every_level, sql), parse(CompiledGrammar::Base(), sql));
  }
}

TEST(PegGrammarTest, TreePrintsASharedResultOnce) {
  const auto grammar = CompileSmall(
    "TopLevelStatement <- 'A' Expression Expression EndOfInput\n"
    "Expression <- 'X'?\n");
  EXPECT_EQ(Match(grammar, "a").Tree(),
            R"(└─ LIST (TopLevelStatement) [4 children]
   ├─ KEYWORD: "a"
   ├─ LIST (Expression) [1 children]
   │  └─ OPTIONAL [empty]
   ├─ LIST (Expression) [... already printed ...]
   └─ END_OF_INPUT
)");
}

TEST(PegGrammarTest, PassthroughTakesAnyStatement) {
  const auto& passthrough = CompiledGrammar::Passthrough();
  EXPECT_TRUE(Accepts(passthrough, "x"));
  EXPECT_TRUE(Accepts(passthrough, "FROM . WHERE ((; DISCONNECT; 1 + 'a';;"));
  Match match{passthrough, "SELECT a.b; DISCONNECT", CompiledGrammar::Base()};
  EXPECT_EQ(match.iterator.Position(), 5);
  EXPECT_EQ(match.Tree(),
            R"(└─ LIST (TopLevelStatement) [2 children]
   ├─ LIST (Statement) [1 children]
   │  └─ [CHOICE (idx: 1)] ->
   │     └─ LIST (PassthroughStatement) [1 children]
   │        └─ REPEAT [4 children]
   │           ├─ TOKEN (PassthroughToken): SELECT
   │           ├─ TOKEN (PassthroughToken): a
   │           ├─ TOKEN (PassthroughToken): .
   │           └─ TOKEN (PassthroughToken): b
   └─ LIST [1 children]
      └─ [CHOICE (idx: 0)] ->
         └─ REPEAT [1 children]
            └─ KEYWORD: ";"
)");
}

TEST(PegGrammarTest, TokensOfAnotherGrammarAreLookedUpAgain) {
  const auto grammar = CompileWith("ListenStatement <- 'LISTEN' 'NEWWORD'");
  const std::string_view sql = "LISTEN NEWWORD";
  EXPECT_NE(Match(grammar, sql, CompiledGrammar::Base()).result, nullptr);
  EXPECT_EQ(Match(grammar, "LISTEN a", CompiledGrammar::Base()).result,
            nullptr);
}

TEST(PegGrammarTest, TransformHasToFitItsRule) {
  constexpr std::string_view kRules =
    "TopLevelStatement <- Words EndOfInput\n"
    "Words <- Identifier Identifier\n";
  const auto options = duckdb::ParserOptions::Builtin();
  const auto error = [&]<typename T>(const CompiledGrammar& grammar) {
    Match match{grammar, "a b"};
    duckdb::PEGTransformer transformer{options, match.iterator.Tokens()};
    return ErrorOf([&] {
      transformer.Transform<T>(
        match.result->Cast<ListParseResult>().GetChild(0));
    });
  };

  const auto without_transform = CompileSmall(kRules);
  EXPECT_EQ(error.operator()<std::string>(without_transform),
            "No transform is registered for rule 'Words'");
  Match match{without_transform, "a b"};
  duckdb::PEGTransformer transformer{options, match.iterator.Tokens()};
  EXPECT_EQ(ErrorOf([&] {
              transformer.Transform<bool>(
                match.result->Cast<ListParseResult>().GetChild(1));
            }),
            "No transform is registered for rule ''");

  auto grammar = SmallGrammar(kRules);
  grammar.SetTransform(
    "Words", RuleTransform::Create<int>(
               [](duckdb::PEGTransformer&, ParseResult&) { return 1; }));
  const auto of_an_int = CompiledGrammar::Compile(grammar);
  constexpr std::string_view kUnexpected =
    "Transformer for rule 'Words' returned an unexpected type.";
  EXPECT_EQ(error.operator()<int>(of_an_int), "");
  EXPECT_EQ(error.operator()<bool>(of_an_int), kUnexpected);
  EXPECT_EQ(error.operator()<std::string>(of_an_int), kUnexpected);
  EXPECT_EQ(error.operator()<duckdb::Identifier>(of_an_int), kUnexpected);
  EXPECT_EQ(error.operator()<std::vector<duckdb::Identifier>>(of_an_int),
            kUnexpected);
}

TEST(PegGrammarTest, ResultsAndTokensAreCheckedForTheirBounds) {
  Match match{CompiledGrammar::Base(), "SELECT 1"};
  auto& statement = match.result->Cast<ListParseResult>();
  EXPECT_EQ(ErrorOf([&] { statement.GetChild(2); }),
            "Child index out of bounds");
  EXPECT_EQ(ErrorOf([&] { statement.Child<ListParseResult>(0); }),
            "Failed to cast parse result of type OPTIONAL to type LIST for "
            "rule Statement");
  EXPECT_EQ(ErrorOf([&] { match.iterator.GetToken(3); }),
            "Token index 3 is out of range (size 3)");
  EXPECT_EQ(ErrorOf([&] { match.iterator.SetPosition(4); }),
            "Token index 4 is out of range (size 3)");
}

TEST(PegGrammarTest, EveryKindOfSpaceIsSkippedUpToTheEnd) {
  using duckdb::Tokenizer;
  EXPECT_EQ(Tokenizer::SkipWhitespace("", 0), 0U);
  EXPECT_EQ(Tokenizer::SkipWhitespace(" \t\r\n\f\v", 0), 6U);
  EXPECT_EQ(Tokenizer::SkipWhitespace("\u00A0\u2003\u3000\uFEFF", 0), 11U);
  EXPECT_EQ(Tokenizer::SkipWhitespace("  a  ", 0), 2U);
  EXPECT_EQ(Tokenizer::SkipWhitespace("  a  ", 3), 5U);
}

TEST(PegGrammarTest, WordOfTheGrammarStartsLikeAWord) {
  const auto& words = CompiledGrammar::Base().GetKeywordHelper();
  EXPECT_TRUE(words.IsGrammarWord("Select"));
  for (const std::string_view text : {"", "1", ".", "_", "channel"}) {
    EXPECT_FALSE(words.IsGrammarWord(text)) << text;
  }
}

}  // namespace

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

// Microbenchmark: isolate the per-query SQL parse + bind cost.
//
// The wire bench showed simple/extended SELECT 1 at ~597k cyc/query vs ~197k
// for prepared -- a ~400k cyc/query gap that is entirely parse + bind (prepared
// pays it once, simple/extended every time). Postgres has no such gap. Before
// deciding the fix (parse cache vs grammar/matcher fix vs arena alloc) we must
// know:
//
//   1. ABSOLUTE cost of parsing "SELECT 1" (~8 tokens). At ~3 GHz, 400k cyc is
//      ~130us; if a bare parse already costs that, the parser has huge per-call
//      fixed overhead (setup/keyword tables) -- reuse/cache territory. If it is
//      a few us, most of the 400k is bind/plan, not the PEG parse.
//   2. PARSE vs BIND split: the parser alone vs Prepare (parse+bind+plan
//      through the connection, as the simple-query path runs each statement).
//   3. SCALING with query length: parse "SELECT 1, 1, ... (N copies)". Linear
//   in N
//      => per-token cost, no pathology. Super-linear (N^2) => PEG backtracking
//      blowup (memoize/packrat or fix the offending rule). This is the decisive
//      grammar-blowup-vs-fixed-cost test.
//
// Prepare mirrors the server's path (pg_wire_session RunSimpleQuery /
// pg_comm_task) on a plain in-memory DuckDB connection -- parsing SELECT-style
// literals needs no SereneDB catalog state, and the patched grammar is compiled
// into the linked duckdb.
//
// Flat profile of a single case, e.g.:
//   perf record -g --call-graph fp -- \
//     ./build_perf/bin/serenedb bench-micro parse_query \
//     --benchmark_filter='parse_select1' --benchmark_min_time=5s
//   perf report --no-children --stdio | head -40

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <benchmark/benchmark.h>

#include <cstdint>
#include <exception>
#include <fstream>
#include <iresearch/duckdb.hpp>
#include <iresearch/parser/expression/constant_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/peg/compiled_grammar.hpp>
#include <iresearch/parser/query_node/select_node.hpp>
#include <iresearch/parser/statement/select_statement.hpp>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "test_resources.hpp"

namespace {

using Queries = std::vector<std::string>;

constinit std::unique_ptr<duckdb::DuckDB> gDb;

duckdb::DuckDB& Db() {
  if (!gDb) {
    gDb = std::make_unique<duckdb::DuckDB>(tests::NewInstance());
  }
  return *gDb;
}

// "SELECT 1, 1, ... " with n projection items -- a token count that grows
// linearly in n while keeping the grammar shape trivial, so parse-time growth
// isolates the per-token vs super-linear question.
std::string SelectN(int n) {
  std::string sql = "SELECT 1";
  for (int i = 1; i < n; ++i) {
    sql += ", 1";
  }
  return sql;
}

// Like SelectN but with distinct identifiers instead of constants -- exercises
// the identifier path (PG-default lowercasing into the arena) that number
// literals don't.
std::string SelectIdentsN(int n) {
  std::string sql = "SELECT c0";
  for (int i = 1; i < n; ++i) {
    sql += ", c" + std::to_string(i);
  }
  return sql;
}

std::string SelectLiteralsN(std::string_view literal, int n) {
  std::string sql = "SELECT ";
  sql += literal;
  for (int i = 1; i < n; ++i) {
    sql += ", ";
    sql += literal;
  }
  return sql;
}

constexpr const char* kRows =
  "SELECT i, i::text AS s, i::float8 AS f FROM generate_series(1,1000) g(i)";

std::string KeywordIdentifiers() {
  return "SELECT abort, action, comment, database, first, last FROM "
         "source_table WHERE action IS NOT NULL AND comment <> 'value' ORDER "
         "BY first, last";
}

std::string WideSelect() {
  std::string query = "SELECT ";
  for (int i = 0; i < 128; ++i) {
    absl::StrAppend(&query, i > 0 ? ", " : "", "column_", i, " + ", i,
                    " AS alias_", i);
  }
  absl::StrAppend(&query, " FROM source_table");
  return query;
}

std::string NestedExpressions() {
  std::string expression = "value_column";
  for (int i = 0; i < 32; ++i) {
    expression = absl::StrCat("coalesce(", expression, ", ", i, ")");
  }
  return absl::StrCat("SELECT ", expression, " FROM source_table");
}

std::string Statements() {
  std::string query;
  for (int i = 0; i < 32; ++i) {
    absl::StrAppend(&query, "SELECT ", i,
                    " AS \"quoted column\"; -- statement boundary\n");
  }
  return query;
}

std::string SetOperationChain() {
  std::string query = "SELECT * FROM (";
  for (int i = 0; i < 2000; ++i) {
    absl::StrAppend(&query, i > 0 ? " UNION ALL " : "", "SELECT ", i,
                    " AS a, 's", i, "' AS b, ", i, ".5 AS c");
  }
  absl::StrAppend(&query, ")");
  return query;
}

std::string CteChain() {
  std::string query = "WITH ";
  for (int i = 0; i < 300; ++i) {
    absl::StrAppend(&query, i > 0 ? ", " : "", "c", i, " AS (SELECT i AS k, i*",
                    i + 1, " AS v, list_transform([1,2,3], lambda x: x+", i,
                    ") AS l FROM range(10) t(i))");
  }
  absl::StrAppend(&query, " SELECT count(*) FROM c299");
  return query;
}

std::string WideCreateTable() {
  std::string query = "CREATE TABLE wide_table (";
  for (int i = 0; i < 1000; ++i) {
    absl::StrAppend(&query, i > 0 ? ", " : "", "column_", i,
                    i % 2 == 0 ? " INTEGER" : " VARCHAR");
  }
  absl::StrAppend(&query, ")");
  return query;
}

std::string ReadText(std::string_view path) {
  std::ifstream input{absl::StrCat(SDB_SOURCE_DIR, "/", path),
                      std::ios::binary};
  std::ostringstream text;
  text << input.rdbuf();
  return std::move(text).str();
}

Queries ReadNumbered(std::string_view prefix, int count) {
  Queries queries;
  for (int i = 1; i <= count; ++i) {
    queries.emplace_back(
      ReadText(absl::StrCat(prefix, i < 10 ? "0" : "", i, ".sql")));
  }
  return queries;
}

duckdb::ParserOptions Options() {
  auto options = duckdb::ParserOptions::Builtin();
  options.identifier_case_mode = duckdb::IdentifierCaseMode::LOWERCASE;
  return options;
}

bool Check(benchmark::State& state, const duckdb::ParserOptions& options,
           const Queries& queries, size_t statements) {
  try {
    for (const auto& query : queries) {
      duckdb::Parser parser{options};
      parser.ParseQuery(query);
      if (parser.statements.size() != statements) {
        state.SkipWithError(absl::StrCat("expected ", statements,
                                         " statements, parsed ",
                                         parser.statements.size()));
        return false;
      }
    }
  } catch (const std::exception& e) {
    state.SkipWithError(e.what());
    return false;
  }
  return true;
}

void Parse(benchmark::State& state, const Queries& queries,
           size_t statements = 1) {
  if (absl::c_any_of(queries,
                     [](const std::string& query) { return query.empty(); })) {
    state.SkipWithError("cannot read the SQL files of the benchmark");
    return;
  }
  const auto options = Options();
  if (!Check(state, options, queries, statements)) {
    return;
  }
  for (auto _ : state) {
    for (const auto& query : queries) {
      duckdb::Parser parser{options};
      parser.ParseQuery(query);
      benchmark::DoNotOptimize(parser.statements.data());
    }
  }
  state.SetItemsProcessed(state.iterations() *
                          static_cast<int64_t>(queries.size()));
}

void ParseMalformed(benchmark::State& state) {
  const auto options = Options();
  const std::string query = "select (((((((((((((;";
  for (auto _ : state) {
    duckdb::Parser parser{options};
    try {
      parser.ParseQuery(query);
    } catch (const duckdb::ParserException&) {
      continue;
    }
    state.SkipWithError("the malformed query parsed");
    break;
  }
}

void GrammarConstruction(benchmark::State& state) {
  for (auto _ : state) {
    auto grammar = duckdb::CompiledGrammar::Create();
    benchmark::DoNotOptimize(&grammar);
  }
}

// Parse + bind + plan (ExtractStatements + Prepare) -- the full per-statement
// cost the simple/extended path pays before execution.
void Prepare(benchmark::State& state, std::string sql) {
  duckdb::Connection con{Db()};
  con.Query("SET preserve_identifier_case = 'lowercase';");
  for (auto _ : state) {
    auto prepared = con.Prepare(sql);
    benchmark::DoNotOptimize(prepared.get());
  }
}

void BindLiterals(benchmark::State& state, std::string sql) {
  duckdb::Connection con{Db()};
  auto stmts = con.ExtractStatements(sql);
  const auto& select_list = stmts[0]
                              ->Cast<duckdb::SelectStatement>()
                              .node->Cast<duckdb::SelectNode>()
                              .select_list;
  for (auto _ : state) {
    for (const auto& expr : select_list) {
      auto value =
        expr->Cast<duckdb::ConstantExpression>().GetLiteral().ToValue();
      benchmark::DoNotOptimize(value);
    }
  }
}

}  // namespace

// Length sweep: linear vs super-linear growth decides grammar blowup vs fixed
// cost.
BENCHMARK_CAPTURE(Parse, parse_select1, {"SELECT 1"});
BENCHMARK_CAPTURE(Parse, parse_select_n4, {SelectN(4)});
BENCHMARK_CAPTURE(Parse, parse_select_n16, {SelectN(16)});
BENCHMARK_CAPTURE(Parse, parse_select_n64, {SelectN(64)});
BENCHMARK_CAPTURE(Parse, parse_select_n256, {SelectN(256)});
BENCHMARK_CAPTURE(Parse, parse_idents_n4, {SelectIdentsN(4)});
BENCHMARK_CAPTURE(Parse, parse_idents_n16, {SelectIdentsN(16)});
BENCHMARK_CAPTURE(Parse, parse_idents_n64, {SelectIdentsN(64)});
BENCHMARK_CAPTURE(Parse, parse_rows, {kRows});
BENCHMARK_CAPTURE(Parse, parse_ints_n64, {SelectLiteralsN("1234567", 64)});
BENCHMARK_CAPTURE(Parse, parse_underscores_n64,
                  {SelectLiteralsN("1_234_567", 64)});
BENCHMARK_CAPTURE(Parse, parse_decimals_n64,
                  {SelectLiteralsN("1234.5e-3", 64)});
BENCHMARK_CAPTURE(Parse, parse_hex_n64, {SelectLiteralsN("0x7FFF1234", 64)});

BENCHMARK_CAPTURE(Parse, parse_keyword_identifiers, {KeywordIdentifiers()});
BENCHMARK_CAPTURE(Parse, parse_wide_select, {WideSelect()});
BENCHMARK_CAPTURE(Parse, parse_nested_expressions, {NestedExpressions()});
BENCHMARK(ParseMalformed);
BENCHMARK_CAPTURE(Parse, parse_statements, {Statements()}, 32);
BENCHMARK_CAPTURE(Parse, parse_tpch,
                  ReadNumbered("third_party/dbgen/queries/q", 22));
BENCHMARK_CAPTURE(Parse, parse_tpcds,
                  ReadNumbered("third_party/dsdgen/queries/", 99));
BENCHMARK_CAPTURE(
  Parse, parse_advent_of_code,
  ReadNumbered("tests/resources/duckdb/benchmark/aoc24/queries/day", 25));
BENCHMARK_CAPTURE(
  Parse, parse_stress,
  {ReadText("tests/bench/micro/parse_query/parser_stress.sql")});
BENCHMARK_CAPTURE(
  Parse, parse_values_list,
  {ReadText("tests/bench/micro/parse_query/parser_values_list.sql")});
BENCHMARK_CAPTURE(Parse, parse_set_operation_chain, {SetOperationChain()});
BENCHMARK_CAPTURE(Parse, parse_cte_chain, {CteChain()});
BENCHMARK_CAPTURE(Parse, parse_wide_create_table, {WideCreateTable()});
BENCHMARK(GrammarConstruction);

// Parse vs parse+bind+plan, same statements: the gap is the connection's
// statement handling, bind and plan.
BENCHMARK_CAPTURE(Prepare, prepare_select1, std::string{"SELECT 1"});
BENCHMARK_CAPTURE(Prepare, prepare_rows, std::string{kRows});
BENCHMARK_CAPTURE(Prepare, prepare_ints_n64, SelectLiteralsN("1234567", 64));
BENCHMARK_CAPTURE(Prepare, prepare_hex_n64, SelectLiteralsN("0x7FFF1234", 64));
BENCHMARK_CAPTURE(Prepare, prepare_hex128_n64,
                  SelectLiteralsN("0x7FFF1234ABCD5678EF01", 64));
BENCHMARK_CAPTURE(
  Prepare, prepare_hex256_n64,
  SelectLiteralsN(
    "0x7FFF1234ABCD5678EF017FFF1234ABCD5678EF017FFF1234ABCD5678EF012345", 64));

BENCHMARK_CAPTURE(BindLiterals, bind_ones_n64, SelectN(64));
BENCHMARK_CAPTURE(BindLiterals, bind_ints_n64, SelectLiteralsN("1234567", 64));
BENCHMARK_CAPTURE(BindLiterals, bind_bigints_n64,
                  SelectLiteralsN("1234567890123", 64));
BENCHMARK_CAPTURE(BindLiterals, bind_underscores_n64,
                  SelectLiteralsN("1_234_567", 64));
BENCHMARK_CAPTURE(BindLiterals, bind_decimals_n64,
                  SelectLiteralsN("1234.5e-3", 64));
BENCHMARK_CAPTURE(BindLiterals, bind_hex_n64,
                  SelectLiteralsN("0x7FFF1234", 64));
BENCHMARK_CAPTURE(BindLiterals, bind_hex128_n64,
                  SelectLiteralsN("0x7FFF1234ABCD5678EF01", 64));
BENCHMARK_CAPTURE(BindLiterals, bind_huge_n64,
                  SelectLiteralsN("123456789012345678901234567890", 64));

static int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  const int rc = sdb::bench::RunBenchmarks(argc, argv);
  gDb.reset();
  sdb::bench::StopEngine();
  return rc;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);

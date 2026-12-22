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

#include <gtest/gtest.h>

#include "iresearch/analysis/delimited_tokenizer.hpp"
#include "iresearch/analysis/filter_tokens_tokenizer.hpp"
#include "iresearch/analysis/pipeline_tokenizer.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include <string>
#include <vector>

#include "tests/server/function/search/sql_specs.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace sdb::test {
namespace {

using irs::analysis::FilterTokensTokenizer;
using Options = FilterTokensTokenizer::Options;

Options Bind(Options opts) {
  return std::get<Options>(
    BindSql(irs::analysis::TokenizerOptions{std::move(opts)}).config);
}

bool Passes(Options opts, std::string_view value) {
  FilterTokensTokenizer stream{Bind(std::move(opts)), ::tests::MakeCtx()};
  stream.Bind(EngineContext());
  const auto tokens = ::tests::Analyze(stream, value);
  EXPECT_TRUE(tokens.has_value());
  EXPECT_LE(tokens->size(), 1);
  if (tokens->empty()) {
    return false;
  }
  const auto& t = tokens->front();
  EXPECT_EQ(value, t.term);
  EXPECT_EQ(1, t.pos);
  EXPECT_EQ(0, t.offs_start);
  EXPECT_EQ(value.size(), t.offs_end);
  return true;
}

irs::analysis::PipelineTokenizer SplitThenFilter(Options opts) {
  std::vector<irs::analysis::Tokenizer::ptr> stages;
  stages.emplace_back(irs::analysis::DelimitedTokenizer::Make(
    irs::analysis::DelimitedTokenizer::Options{.delimiter = " "},
    ::tests::MakeCtx()));
  stages.emplace_back(
    FilterTokensTokenizer::Make(Bind(std::move(opts)), ::tests::MakeCtx()));
  return irs::analysis::PipelineTokenizer{std::move(stages)};
}

TEST(FilterTokensPredicateTest, KeepsTrueOnly) {
  const Options opts{.predicate = "input NOT LIKE 'http%'"};
  EXPECT_TRUE(Passes(opts, "abc"));
  EXPECT_FALSE(Passes(opts, "https://example.com"));
  const Options nulls{.predicate = "CASE WHEN input = 'keep' THEN true END"};
  EXPECT_TRUE(Passes(nulls, "keep"));
  EXPECT_FALSE(Passes(nulls, "drop"));
}

TEST(FilterTokensPredicateTest, CombinesWithLength) {
  const Options opts{
    .min_length = 2, .max_length = 8, .predicate = "input <> 'the'"};
  EXPECT_FALSE(Passes(opts, "a"));
  EXPECT_FALSE(Passes(opts, "the"));
  EXPECT_FALSE(Passes(opts, "overlylongword"));
  EXPECT_TRUE(Passes(opts, "fox"));
}

TEST(FilterTokensPredicateTest, MustBeBoolean) {
  ASSERT_THROW(Bind({.predicate = "length(input)"}), irs::SqlException);
}

TEST(FilterTokensPredicateTest, RejectsSubqueries) {
  ASSERT_THROW(Bind({.predicate = "input IN (SELECT 'a')"}), irs::SqlException);
}

TEST(FilterTokensPredicateTest, PipelineKeepsOffsets) {
  auto pipe = SplitThenFilter(
    {.min_length = 2, .predicate = "input NOT IN ('the', 'over')"});
  pipe.Bind(EngineContext());
  const std::string data = "the quick fox a over the lazy dog";
  const auto tokens = ::tests::Analyze(pipe, data);
  ASSERT_TRUE(tokens.has_value());
  const std::vector<::tests::AnalyzerToken> expected{{"quick", 1, 4, 9},
                                                     {"fox", 2, 10, 13},
                                                     {"lazy", 3, 25, 29},
                                                     {"dog", 4, 30, 33}};
  ASSERT_EQ(expected, *tokens);
}

TEST(FilterTokensPredicateTest, PipelineSpansBatches) {
  auto pipe = SplitThenFilter({.predicate = "length(input) % 3 = 0"});
  pipe.Bind(EngineContext());
  std::string data;
  std::vector<std::string> expected;
  for (size_t i = 0; i < 5000; ++i) {
    auto word = "w" + std::to_string(i);
    if (word.size() % 3 == 0) {
      expected.push_back(word);
    }
    data += word;
    data += ' ';
  }
  data.pop_back();
  const auto terms = ::tests::AnalyzeTerms(pipe, data);
  ASSERT_TRUE(terms.has_value());
  ASSERT_EQ(expected, *terms);
}

TEST(FilterTokensPredicateTest, ColumnFillMatchesPerValue) {
  const std::vector<std::string> base = {"",
                                         "a",
                                         "ab",
                                         "abc",
                                         "abcd",
                                         "\xC3\xA9\xC3\xA9",
                                         "\xE6\x97\xA5",
                                         std::string(40, 'w'),
                                         "http://x"};
  std::vector<std::string> values;
  for (size_t i = 0; i < 3000; ++i) {
    values.push_back(base[i % base.size()]);
  }
  const Options opts{
    .min_length = 2, .max_length = 40, .predicate = "input NOT LIKE 'http%'"};
  FilterTokensTokenizer stream{Bind(opts), ::tests::MakeCtx()};
  stream.Bind(EngineContext());
  std::vector<duckdb::string_t> vals;
  for (const auto& v : values) {
    vals.emplace_back(v.data(), static_cast<uint32_t>(v.size()));
  }
  std::vector<std::vector<std::string>> got(values.size());
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun> runs) {
    uint32_t tok = 0;
    for (const auto& run : runs) {
      for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
        const auto& t = batch.terms[tok];
        got[run.doc - 1].emplace_back(t.GetData(), t.GetSize());
      }
    }
  };
  ::tests::FnTokenSink sink{irs::TokenLayout::Terms, collect};
  ::tests::FillColumn(stream, vals, 1, sink.writer, sink.layout);
  sink.writer.Finish();
  std::vector<bool> kept;
  for (const auto& v : base) {
    kept.push_back(Passes(opts, v));
  }
  for (size_t v = 0; v < values.size(); ++v) {
    SCOPED_TRACE(testing::Message() << "doc=" << v + 1);
    const std::vector<std::string> expected =
      kept[v % base.size()] ? std::vector<std::string>{values[v]}
                            : std::vector<std::string>{};
    ASSERT_EQ(expected, got[v]);
  }
}

}  // namespace
}  // namespace sdb::test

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

#include <array>

#include "gtest/gtest.h"
#include "iresearch/search/scorers/unscored.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/function/search/search.hpp"
#include "server/function/search/ts_query_codec.hpp"

namespace {

using namespace sdb::connector;

std::string ValueText(const TSQueryRowView& parts) {
  std::string scratch;
  return std::string{RenderTSQueryValueText(parts, scratch)};
}

TEST(ts_query_codec_test, plain_value_round_trips_as_bare_text) {
  const auto value = MakeTSQueryValue(MakeTSQueryType(), "quick brown fox");
  const auto parts = TryGetTSQueryParts(value);
  ASSERT_TRUE(parts.has_value());
  EXPECT_EQ("quick brown fox", parts->text);
  EXPECT_TRUE(parts->tokenizer.empty());
  EXPECT_TRUE(parts->scorer.empty());
  EXPECT_EQ(0, parts->slop);
  EXPECT_FLOAT_EQ(1.0f, parts->boost);
  EXPECT_EQ(TSQueryMerge::Default, parts->merge);
}

TEST(ts_query_codec_test, parts_for_a_bare_type_are_defaults) {
  const auto parts = TSQueryPartsForType(MakeTSQueryType(), "fox");
  EXPECT_EQ("fox", parts.text);
  EXPECT_TRUE(parts.scorer.empty());
  EXPECT_EQ(TSQueryMerge::Default, parts.merge);
}

TEST(ts_query_codec_test, unmodified_value_renders_bare_text) {
  EXPECT_EQ("fox", ValueText({.text = "fox"}));
}

TEST(ts_query_codec_test, modifiers_render_into_the_sql_form) {
  const auto sql = ValueText({.text = "fox",
                              .tokenizer = "en",
                              .scorer = "bm25(1.2, 0.75)",
                              .slop = 3,
                              .boost = 2.5f,
                              .merge = TSQueryMerge::Max});
  EXPECT_NE(std::string::npos, sql.find("fox"));
  EXPECT_NE(std::string::npos, sql.find("en"));
  EXPECT_NE(std::string::npos, sql.find("bm25(1.2, 0.75)"));
  EXPECT_NE(std::string::npos, sql.find("3"));
  EXPECT_NE(std::string::npos, sql.find("max"));
}

TEST(ts_query_codec_test, unscored_renders_as_score_null) {
  EXPECT_EQ("fox", ValueText({.text = "fox"}));
  EXPECT_EQ("'fox'::score(NULL)",
            ValueText({.text = "fox", .scorer = irs::Unscored::type_name()}));
}

TEST(ts_query_codec_test, named_scorer_renders_with_its_parameters) {
  EXPECT_EQ("'fox'::score('bm25(1.2, 0.75)')",
            ValueText({.text = "fox", .scorer = "bm25(1.2, 0.75)"}));
}

TEST(ts_query_codec_test, min_match_renders_as_its_modifier) {
  EXPECT_EQ("'quick fox'::min_match(2)",
            ValueText({.text = "quick fox", .min_match = 2}));
}

duckdb::LogicalType TruncatedTSQueryType(size_t n) {
  duckdb::child_list_t<duckdb::LogicalType> ch;
  const std::array<std::pair<const char*, duckdb::LogicalType>, 7> all{{
    {"text", duckdb::LogicalType::VARCHAR},
    {"tokenizer", duckdb::LogicalType::VARCHAR},
    {"boost", duckdb::LogicalType::FLOAT},
    {"slop", duckdb::LogicalType::USMALLINT},
    {"scorer", duckdb::LogicalType::VARCHAR},
    {"merge", duckdb::LogicalType::UTINYINT},
    {"min_match", duckdb::LogicalType::UINTEGER},
  }};
  for (size_t i = 0; i < n; ++i) {
    ch.emplace_back(all[i].first, all[i].second);
  }
  return duckdb::LogicalType::STRUCT(ch).WithOid(irs::pg::kTsquery,
                                                 std::string{kTSQueryTypeName});
}

duckdb::Value FullStruct(const duckdb::Value& scorer) {
  std::vector<duckdb::Value> children;
  children.emplace_back("fox");
  children.emplace_back("en");
  children.emplace_back(duckdb::Value::FLOAT(2.5f));
  children.emplace_back(duckdb::Value::USMALLINT(3));
  children.emplace_back(scorer);
  children.emplace_back(
    duckdb::Value::UTINYINT(static_cast<uint8_t>(TSQueryMerge::Max)));
  children.emplace_back(duckdb::Value::UINTEGER(2));
  return duckdb::Value::STRUCT(MakeTSQueryType(), std::move(children));
}

TEST(ts_query_codec_test, all_seven_children_decode) {
  const auto value = FullStruct(duckdb::Value("bm25(1.2)"));
  const auto parts = TryGetTSQueryParts(value);
  ASSERT_TRUE(parts.has_value());
  EXPECT_EQ("fox", parts->text);
  EXPECT_EQ("en", parts->tokenizer);
  EXPECT_FLOAT_EQ(2.5f, parts->boost);
  EXPECT_EQ(3, parts->slop);
  EXPECT_EQ("bm25(1.2)", parts->scorer);
  EXPECT_EQ(TSQueryMerge::Max, parts->merge);
  EXPECT_EQ(2u, parts->min_match);
}

TEST(ts_query_codec_test, null_and_empty_scorer_both_decode_to_empty) {
  const auto null_value =
    FullStruct(duckdb::Value{duckdb::LogicalType::VARCHAR});
  const auto empty_value = FullStruct(duckdb::Value(""));
  const auto null_scorer = TryGetTSQueryParts(null_value);
  const auto empty_scorer = TryGetTSQueryParts(empty_value);
  ASSERT_TRUE(null_scorer.has_value());
  ASSERT_TRUE(empty_scorer.has_value());
  EXPECT_TRUE(null_scorer->scorer.empty());
  EXPECT_TRUE(empty_scorer->scorer.empty());
}

TEST(ts_query_codec_test, a_struct_missing_trailing_children_keeps_defaults) {
  std::vector<duckdb::Value> children;
  children.emplace_back("fox");
  children.emplace_back("en");
  children.emplace_back(duckdb::Value::FLOAT(2.0f));
  const auto value =
    duckdb::Value::STRUCT(TruncatedTSQueryType(3), std::move(children));
  const auto parts = TryGetTSQueryParts(value);
  ASSERT_TRUE(parts.has_value());
  EXPECT_EQ("fox", parts->text);
  EXPECT_FLOAT_EQ(2.0f, parts->boost);
  EXPECT_EQ(0, parts->slop);
  EXPECT_TRUE(parts->scorer.empty());
  EXPECT_EQ(TSQueryMerge::Default, parts->merge);
  EXPECT_EQ(0u, parts->min_match);
}

TEST(ts_query_codec_test, null_text_is_not_a_tsquery) {
  std::vector<duckdb::Value> children;
  children.emplace_back(duckdb::Value{duckdb::LogicalType::VARCHAR});
  children.emplace_back(duckdb::Value{duckdb::LogicalType::VARCHAR});
  children.emplace_back(duckdb::Value::FLOAT(1.0f));
  EXPECT_FALSE(TryGetTSQueryParts(duckdb::Value::STRUCT(TruncatedTSQueryType(3),
                                                        std::move(children)))
                 .has_value());
}

TEST(ts_query_codec_test, a_plain_varchar_is_not_a_tsquery) {
  EXPECT_FALSE(TryGetTSQueryParts(duckdb::Value("fox")).has_value());
}

}  // namespace

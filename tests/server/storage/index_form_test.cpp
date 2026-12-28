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

#include <string>
#include <utility>

#include "iresearch/utils/meta/type_limits.hpp"
#include "server/storage/index_form.hpp"

namespace sdb::search {
namespace {

TEST(IndexConfigTest, StoredExpressionNeedsAStoredField) {
  const auto config_of = [](bool store_values) {
    IndexConfig::Fields fields;
    fields.emplace(7, FormField{.store_values = store_values});
    return IndexConfig{
      {{
        .field = 7,
        .type = duckdb::LogicalType::VARCHAR,
        .expression = {.bytes = "lower(title)"},
      }},
      std::move(fields),
    };
  };
  const auto unstored = config_of(false);
  EXPECT_EQ(unstored.StoredExpression(7), nullptr);
  EXPECT_FALSE(unstored.StoresExpressions());
  const auto stored = config_of(true);
  EXPECT_EQ(stored.StoredExpression(7), &stored.keys[0].expression);
  EXPECT_TRUE(stored.StoresExpressions());
  EXPECT_FALSE(unstored.StoresExpressionOf(duckdb::LogicalType::VARCHAR));
  EXPECT_TRUE(stored.StoresExpressionOf(duckdb::LogicalType::VARCHAR));
  EXPECT_FALSE(stored.StoresExpressionOf(duckdb::LogicalType::BIGINT));
  EXPECT_FALSE(stored.HasTermExpressions());
}

TEST(IndexConfigTest, LookupsFollowKeyOrder) {
  constexpr irs::field_id kColumn = 1;
  constexpr irs::field_id kSynthetic = 5;
  constexpr irs::field_id kTerms = 20;
  constexpr irs::field_id kStored = 21;
  constexpr irs::field_id kBoth = 22;
  constexpr auto kNone = irs::field_limits::invalid();
  const auto key = [](irs::field_id field, irs::field_id column,
                      std::string bytes) {
    return FormKey{
      .field = field,
      .column = column,
      .type = duckdb::LogicalType::VARCHAR,
      .expression = {.bytes = std::move(bytes)},
    };
  };
  IndexConfig::Fields fields;
  fields.emplace(kColumn, FormField{
                            .synthetic_column = kSynthetic,
                            .term_dictionary = true,
                          });
  fields.emplace(kTerms, FormField{.term_dictionary = true});
  fields.emplace(kStored, FormField{.store_values = true});
  fields.emplace(kBoth,
                 FormField{.store_values = true, .term_dictionary = true});
  const IndexConfig config{
    {
      key(kColumn, kColumn, ""),
      key(kColumn, kColumn, ""),
      key(kTerms, kNone, "e"),
      key(kStored, kNone, "e"),
      key(kBoth, kNone, "e"),
    },
    std::move(fields),
  };

  EXPECT_EQ(config.FindKey(kColumn), &config.keys[0]);
  EXPECT_TRUE(config.WritesField(config.keys[0]));
  EXPECT_FALSE(config.WritesField(config.keys[1]));
  EXPECT_TRUE(config.WritesField(config.keys[2]));
  EXPECT_EQ(config.FindKey(kTerms), &config.keys[2]);
  EXPECT_EQ(config.FindKey(99), nullptr);
  EXPECT_EQ(config.TermField(kColumn), kColumn);
  EXPECT_EQ(config.TermField(42), irs::field_id{42});
  EXPECT_EQ(config.ColumnOf(kColumn), kColumn);
  EXPECT_EQ(config.ColumnOf(kTerms), kTerms);
  EXPECT_EQ(config.FindFieldIdByExpression({.bytes = "e"}), kTerms);
  const auto expression = config.FindExpressionKeys({.bytes = "e"});
  EXPECT_EQ(expression.term, &config.keys[4]);
  EXPECT_EQ(expression.stored, &config.keys[3]);
  EXPECT_EQ(config.FindExpressionKeys({.bytes = "f"}).term, nullptr);
  EXPECT_EQ(config.StoredExpression(kStored), &config.keys[3].expression);
  EXPECT_EQ(config.StoredExpression(kTerms), nullptr);
  EXPECT_TRUE(config.StoresExpressions());
  EXPECT_TRUE(config.HasTermExpressions());
  const auto owner = config.LookupField(kSynthetic);
  EXPECT_EQ(owner.entry_field_id, kColumn);
  EXPECT_EQ(owner.entry, config.FindEntry(kColumn));
  EXPECT_EQ(config.LookupField(77).entry, nullptr);
}

}  // namespace
}  // namespace sdb::search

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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include <string>

#include "server/catalog/entry/inverted_index.hpp"
#include "server/catalog/store/blob.hpp"

namespace sdb::catalog {
namespace {

TEST(InvertedIndexConfigTest, StoredExpressionNeedsAStoredField) {
  const auto keys = [] {
    return std::vector<InvertedIndexKey>{
      {{.field_id = 7,
        .type = duckdb::LogicalType::VARCHAR,
        .normalized_expression = "lower(title)"},
       "lower(title)"}};
  };
  InvertedIndexFields unstored_fields;
  unstored_fields.emplace(7, InvertedIndexField{{.store_values = false}});
  const InvertedIndexConfig unstored{keys(), std::move(unstored_fields)};
  EXPECT_EQ("", unstored.StoredExpression(7));
  EXPECT_FALSE(unstored.StoresExpressions());
  InvertedIndexFields fields;
  fields.emplace(7, InvertedIndexField{{.store_values = true}});
  const InvertedIndexConfig stored{keys(), std::move(fields)};
  EXPECT_EQ("lower(title)", stored.StoredExpression(7));
  EXPECT_TRUE(stored.StoresExpressions());
}

TEST(InvertedIndexConfigTest, LookupsFollowKeyOrder) {
  constexpr irs::field_id kColumn = 1;
  constexpr irs::field_id kSynthetic = 5;
  constexpr irs::field_id kTerms = 20;
  constexpr irs::field_id kStored = 21;
  constexpr irs::field_id kBoth = 22;
  const auto key = [](irs::field_id field, irs::field_id column,
                      std::string expression) {
    return InvertedIndexKey{{.field_id = field,
                             .column_id = column,
                             .type = duckdb::LogicalType::VARCHAR,
                             .normalized_expression = expression},
                            expression};
  };
  InvertedIndexFields fields;
  fields.emplace(kColumn, InvertedIndexField{{.synthetic_column = kSynthetic,
                                              .indexed_term_dict = true}});
  fields.emplace(kTerms, InvertedIndexField{{.indexed_term_dict = true}});
  fields.emplace(kStored, InvertedIndexField{{.store_values = true}});
  fields.emplace(kBoth, InvertedIndexField{
                          {.store_values = true, .indexed_term_dict = true}});
  const InvertedIndexConfig config{
    {key(kColumn, kColumn, ""), key(kColumn, kColumn, ""),
     key(kTerms, irs::field_limits::invalid(), "e"),
     key(kStored, irs::field_limits::invalid(), "e"),
     key(kBoth, irs::field_limits::invalid(), "e")},
    std::move(fields)};

  EXPECT_EQ(&config.keys[0], config.FindKey(kColumn));
  EXPECT_TRUE(config.WritesField(config.keys[0]));
  EXPECT_FALSE(config.WritesField(config.keys[1]));
  EXPECT_TRUE(config.WritesField(config.keys[2]));
  EXPECT_EQ(&config.keys[2], config.FindKey(kTerms));
  EXPECT_EQ(nullptr, config.FindKey(99));
  EXPECT_EQ(kColumn, config.TermField(kColumn));
  EXPECT_EQ(irs::field_id{42}, config.TermField(42));
  EXPECT_EQ(kColumn, config.ColumnOf(kColumn));
  EXPECT_EQ(kTerms, config.ColumnOf(kTerms));
  EXPECT_EQ(kTerms, config.FindFieldIdByExpression("e"));
  const auto expression = config.FindExpressionKeys("e");
  EXPECT_EQ(&config.keys[4], expression.term);
  EXPECT_EQ(&config.keys[3], expression.stored);
  EXPECT_EQ(nullptr, config.FindExpressionKeys("f").term);
  EXPECT_EQ("e", config.StoredExpression(kStored));
  EXPECT_EQ("", config.StoredExpression(kTerms));
  EXPECT_TRUE(config.StoresExpressions());
  const auto owner = config.LookupField(kSynthetic);
  EXPECT_EQ(kColumn, owner.entry_field_id);
  EXPECT_EQ(config.FindEntry(kColumn), owner.entry);
  EXPECT_EQ(nullptr, config.LookupField(77).entry);
}

TEST(InvertedIndexEntry, ACompressionThatIsNotACodecIsRefused) {
  constexpr irs::field_id kField = 3;
  persistence::InvertedIndexData data;
  auto& options = data.fields[kField].column_options;
  options.compression = duckdb::CompressionType::COMPRESSION_DICT_LZ4;
  EXPECT_EQ(UnpackInvertedIndex("idx", persistence::Pack(data))
              .fields.at(kField)
              .column_options.compression,
            duckdb::CompressionType::COMPRESSION_DICT_LZ4);
  options.compression = duckdb::CompressionType::COMPRESSION_DICTIONARY;
  std::string message;
  try {
    UnpackInvertedIndex("idx", persistence::Pack(data));
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED);
    message = e.what();
  }
  EXPECT_NE(message.find("\"idx\" uses compression 4,"), std::string::npos)
    << message;
  EXPECT_NE(message.find("written by a newer release"), std::string::npos)
    << message;
}

}  // namespace
}  // namespace sdb::catalog

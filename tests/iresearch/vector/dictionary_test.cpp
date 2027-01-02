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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::DictionaryVector;
using duckdb::DictionaryView;
using duckdb::idx_t;
using duckdb::LogicalType;

constexpr idx_t kValues = 8;
constexpr idx_t kRows = 20;

duckdb::SelectionVector RepeatedValues() {
  duckdb::SelectionVector rows{kRows};
  for (idx_t row = 0; row != kRows; ++row) {
    rows.set_index(row, row % kValues);
  }
  return rows;
}

TEST(DictionaryViewTest, AFlatVectorHasNoDictionary) {
  duckdb::Vector flat{LogicalType::BIGINT, kValues};
  duckdb::FlatVector::SetSize(flat, kValues);
  const auto dictionary = DictionaryVector::View(flat);
  EXPECT_FALSE(dictionary.values);
  EXPECT_EQ(0, dictionary.size);
  EXPECT_FALSE(dictionary.IsReusable());
}

TEST(DictionaryViewTest, RowsOfAFlatVectorHaveADictionaryWithoutAnId) {
  duckdb::Vector flat{LogicalType::BIGINT, kValues};
  duckdb::FlatVector::SetSize(flat, kValues);
  const duckdb::Vector sliced{flat, RepeatedValues(), kRows};
  const auto dictionary = DictionaryVector::View(sliced);
  ASSERT_TRUE(dictionary.values);
  EXPECT_EQ(kValues, dictionary.size);
  EXPECT_TRUE(dictionary.id.empty());
  EXPECT_FALSE(dictionary.IsReusable());
}

TEST(DictionaryViewTest, AStoredDictionaryIsReusableBelowTheLimit) {
  const auto entry =
    DictionaryVector::CreateReusableDictionary(LogicalType::BIGINT, kValues);
  duckdb::Vector stored{LogicalType::BIGINT, nullptr, 0};
  stored.Dictionary(entry, RepeatedValues(), kRows);
  const auto dictionary = DictionaryVector::View(stored);
  EXPECT_EQ(&entry->data, dictionary.values);
  EXPECT_EQ(entry->id, dictionary.id);
  EXPECT_EQ(kValues, dictionary.size);
  EXPECT_TRUE(dictionary.IsReusable());
  EXPECT_TRUE(dictionary.IsReusable(kValues + 1));
  EXPECT_FALSE(dictionary.IsReusable(kValues));
}

TEST(DictionaryViewTest, OnlyMoreValuesThanABatchAreTooManyForAHalfEmptyOne) {
  constexpr idx_t kHalf = STANDARD_VECTOR_SIZE / 2;
  const DictionaryView batch{.size = STANDARD_VECTOR_SIZE};
  EXPECT_FALSE(batch.IsLargeFor(1));
  const DictionaryView larger{.size = STANDARD_VECTOR_SIZE + 1};
  EXPECT_TRUE(larger.IsLargeFor(kHalf));
  EXPECT_FALSE(larger.IsLargeFor(kHalf + 1));
}

TEST(DictionaryViewTest, WithoutAnIdValuesHaveToRepeatWithinTheBatch) {
  const DictionaryView unnamed{.size = kValues};
  EXPECT_TRUE(unnamed.SavesWork(2 * kValues + 1, kValues));
  EXPECT_FALSE(unnamed.SavesWork(2 * kValues, kValues + 1));
  const DictionaryView named{.id = "colors", .size = kValues};
  EXPECT_TRUE(named.SavesWork(1, kValues + 1));
  EXPECT_FALSE(named.SavesWork(2 * kValues + 1, kValues));
  EXPECT_FALSE(DictionaryView{}.SavesWork(kRows, kValues));
}

}  // namespace

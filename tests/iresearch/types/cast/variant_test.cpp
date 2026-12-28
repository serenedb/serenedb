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

#include <array>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <vector>

#include "iresearch/types/cast/variant/to_variant.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/variant.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"

namespace {

using namespace duckdb;

uint32_t BlobSize(const std::array<uint32_t, 3>& lengths) {
  Vector row{LogicalType::TUPLE(
               std::vector<LogicalType>(lengths.size(), LogicalType::VARCHAR)),
             1};
  auto& children = StructVector::GetEntries(row);
  for (size_t i = 0; i < lengths.size(); ++i) {
    FlatVector::GetDataMutable<string_t>(children[i])[0] = string_t{lengths[i]};
    FlatVector::SetSize(children[i], 1);
  }
  FlatVector::SetSize(row, 1);

  auto& allocator = Allocator::DefaultAllocator();
  DataChunk offsets;
  offsets.Initialize(allocator,
                     std::vector<LogicalType>(4, LogicalType::UINTEGER), 1);
  offsets.SetChildCardinality(1);
  variant::InitializeOffsets(offsets, 1);

  Vector result{LogicalType::VARIANT(), 1};
  auto& keys = ListVector::GetChildMutable(VariantVector::GetKeys(result));
  OrderedOwningStringMap<uint32_t> dictionary(
    StringVector::GetStringAllocator(keys));
  SelectionVector selection;
  variant::ToVariantSourceData source{row, 1};
  VariantVectorData data{result};
  variant::JSONVariantInputs json{JSON_TYPE_READ_FLAGS, allocator};
  variant::ToVariantGlobalResultData target{data, offsets, dictionary,
                                            selection, json};
  EXPECT_TRUE(variant::ConvertToVariant<false>(source, target, 1, nullptr,
                                               nullptr, true));
  return variant::OffsetData::GetBlob(offsets)[0];
}

TEST(VariantCast, BlobBoundary) {
  constexpr std::array<uint32_t, 3> kBoundary{2'000'000'000, 2'000'000'000,
                                              294'867'278};
  EXPECT_EQ(BlobSize(kBoundary),
            std::numeric_limits<uint32_t>::max() - 100'000);
  EXPECT_THROW(BlobSize({2'000'000'000, 2'000'000'000, 295'067'278}),
               InvalidInputException);
  EXPECT_THROW(BlobSize({1'600'000'000, 1'600'000'000, 1'600'000'000}),
               InvalidInputException);

  // The full cast from blob_offset_overflow.test_slow holds both the input
  // and a 4 GiB result. Reserve that allocation for --long-tests.
  const auto scale = std::getenv("SDB_LONG_TESTS") ? 1 : 1000;
  Connection con;
  auto result = con.Query(
    "CREATE TEMP TABLE boundary AS SELECT repeat('a', ?) a, repeat('b', ?) b, "
    "repeat('c', ?) c",
    kBoundary[0] / scale, kBoundary[1] / scale, kBoundary[2] / scale);
  ASSERT_FALSE(result->HasError()) << result->GetError();
  result =
    con.Query("SELECT CAST(ROW(a, b, c) AS VARIANT) IS NOT NULL FROM boundary");
  ASSERT_FALSE(result->HasError()) << result->GetError();
  EXPECT_TRUE(result->Collection().GetValue(0, 0).GetValue<bool>());
}

}  // namespace

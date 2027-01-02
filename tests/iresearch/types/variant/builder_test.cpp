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
#include <cstdint>
#include <string_view>

#include "iresearch/types/variant/builder.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::VariantLogicalType;

struct KnownTypes {
  bool Emit(idx_t row, duckdb::VariantBuilder& builder) const {
    if (row == 1) {
      return true;
    }
    const std::array<duckdb::string_t, 4> keys{"flag", "n", "off", "word"};
    builder.EmitObject(
      keys.size(), [&](idx_t i) { return keys[i]; },
      [&](idx_t i) {
        switch (i) {
          case 0:
            builder.EmitBool(true);
            break;
          case 1:
            builder.Emit(VariantLogicalType::UINT64, uint64_t{7});
            break;
          case 2:
            builder.EmitBool(false);
            break;
          default:
            builder.Emit(VariantLogicalType::VARCHAR,
                         std::string_view{"a string longer than inlined"});
            break;
        }
      });
    return false;
  }
};

TEST(VariantTest, BuilderPreservesKnownValuesAndNullRow) {
  const KnownTypes source;
  duckdb::Vector result{LogicalType::VARIANT(), 2};
  duckdb::BuildVariant(source, 2, result);
  EXPECT_EQ(result.GetValue(0).ToString(),
            "{'flag': true, 'n': 7, 'off': false, 'word': a string longer "
            "than inlined}");
  EXPECT_TRUE(result.GetValue(1).IsNull());
}

struct RepeatedKey {
  bool Emit(idx_t, duckdb::VariantBuilder& builder) const {
    const std::array<duckdb::string_t, 3> keys{"a", "a", "b"};
    builder.EmitObject(
      keys.size(), [&](idx_t i) { return keys[i]; },
      [&](idx_t i) {
        if (i == 1) {
          builder.EmitArray(0, [](idx_t) {});
        } else {
          builder.EmitNull();
        }
      });
    return false;
  }
};

TEST(VariantTest, JsonCastKeepsLastValueOfRepeatedKey) {
  const RepeatedKey source;
  duckdb::Vector variant{LogicalType::VARIANT(), 1};
  duckdb::BuildVariant(source, 1, variant);
  duckdb::Vector json{LogicalType::JSON(), 1};
  duckdb::VectorOperations::DefaultCast(variant, json, 1);
  EXPECT_EQ(json.GetValue(0).ToString(), R"({"a":[],"b":null})");
}

}  // namespace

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
#include <bit>
#include <cstdint>
#include <limits>
#include <random>
#include <string_view>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "iresearch/vector/writer.hpp"

namespace {

using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::MapInvalidReason;
using duckdb::Vector;

constexpr idx_t kKeys = 2000;
constexpr idx_t kRows = 2000;

MapInvalidReason CheckSortKeys(
  const duckdb::VectorIterator<duckdb::string_t>& sort_keys,
  const duckdb::VectorValidityIterator& validity, duckdb::list_entry_t row) {
  irs::containers::FlatHashSet<std::string_view> seen;
  for (idx_t i = row.offset; i < row.offset + row.length; ++i) {
    if (!validity.IsValid(i)) {
      return MapInvalidReason::NULL_KEY;
    }
    if (!seen.insert(sort_keys[i].GetValue().AsView()).second) {
      return MapInvalidReason::DUPLICATE_KEY;
    }
  }
  return MapInvalidReason::VALID;
}

void CheckRows(const Vector& keys, std::mt19937& random) {
  Vector lists{LogicalType::LIST(keys.GetType()), kRows};
  {
    auto writer =
      duckdb::FlatVector::Writer<duckdb::list_entry_t>(lists, kRows);
    for (idx_t row = 0; row < kRows; ++row) {
      const idx_t length = random() % (row % 4 == 0 ? 40 : 5);
      writer.WriteValue({random() % (kKeys - length), length});
    }
  }
  Vector sort_keys{LogicalType::BLOB, kKeys};
  duckdb::CreateSortKeyHelpers::CreateSortKey(keys, duckdb::OrderModifiers(),
                                              sort_keys);
  const auto texts = sort_keys.Values<duckdb::string_t>();
  const auto validity = keys.Validity();
  const auto* const entries =
    duckdb::FlatVector::GetData<duckdb::list_entry_t>(lists);
  duckdb::MapValidityChecker checker{lists, keys};
  idx_t valid = 0;
  idx_t duplicate = 0;
  for (idx_t row = 0; row < kRows; ++row) {
    const auto expected = CheckSortKeys(texts, validity, entries[row]);
    ASSERT_EQ(checker.CheckRow(row), expected)
      << entries[row].offset << ' ' << entries[row].length;
    valid += expected == MapInvalidReason::VALID;
    duplicate += expected == MapInvalidReason::DUPLICATE_KEY;
  }
  EXPECT_GT(valid, 0);
  EXPECT_GT(duplicate, 0);
}

template<typename T, typename Generate>
void CheckKeys(const LogicalType& type, Generate&& generate) {
  SCOPED_TRACE(type.ToString());
  std::mt19937 random{42};
  duckdb::SelectionVector reversed{kKeys};
  for (idx_t i = 0; i < kKeys; ++i) {
    reversed.set_index(i, kKeys - 1 - i);
  }
  for (const bool nulls : {false, true}) {
    Vector keys{type, kKeys};
    {
      auto writer = duckdb::FlatVector::Writer<T>(keys, kKeys);
      for (idx_t i = 0; i < kKeys; ++i) {
        if (nulls && random() % 20 == 0) {
          writer.WriteNull();
        } else {
          writer.WriteValue(generate(random));
        }
      }
    }
    CheckRows(keys, random);
    CheckRows(Vector{keys, reversed, kKeys}, random);
  }
}

template<typename T>
void CheckIntegers(const LogicalType& type) {
  CheckKeys<T>(type, [](std::mt19937& random) {
    return static_cast<T>(std::numeric_limits<T>::max() -
                          static_cast<T>(random() % 120));
  });
}

template<typename T, typename Bits>
void CheckFloats(const LogicalType& type) {
  constexpr auto kInfinity = std::numeric_limits<T>::infinity();
  constexpr auto kNan =
    std::bit_cast<Bits>(std::numeric_limits<T>::quiet_NaN());
  constexpr std::array kSpecial{T{0},
                                -T{0},
                                kInfinity,
                                -kInfinity,
                                std::numeric_limits<T>::denorm_min(),
                                -std::numeric_limits<T>::denorm_min(),
                                std::bit_cast<T>(kNan),
                                std::bit_cast<T>(static_cast<Bits>(kNan + 1)),
                                -std::bit_cast<T>(kNan)};
  CheckKeys<T>(type, [&](std::mt19937& random) {
    const auto choice = random() % 400;
    return choice < kSpecial.size() ? kSpecial[choice]
                                    : (static_cast<T>(choice) - 200) / 8;
  });
}

TEST(MapValidityCheckerTest, MatchesSortKeysForEveryFixedWidthType) {
  CheckKeys<bool>(LogicalType::BOOLEAN,
                  [](std::mt19937& random) { return random() % 2 == 0; });
  CheckIntegers<int8_t>(LogicalType::TINYINT);
  CheckIntegers<int16_t>(LogicalType::SMALLINT);
  CheckIntegers<int32_t>(LogicalType::INTEGER);
  CheckIntegers<int64_t>(LogicalType::BIGINT);
  CheckIntegers<uint8_t>(LogicalType::UTINYINT);
  CheckIntegers<uint16_t>(LogicalType::USMALLINT);
  CheckIntegers<uint32_t>(LogicalType::UINTEGER);
  CheckIntegers<uint64_t>(LogicalType::UBIGINT);
  CheckFloats<float, uint32_t>(LogicalType::FLOAT);
  CheckFloats<double, uint64_t>(LogicalType::DOUBLE);
  CheckKeys<duckdb::hugeint_t>(LogicalType::HUGEINT, [](std::mt19937& random) {
    return duckdb::hugeint_t{static_cast<int64_t>(random() % 12) - 6,
                             random() % 12};
  });
  CheckKeys<duckdb::uhugeint_t>(
    LogicalType::UHUGEINT, [](std::mt19937& random) {
      return duckdb::uhugeint_t{random() % 12, random() % 12};
    });
  CheckKeys<duckdb::interval_t>(
    LogicalType::INTERVAL, [](std::mt19937& random) {
      duckdb::interval_t value;
      value.months = static_cast<int32_t>(random() % 3) - 1;
      value.days = static_cast<int32_t>(random() % 60) - 30;
      value.micros = (static_cast<int64_t>(random() % 5) - 2) *
                     (duckdb::Interval::MICROS_PER_DAY / 2);
      return value;
    });
}

TEST(MapValidityCheckerTest, MatchesSortKeysForTexts) {
  static constexpr std::string_view kText =
    "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdef";
  CheckKeys<duckdb::string_t>(LogicalType::VARCHAR, [](std::mt19937& random) {
    return duckdb::string_t{kText.data() + random() % 26,
                            static_cast<uint32_t>(random() % 20)};
  });
}

}  // namespace

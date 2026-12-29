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

#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <type_traits>
#include <vector>

#include "iresearch/types/hash.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

template<typename T>
uint64_t BitsOf(T value) {
  if constexpr (std::is_floating_point_v<T>) {
    if (value == 0) {
      value = 0;
    } else if (std::isnan(value)) {
      value = std::numeric_limits<T>::quiet_NaN();
    }
    using Bits = std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>;
    return std::bit_cast<Bits>(value);
  } else if constexpr (sizeof(T) == sizeof(uint64_t)) {
    return static_cast<uint64_t>(value);
  } else {
    return static_cast<uint32_t>(value);
  }
}

template<typename T>
std::vector<T> Values() {
  std::vector<T> values;
  if constexpr (std::is_same_v<T, bool>) {
    return {false, true};
  } else {
    using Limits = std::numeric_limits<T>;
    values = {T{0}, T{1}, Limits::min(), Limits::max(), Limits::lowest()};
    if constexpr (std::is_signed_v<T>) {
      values.push_back(T{-1});
    }
    if constexpr (std::is_integral_v<T>) {
      for (int bit = 0;
           bit < std::numeric_limits<std::make_unsigned_t<T>>::digits; ++bit) {
        const auto power = static_cast<T>(uint64_t{1} << bit);
        const auto below = static_cast<T>((uint64_t{1} << bit) - 1);
        values.insert(values.end(), {power, below, static_cast<T>(~power)});
      }
    }
    if constexpr (std::is_floating_point_v<T>) {
      values.insert(
        values.end(),
        {-T{0}, Limits::quiet_NaN(), -Limits::quiet_NaN(),
         static_cast<T>(std::nan("7")), Limits::infinity(), -Limits::infinity(),
         Limits::denorm_min(), Limits::epsilon()});
    }
    std::mt19937_64 random{42};
    while (values.size() < 1000) {
      T value;
      const auto bits = random();
      std::memcpy(&value, &bits, sizeof(value));
      values.push_back(value);
    }
    return values;
  }
}

TEST(HashTest, EqualHashesMeanEqualValuesOfTypesUpToEightBytes) {
  const auto check = []<typename T>(const duckdb::LogicalType& type) {
    SCOPED_TRACE(type.ToString());
    const auto values = Values<T>();
    duckdb::Vector input{type};
    auto* data = duckdb::FlatVector::GetDataMutable<T>(input);
    for (size_t i = 0; i < values.size(); ++i) {
      data[i] = values[i];
    }
    duckdb::FlatVector::SetSize(input, duckdb::count_t(values.size()));
    duckdb::Vector result{duckdb::LogicalType::HASH};
    duckdb::VectorOperations::Hash(input, result);
    const auto* hashes = duckdb::FlatVector::GetData<duckdb::hash_t>(result);
    for (size_t i = 0; i < values.size(); ++i) {
      ASSERT_EQ(duckdb::InvertMurmurHash64(hashes[i]), BitsOf(values[i])) << i;
      for (size_t j = 0; j < i; ++j) {
        ASSERT_EQ(hashes[i] == hashes[j],
                  duckdb::Equals::Operation<T>(values[i], values[j]))
          << i << " " << j;
      }
    }
  };
  check.operator()<bool>(duckdb::LogicalType::BOOLEAN);
  check.operator()<int8_t>(duckdb::LogicalType::TINYINT);
  check.operator()<int16_t>(duckdb::LogicalType::SMALLINT);
  check.operator()<int32_t>(duckdb::LogicalType::INTEGER);
  check.operator()<int64_t>(duckdb::LogicalType::BIGINT);
  check.operator()<uint8_t>(duckdb::LogicalType::UTINYINT);
  check.operator()<uint16_t>(duckdb::LogicalType::USMALLINT);
  check.operator()<uint32_t>(duckdb::LogicalType::UINTEGER);
  check.operator()<uint64_t>(duckdb::LogicalType::UBIGINT);
  check.operator()<float>(duckdb::LogicalType::FLOAT);
  check.operator()<double>(duckdb::LogicalType::DOUBLE);
}

TEST(HashTest, AHashOfANumberLeadsBackToIt) {
  for (const auto number : Values<uint64_t>()) {
    ASSERT_EQ(duckdb::InvertMurmurHash64(duckdb::MurmurHash64(number)), number);
    ASSERT_EQ(duckdb::MurmurHash64(duckdb::InvertMurmurHash64(number)), number);
  }
}

TEST(HashTest, UnhashGivesBackTheValues) {
  using Type = duckdb::LogicalType;
  const auto check = []<typename T>(const Type& type) {
    SCOPED_TRACE(type.ToString());
    ASSERT_TRUE(duckdb::VectorOperations::HashGivesValue(type.InternalType()));
    const auto values = Values<T>();
    duckdb::Vector input{type};
    auto* data = duckdb::FlatVector::GetDataMutable(input);
    for (size_t i = 0; i < values.size(); ++i) {
      const T value = values[i];
      std::memcpy(data + i * sizeof(T), &value, sizeof(T));
    }
    duckdb::FlatVector::SetSize(input, duckdb::count_t(values.size()));
    duckdb::Vector hashes{Type::HASH};
    duckdb::VectorOperations::Hash(input, hashes);
    duckdb::Vector output{type};
    duckdb::VectorOperations::Unhash(
      duckdb::FlatVector::GetData<duckdb::hash_t>(hashes), values.size(),
      output);
    ASSERT_EQ(std::memcmp(duckdb::FlatVector::GetDataMutable(output), data,
                          values.size() * sizeof(T)),
              0)
      << "VectorOperations::Hash and VectorOperations::Unhash no longer belong "
         "together. A GROUP BY of one number keeps only its hash, so Unhash "
         "has "
         "to invert the hash function that is used now";
  };
  check.operator()<bool>(Type::BOOLEAN);
  check.operator()<int8_t>(Type::TINYINT);
  check.operator()<int16_t>(Type::SMALLINT);
  check.operator()<int32_t>(Type::INTEGER);
  check.operator()<int64_t>(Type::BIGINT);
  check.operator()<uint8_t>(Type::UTINYINT);
  check.operator()<uint16_t>(Type::USMALLINT);
  check.operator()<uint32_t>(Type::UINTEGER);
  check.operator()<uint64_t>(Type::UBIGINT);
  check.operator()<int16_t>(Type::DECIMAL(4, 1));
  check.operator()<int32_t>(Type::DECIMAL(9, 2));
  check.operator()<int64_t>(Type::DECIMAL(18, 3));
  check.operator()<int32_t>(Type::DATE);
  check.operator()<int64_t>(Type::TIME);
  check.operator()<int64_t>(Type::TIME_NS);
  check.operator()<uint64_t>(Type::TIME_TZ);
  check.operator()<int64_t>(Type::TIMESTAMP);
  check.operator()<int64_t>(Type::TIMESTAMP_S);
  check.operator()<int64_t>(Type::TIMESTAMP_MS);
  check.operator()<int64_t>(Type::TIMESTAMP_NS);
  check.operator()<int64_t>(Type::TIMESTAMP_TZ);
}

TEST(HashTest, AHashGivesBackOnlyValuesItKeepsWhole) {
  using duckdb::PhysicalType;
  using duckdb::VectorOperations;
  for (const auto type : {PhysicalType::FLOAT, PhysicalType::DOUBLE}) {
    EXPECT_TRUE(VectorOperations::HashIdentifies(type));
    EXPECT_FALSE(VectorOperations::HashGivesValue(type));
  }
  for (const auto type :
       {PhysicalType::INT128, PhysicalType::UINT128, PhysicalType::INTERVAL,
        PhysicalType::VARCHAR, PhysicalType::LIST, PhysicalType::STRUCT}) {
    EXPECT_FALSE(VectorOperations::HashIdentifies(type));
    EXPECT_FALSE(VectorOperations::HashGivesValue(type));
  }
}

}  // namespace

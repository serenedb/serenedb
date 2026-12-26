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
#include <iresearch/common/operator/comparison_operators.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/row/key_type_axis.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/utils/dispatch.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <random>
#include <type_traits>
#include <vector>

#include "tests_shared.hpp"

namespace {

constexpr uint64_t kFactor = 0xd6e8feb86659fd93U;

constexpr uint64_t kInverse = [] {
  auto inverse = kFactor;
  for (int correct_bits = 3; correct_bits < 64; correct_bits *= 2) {
    inverse *= 2 - kFactor * inverse;
  }
  return inverse;
}();

static_assert(kFactor * kInverse == 1);

uint64_t Unhash(duckdb::hash_t hash) {
  hash ^= hash >> 32;
  hash *= kInverse;
  hash ^= hash >> 32;
  hash *= kInverse;
  return hash ^ hash >> 32;
}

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

duckdb::LogicalType TypeOf(duckdb::PhysicalType type) {
  switch (type) {
    using enum duckdb::PhysicalType;
    case BOOL:
      return duckdb::LogicalType::BOOLEAN;
    case INT8:
      return duckdb::LogicalType::TINYINT;
    case INT16:
      return duckdb::LogicalType::SMALLINT;
    case INT32:
      return duckdb::LogicalType::INTEGER;
    case INT64:
      return duckdb::LogicalType::BIGINT;
    case UINT8:
      return duckdb::LogicalType::UTINYINT;
    case UINT16:
      return duckdb::LogicalType::USMALLINT;
    case UINT32:
      return duckdb::LogicalType::UINTEGER;
    case UINT64:
      return duckdb::LogicalType::UBIGINT;
    case FLOAT:
      return duckdb::LogicalType::FLOAT;
    default:
      return duckdb::LogicalType::DOUBLE;
  }
}

TEST(HashTest, EqualHashesMeanEqualValuesOfHashIdentifiedTypes) {
  using duckdb::HashIdentifiedTypes;
  for (const auto type : HashIdentifiedTypes::kKeys) {
    SCOPED_TRACE(magic_enum::enum_name(type));
    irs::Resolve<HashIdentifiedTypes>(type, [&]<typename T> {
      const auto values = Values<T>();
      duckdb::Vector input{TypeOf(type)};
      ASSERT_EQ(input.GetType().InternalType(), type);
      auto* data = duckdb::FlatVector::GetDataMutable<T>(input);
      for (size_t i = 0; i < values.size(); ++i) {
        data[i] = values[i];
      }
      duckdb::FlatVector::SetSize(input, duckdb::count_t(values.size()));
      duckdb::Vector result{duckdb::LogicalType::HASH};
      duckdb::VectorOperations::Hash(input, result);
      const auto* hashes = duckdb::FlatVector::GetData<duckdb::hash_t>(result);
      for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(Unhash(hashes[i]), BitsOf(values[i])) << i;
        for (size_t j = 0; j < i; ++j) {
          ASSERT_EQ(hashes[i] == hashes[j],
                    duckdb::Equals::Operation<T>(values[i], values[j]))
            << i << " " << j;
        }
      }
    });
  }
}

}  // namespace

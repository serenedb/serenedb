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

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/hash/stable_hash.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <limits>
#include <memory>
#include <random>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/value_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/struct.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr duckdb::idx_t kRows = 1037;
constexpr uint32_t kLongest = 1300;
constexpr size_t kKinds = 6;

constexpr auto kBytes = [] {
  std::array<char, kLongest + 64> bytes;
  for (size_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = static_cast<char>(i * 131 + i / 256 + 7);
  }
  return bytes;
}();

class Rows {
 public:
  explicit Rows(bool has_nulls = false) : _has_nulls{has_nulls} {
    _columns.reserve(2 * kKinds);
    for (const auto& type :
         {duckdb::LogicalType::USMALLINT, duckdb::LogicalType::BLOB,
          duckdb::LogicalType::UINTEGER, duckdb::LogicalType::UHUGEINT,
          duckdb::LogicalType::DOUBLE, duckdb::LogicalType::UBIGINT}) {
      duckdb::FlatVector::SetSize(_columns.emplace_back(type, kRows), kRows);
    }
    for (size_t kind = 0; kind < kKinds; ++kind) {
      for (duckdb::idx_t i = 0; i < kRows; ++i) {
        if (IsNull(kind, i)) {
          duckdb::FlatVector::SetNull(_columns[kind], i, true);
        }
      }
    }
    for (size_t kind = 0; kind < kKinds; ++kind) {
      _columns.push_back(duckdb::Vector::Ref(_columns[kind]));
    }
    for (duckdb::idx_t i = 0; i < kRows; ++i) {
      const uint64_t u64 = i * 0x123456789abcdefULL;
      U16()[i] = static_cast<uint16_t>(i * 57);
      Strings()[i] = duckdb::string_t{
        kBytes.data() + i % 64,
        static_cast<uint32_t>(i / 40 % 2 == 0 ? i % 17 : i * 7919 % kLongest)};
      U32()[i] = static_cast<uint32_t>(i * 0x9e3779b1);
      U128()[i] = duckdb::uhugeint_t{u64, i};
      F64()[i] = i % 7 == 0 ? -0.0 : static_cast<double>(i) / 3;
      U64()[i] = u64;
    }
  }

  std::span<const duckdb::Vector> Columns() const { return _columns; }

  bool IsNull(size_t column, duckdb::idx_t row) const {
    if (!_has_nulls) {
      return false;
    }
    switch (column % kKinds) {
      case 0:
        return row % 5 == 0;
      case 1:
        return row / 64 % 3 == 1;
      case 2:
        return row % 64 == 63;
      case 3:
        return row / 128 % 2 == 0;
      case 4:
        return false;
      default:
        return row % 2 == 0;
    }
  }

  template<typename H>
  H Combine(H state, size_t column, duckdb::idx_t row) {
    if (IsNull(column, row)) {
      return H::combine(std::move(state), duckdb::VectorOperations::kNullHash);
    }
    switch (column % kKinds) {
      case 0:
        return H::combine(std::move(state), U16()[row]);
      case 1:
        return H::combine(std::move(state), Strings()[row]);
      case 2:
        return H::combine(std::move(state), U32()[row]);
      case 3:
        return H::combine(std::move(state), U128()[row]);
      case 4:
        return H::combine(std::move(state), F64()[row]);
      default:
        return H::combine(std::move(state), U64()[row]);
    }
  }

 private:
  template<typename T>
  T* Data(size_t kind) {
    return duckdb::FlatVector::GetDataMutable<T>(_columns[kind]);
  }
  uint16_t* U16() { return Data<uint16_t>(0); }
  duckdb::string_t* Strings() { return Data<duckdb::string_t>(1); }
  uint32_t* U32() { return Data<uint32_t>(2); }
  duckdb::uhugeint_t* U128() { return Data<duckdb::uhugeint_t>(3); }
  double* F64() { return Data<double>(4); }
  uint64_t* U64() { return Data<uint64_t>(5); }

  bool _has_nulls;
  std::vector<duckdb::Vector> _columns;
};

struct RowValues {
  Rows& rows;
  size_t first;
  size_t count;
  duckdb::idx_t row;

  template<typename H>
  friend H AbslHashValue(H state, const RowValues& values) {
    for (size_t i = 0; i < values.count; ++i) {
      state =
        values.rows.Combine(std::move(state), values.first + i, values.row);
    }
    return state;
  }
};

duckdb::hash_t HashOne(const duckdb::Vector& vector) {
  duckdb::Vector hashes{duckdb::LogicalType::HASH, 1};
  duckdb::VectorOperations::Hash(vector, hashes, 1);
  return duckdb::ConstantVector::GetData<duckdb::hash_t>(hashes)[0];
}

std::vector<duckdb::hash_t> HashAll(std::span<const duckdb::Vector> columns,
                                    duckdb::idx_t count) {
  duckdb::Vector hashes{duckdb::LogicalType::HASH, count};
  duckdb::VectorOperations::Hash(columns, hashes, count);
  const auto* data = duckdb::FlatVector::GetData<duckdb::hash_t>(hashes);
  return {data, data + count};
}

template<typename T>
void ExpectHashedLikeTheirColumn(const duckdb::LogicalType& type,
                                 const std::vector<T>& values) {
  duckdb::Vector column{type, values.size()};
  duckdb::FlatVector::SetSize(column, values.size());
  absl::c_copy(values, duckdb::FlatVector::GetDataMutable<T>(column));
  std::vector<duckdb::hash_t> expected;
  absl::c_transform(values, std::back_inserter(expected),
                    [](const T& value) { return absl::StableHash(value); });
  EXPECT_EQ(HashAll({&column, 1}, values.size()), expected) << type.ToString();
}

template<typename T>
void ExpectNumbersHashedLikeTheirColumn(const duckdb::LogicalType& type) {
  using Limits = std::numeric_limits<T>;
  ExpectHashedLikeTheirColumn<T>(
    type, {T{0}, T{1}, T{100}, static_cast<T>(-T{1}), Limits::lowest(),
           Limits::max(), static_cast<T>(-T{0}), Limits::quiet_NaN(),
           static_cast<T>(-Limits::quiet_NaN())});
}

template<typename T>
std::vector<T> EdgesAndRandom() {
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

}  // namespace

TEST(Hash, StringsArePinned) {
  EXPECT_EQ(absl::StableHash(std::string_view{}),
            absl::StableHash(duckdb::string_t{kBytes.data(), 0}));
  uint64_t digest = 0;
  for (uint32_t size = 0; size <= kLongest; ++size) {
    for (uint32_t at = 0; at < 64; at += 7) {
      const char* data = kBytes.data() + at;
      const auto hash = absl::StableHash(duckdb::string_t{data, size});
      ASSERT_EQ(hash, absl::StableHash(std::string_view{data, size}))
        << size << " " << at;
      digest = digest * 31 + hash;
    }
  }
  EXPECT_EQ(digest, 0xcabb6b846e602f97ULL);
}

TEST(Hash, ValuesHashLikeTheirColumn) {
  using duckdb::LogicalType;
  ExpectHashedLikeTheirColumn<bool>(LogicalType::BOOLEAN, {false, true});
  ExpectNumbersHashedLikeTheirColumn<int8_t>(LogicalType::TINYINT);
  ExpectNumbersHashedLikeTheirColumn<int16_t>(LogicalType::SMALLINT);
  ExpectNumbersHashedLikeTheirColumn<int32_t>(LogicalType::INTEGER);
  ExpectNumbersHashedLikeTheirColumn<int64_t>(LogicalType::BIGINT);
  ExpectNumbersHashedLikeTheirColumn<uint8_t>(LogicalType::UTINYINT);
  ExpectNumbersHashedLikeTheirColumn<uint16_t>(LogicalType::USMALLINT);
  ExpectNumbersHashedLikeTheirColumn<uint32_t>(LogicalType::UINTEGER);
  ExpectNumbersHashedLikeTheirColumn<uint64_t>(LogicalType::UBIGINT);
  ExpectNumbersHashedLikeTheirColumn<float>(LogicalType::FLOAT);
  ExpectNumbersHashedLikeTheirColumn<double>(LogicalType::DOUBLE);
  ExpectHashedLikeTheirColumn<duckdb::hugeint_t>(
    LogicalType::HUGEINT, {duckdb::hugeint_t{0}, duckdb::hugeint_t{-1},
                           std::numeric_limits<duckdb::hugeint_t>::max()});
  ExpectHashedLikeTheirColumn<duckdb::uhugeint_t>(
    LogicalType::UHUGEINT, {duckdb::uhugeint_t{0}, duckdb::uhugeint_t{7},
                            std::numeric_limits<duckdb::uhugeint_t>::max()});
  ExpectHashedLikeTheirColumn<duckdb::interval_t>(
    LogicalType::INTERVAL, {{0, 0, 0}, {1, 2, 3}, {0, 0, -1}, {0, 30, 0}});
}

TEST(Hash, RowsArePinnedAndHashLikeTheirValues) {
  Rows rows;
  const auto columns = rows.Columns();
  uint64_t digest = 0;
  for (size_t first = 0; first < columns.size(); ++first) {
    for (size_t count = 1; first + count <= columns.size(); ++count) {
      const auto hashes = HashAll(columns.subspan(first, count), kRows);
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        ASSERT_EQ(hashes[row],
                  absl::StableHash(RowValues{rows, first, count, row}))
          << "first " << first << " count " << count << " row " << row;
        digest = digest * 31 + hashes[row];
      }
    }
  }
  EXPECT_EQ(digest, 0x36734a505a9fa9f6ULL);
}

TEST(Hash, PlainValuesHashLikeTheirColumn) {
  Rows rows;
  for (const auto& column : rows.Columns().first(kKinds)) {
    std::vector<duckdb::hash_t> hashes(kRows);
    duckdb::VectorOperations::Hash(column.GetType().InternalType(),
                                   duckdb::FlatVector::GetData(column), kRows,
                                   hashes.data());
    EXPECT_EQ(hashes, HashAll({&column, 1}, kRows))
      << column.GetType().ToString();
  }
}

TEST(Hash, NullsHashAsOneWordOfTheirRow) {
  Rows rows{true};
  const auto columns = rows.Columns();
  for (size_t first = 0; first < columns.size(); ++first) {
    for (size_t count = 1; first + count <= columns.size(); ++count) {
      const auto hashes = HashAll(columns.subspan(first, count), kRows);
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        ASSERT_EQ(hashes[row],
                  count == 1 && rows.IsNull(first, row)
                    ? duckdb::VectorOperations::kNullHash
                    : absl::StableHash(RowValues{rows, first, count, row}))
          << "first " << first << " count " << count << " row " << row;
      }
    }
  }
}

TEST(Hash, HashesOfLongValuesTakeTheirPlaceInARow) {
  Rows rows{true};
  const auto columns = rows.Columns();
  std::vector<duckdb::Vector> hashed;
  size_t replaced = 0;
  for (const auto& column : columns) {
    if (!duckdb::VectorOperations::AddsItsHashToRow(column.GetType())) {
      hashed.push_back(duckdb::Vector::Ref(column));
      continue;
    }
    auto& hashes = hashed.emplace_back(duckdb::LogicalType::HASH, kRows);
    duckdb::VectorOperations::Hash(column, hashes, kRows);
    ++replaced;
  }
  EXPECT_EQ(replaced, columns.size() / kKinds * 2);
  for (size_t count = 2; count <= columns.size(); ++count) {
    EXPECT_EQ(HashAll(std::span{hashed}.first(count), kRows),
              HashAll(columns.first(count), kRows))
      << count;
  }
}

TEST(Hash, StoredDictionariesHashLikeTheirValues) {
  Rows rows{true};
  const auto& texts = rows.Columns()[1];
  auto dictionary =
    duckdb::DictionaryVector::CreateReusableDictionary(texts.GetType(), kRows);
  duckdb::SelectionVector shuffled{kRows};
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    dictionary->data.SetValue(i, texts.GetValue(i));
    shuffled.set_index(i, i * 7919 % kRows);
  }
  std::vector<duckdb::Vector> stored;
  stored.emplace_back(texts.GetType(), nullptr, 0)
    .Dictionary(std::move(dictionary), shuffled, kRows);
  ASSERT_TRUE(duckdb::DictionaryVector::CanCacheHashes(stored[0]));
  std::vector<duckdb::Vector> sliced;
  sliced.emplace_back(texts, shuffled, kRows);
  for (size_t kind = 0; kind < kKinds; ++kind) {
    EXPECT_EQ(HashAll(stored, kRows), HashAll(sliced, kRows)) << kind;
    stored.push_back(duckdb::Vector::Ref(rows.Columns()[kind]));
    sliced.push_back(duckdb::Vector::Ref(rows.Columns()[kind]));
  }
}

TEST(Hash, StructsMayBeDeep) {
  auto value = duckdb::Value::INTEGER(7);
  for (size_t level = 0; level < 1000; ++level) {
    value = duckdb::Value::STRUCT({{"a", std::move(value)}});
  }
  const auto constant = HashOne(duckdb::Vector{value, duckdb::count_t{1}});
  duckdb::Vector flat{value.type()};
  duckdb::FlatVector::SetSize(flat, 1);
  flat.SetValue(0, value);
  EXPECT_EQ(HashAll({&flat, 1}, 1)[0], constant);
}

TEST(Hash, EqualWhateverTheVectorShape) {
  Rows rows{true};
  const auto columns = rows.Columns();
  duckdb::Vector nullable{duckdb::LogicalType::BIGINT, kRows};
  duckdb::FlatVector::SetSize(nullable, kRows);
  auto* bigints = duckdb::FlatVector::GetDataMutable<int64_t>(nullable);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    bigints[i] = static_cast<int64_t>(i) - 500;
    duckdb::FlatVector::SetNull(nullable, i, i % 5 == 0);
  }
  std::vector<duckdb::Vector> flat;
  flat.push_back(duckdb::Vector::Ref(nullable));
  for (size_t kind = 0; kind < kKinds; ++kind) {
    flat.push_back(duckdb::Vector::Ref(columns[kind]));
  }

  const duckdb::idx_t selected = (kRows + 1) / 2;
  duckdb::SelectionVector reversed{kRows};
  duckdb::SelectionVector every_other{kRows};
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    reversed.set_index(i, kRows - 1 - i);
  }
  for (duckdb::idx_t i = 0; i < selected; ++i) {
    every_other.set_index(i, 2 * i);
  }

  for (size_t width = 1; width <= flat.size(); ++width) {
    const auto keys = std::span<const duckdb::Vector>{flat}.first(width);
    const auto expected = HashAll(keys, kRows);
    if (width == 1) {
      for (duckdb::idx_t i = 0; i < kRows; i += 5) {
        EXPECT_EQ(expected[i], duckdb::VectorOperations::kNullHash);
      }
    }

    std::vector<duckdb::Vector> dictionaries;
    for (const auto& key : keys) {
      dictionaries.emplace_back(key, reversed, kRows);
    }
    const auto sliced = HashAll(dictionaries, kRows);
    for (duckdb::idx_t i = 0; i < kRows; ++i) {
      ASSERT_EQ(sliced[i], expected[kRows - 1 - i]) << width << " " << i;
    }

    duckdb::Vector hashes{duckdb::LogicalType::HASH, kRows};
    const auto* at_rows = duckdb::FlatVector::GetData<duckdb::hash_t>(hashes);
    for (const duckdb::idx_t step : {2, 9}) {
      duckdb::SelectionVector some{kRows};
      duckdb::idx_t count = 0;
      for (duckdb::idx_t row = 0; row < kRows; row += step) {
        some.set_index(count++, row);
      }
      duckdb::VectorOperations::Hash(keys, hashes, some, count);
      for (duckdb::idx_t row = 0; row < kRows; row += step) {
        ASSERT_EQ(at_rows[row], expected[row]) << width << " " << row;
      }
    }

    for (const duckdb::idx_t row :
         {duckdb::idx_t{0}, duckdb::idx_t{1}, duckdb::idx_t{12},
          duckdb::idx_t{64}, duckdb::idx_t{200}, kRows - 1}) {
      std::vector<duckdb::Vector> constants;
      for (const auto& key : keys) {
        constants.emplace_back(key.GetValue(row), duckdb::count_t{kRows});
      }
      duckdb::Vector constant_hashes{duckdb::LogicalType::HASH, kRows};
      duckdb::VectorOperations::Hash(constants, constant_hashes, kRows);
      ASSERT_EQ(constant_hashes.GetVectorType(),
                duckdb::VectorType::CONSTANT_VECTOR);
      EXPECT_EQ(
        duckdb::ConstantVector::GetData<duckdb::hash_t>(constant_hashes)[0],
        expected[row])
        << width << " " << row;
      duckdb::VectorOperations::Hash(constants, constant_hashes, every_other,
                                     selected);
      EXPECT_EQ(
        duckdb::ConstantVector::GetData<duckdb::hash_t>(constant_hashes)[0],
        expected[row])
        << width << " " << row;

      constants.back().Reference(keys.back());
      const auto beside_constants = HashAll(constants, kRows);
      EXPECT_EQ(beside_constants[row], expected[row]) << width << " " << row;
      duckdb::VectorOperations::Hash(constants, hashes, every_other, selected);
      for (duckdb::idx_t i = 0; i < selected; ++i) {
        ASSERT_EQ(at_rows[every_other.get_index(i)],
                  beside_constants[every_other.get_index(i)])
          << width << " " << i;
      }
    }
  }
}

TEST(Hash, ConstantsBesideLongFlatVectors) {
  constexpr duckdb::idx_t kLong = 3 * STANDARD_VECTOR_SIZE + 5;
  const auto constant = duckdb::Value::INTEGER(-7);
  std::vector<duckdb::Vector> columns;
  columns.emplace_back(constant, duckdb::count_t{kLong});
  columns.emplace_back(duckdb::LogicalType::BIGINT, kLong);
  duckdb::FlatVector::SetSize(columns[1], kLong);
  auto* bigints = duckdb::FlatVector::GetDataMutable<int64_t>(columns[1]);
  for (duckdb::idx_t i = 0; i < kLong; ++i) {
    bigints[i] = static_cast<int64_t>(i * i);
  }
  const auto hashes = HashAll(columns, kLong);
  for (duckdb::idx_t i = 0; i < kLong; ++i) {
    ASSERT_EQ(hashes[i], absl::StableHash(int32_t{-7}, bigints[i])) << i;
  }
}

TEST(Hash, NestedEqualWhateverTheVectorShape) {
  const auto one_field =
    duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}});
  duckdb::Vector structs{one_field, kRows};
  duckdb::FlatVector::SetSize(structs, kRows);
  duckdb::StructVector::GetEntries(structs)[0].Reference(
    duckdb::Vector{duckdb::Value::INTEGER(7), duckdb::count_t{kRows}});
  ASSERT_EQ(structs.GetVectorType(), duckdb::VectorType::FLAT_VECTOR);
  const auto expected_struct = HashOne(duckdb::Vector{
    duckdb::Value::STRUCT(one_field, {duckdb::Value::INTEGER(7)}),
    duckdb::count_t{1}});
  for (const auto hash : HashAll({&structs, 1}, kRows)) {
    ASSERT_EQ(hash, expected_struct);
  }

  const auto text = duckdb::LogicalType::VARCHAR;
  const duckdb::Value longer{"a string longer than twelve bytes"};
  for (const std::vector<duckdb::Value>& values : {
         std::vector<duckdb::Value>{
           duckdb::Value::LIST(text, {}),
           duckdb::Value::LIST(text, {duckdb::Value{"a"}, longer}),
           duckdb::Value{duckdb::LogicalType::LIST(text)},
           duckdb::Value::LIST(text, {duckdb::Value{text}}),
         },
         std::vector<duckdb::Value>{
           duckdb::Value::ARRAY(text, {duckdb::Value{"a"}, longer}),
           duckdb::Value{duckdb::LogicalType::ARRAY(text, 2)},
           duckdb::Value::ARRAY(text, {longer, duckdb::Value{text}}),
         },
       }) {
    for (size_t used = 1; used <= values.size(); ++used) {
      duckdb::Vector vector{values[0].type()};
      duckdb::FlatVector::SetSize(vector, used);
      duckdb::SelectionVector reversed{used};
      for (size_t i = 0; i < used; ++i) {
        vector.SetValue(i, values[i]);
        reversed.set_index(i, used - 1 - i);
      }
      const auto flat = HashAll({&vector, 1}, used);
      const duckdb::Vector dictionary{vector, reversed, used};
      const auto sliced = HashAll({&dictionary, 1}, used);
      for (size_t i = 0; i < used; ++i) {
        EXPECT_EQ(flat[i],
                  HashOne(duckdb::Vector{values[i], duckdb::count_t{1}}))
          << used << " " << values[i].ToString();
        EXPECT_EQ(sliced[i], flat[used - 1 - i]) << used << " " << i;

        duckdb::SelectionVector only{1};
        only.set_index(0, i);
        duckdb::Vector hashes{duckdb::LogicalType::HASH};
        duckdb::VectorOperations::Hash(vector, hashes, only, 1);
        EXPECT_EQ(duckdb::FlatVector::GetData<duckdb::hash_t>(hashes)[i],
                  flat[i])
          << used << " " << i;
      }
    }
  }
}

TEST(Hash, ListsHashAlikeHoweverTheyAreStored) {
  using duckdb::LogicalType;
  using duckdb::Value;
  constexpr size_t kInArray = 3;
  const auto text_of = [](size_t list, size_t i) {
    return i % 5 == 4
             ? Value{LogicalType::VARCHAR}
             : Value{absl::StrCat(i % 2 == 0 ? "" : "longer than twelve bytes ",
                                  list, " ", i)};
  };
  const auto texts_of = [&](size_t list, size_t size) {
    std::vector<Value> texts;
    for (size_t i = 0; i < size; ++i) {
      texts.push_back(text_of(list, i));
    }
    return texts;
  };
  const auto texts = LogicalType::LIST(LogicalType::VARCHAR);
  const auto list_of_texts = [&](size_t list) {
    return Value::LIST(LogicalType::VARCHAR, texts_of(list, list % 7 * 3));
  };
  const auto list_of_numbers = [](size_t list) {
    std::vector<Value> numbers;
    for (size_t i = 0; i < list % 7 * 3; ++i) {
      numbers.push_back(i % 5 == 4 ? Value{LogicalType::DOUBLE}
                                   : Value::DOUBLE(i == 0 ? -0.0 : list + i));
    }
    return Value::LIST(LogicalType::DOUBLE, std::move(numbers));
  };
  const auto array_of_texts = [&](size_t list) {
    return Value::ARRAY(LogicalType::VARCHAR, texts_of(list, kInArray));
  };
  const auto list_of_lists = [&](size_t list) {
    return Value::LIST(
      texts, {list_of_texts(list), Value{texts}, list_of_texts(list + 1)});
  };
  const auto expect_equal_among = [&](size_t count, const LogicalType& type,
                                      const auto& value_of) {
    SCOPED_TRACE(absl::StrCat(count, " of ", type.ToString()));
    duckdb::Vector lists{type, count};
    duckdb::FlatVector::SetSize(lists, count);
    for (size_t i = 0; i < count; ++i) {
      lists.SetValue(i, i % 9 == 8 ? Value{type} : value_of(i));
    }
    duckdb::SelectionVector shuffled{kRows};
    std::vector<duckdb::Vector> flat;
    duckdb::FlatVector::SetSize(flat.emplace_back(type, kRows), kRows);
    for (duckdb::idx_t i = 0; i < kRows; ++i) {
      shuffled.set_index(i, i * 7919 % count);
      flat[0].SetValue(i, lists.GetValue(shuffled.get_index(i)));
    }
    std::vector<duckdb::Vector> dictionary;
    dictionary.emplace_back(type, nullptr, 0);
    dictionary[0].Dictionary(
      std::make_shared<duckdb::DictionaryEntry>(duckdb::Vector::Ref(lists)),
      shuffled, kRows);
    ASSERT_EQ(dictionary[0].GetVectorType(),
              duckdb::VectorType::DICTIONARY_VECTOR);
    const auto expected = HashAll(flat, kRows);
    EXPECT_EQ(HashAll(dictionary, kRows), expected);

    duckdb::SelectionVector every_third{kRows / 3};
    for (duckdb::idx_t i = 0; i < kRows / 3; ++i) {
      every_third.set_index(i, 3 * i + 1);
    }
    duckdb::Vector hashes{LogicalType::HASH, kRows};
    duckdb::VectorOperations::Hash(dictionary[0], hashes, every_third,
                                   kRows / 3);
    for (duckdb::idx_t i = 0; i < kRows / 3; ++i) {
      ASSERT_EQ(duckdb::FlatVector::GetData<duckdb::hash_t>(hashes)[3 * i + 1],
                expected[3 * i + 1])
        << i;
    }

    std::vector<duckdb::Vector> flattened;
    flattened.push_back(duckdb::Vector::Ref(dictionary[0]));
    flattened[0].Flatten();
    EXPECT_EQ(HashAll(flattened, kRows), expected);

    Rows rows;
    for (auto* columns : {&dictionary, &flat, &flattened}) {
      columns->push_back(duckdb::Vector::Ref(rows.Columns()[0]));
    }
    const auto expected_rows = HashAll(flat, kRows);
    EXPECT_EQ(HashAll(dictionary, kRows), expected_rows);
    EXPECT_EQ(HashAll(flattened, kRows), expected_rows);
  };
  const auto expect_equal = [&](const LogicalType& type, const auto& value_of) {
    for (const size_t count : {size_t{40}, size_t{kRows}}) {
      expect_equal_among(count, type, value_of);
    }
  };
  expect_equal(texts, list_of_texts);
  expect_equal(LogicalType::LIST(LogicalType::DOUBLE), list_of_numbers);
  expect_equal(LogicalType::ARRAY(LogicalType::VARCHAR, kInArray),
               array_of_texts);
  expect_equal(LogicalType::LIST(texts), list_of_lists);
  for (const auto& element :
       {LogicalType{LogicalType::BIGINT}, LogicalType{LogicalType::INTEGER},
        LogicalType{LogicalType::DOUBLE}, LogicalType{LogicalType::HUGEINT},
        LogicalType{LogicalType::VARCHAR}}) {
    for (const size_t size : {1, 2}) {
      const auto empty_or_full = [&](size_t list) {
        std::vector<Value> values;
        for (size_t i = 0; i < (list % 4 == 1 ? 0 : size); ++i) {
          values.push_back(
            list % 5 == 3 && i == 0
              ? Value{element}
              : Value{absl::StrCat(list * 1000003 + i)}.DefaultCastAs(element));
        }
        return Value::LIST(element, std::move(values));
      };
      expect_equal(LogicalType::LIST(element), empty_or_full);
    }
    const auto one_value = [&](size_t list) {
      return Value::ARRAY(element,
                          {Value{absl::StrCat(list)}.DefaultCastAs(element)});
    };
    expect_equal(LogicalType::ARRAY(element, 1), one_value);
  }
}

TEST(Hash, RepeatedTextsHashLikeOnesThatAreNot) {
  duckdb::Vector texts{duckdb::LogicalType::VARCHAR, kRows};
  duckdb::FlatVector::SetSize(texts, kRows);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    texts.SetValue(i, i % 7 == 3
                        ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                        : duckdb::Value{absl::StrCat(
                            i % 2 == 0 ? "" : "longer than twelve bytes ", i)});
  }
  constexpr auto kShapes =
    std::to_array<std::pair<duckdb::idx_t, duckdb::idx_t>>(
      {{kRows, kRows}, {300, kRows}, {256, 257}});
  for (const auto& [in_runs, count] : kShapes) {
    duckdb::SelectionVector rows{count};
    duckdb::Vector flat{duckdb::LogicalType::VARCHAR, count};
    duckdb::FlatVector::SetSize(flat, count);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      rows.set_index(i, i < in_runs ? i / 5 : kRows - count + i);
      flat.SetValue(i, texts.GetValue(rows.get_index(i)));
    }
    const duckdb::Vector repeated{texts, rows, count};
    ASSERT_EQ(repeated.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
    ASSERT_FALSE(duckdb::DictionaryVector::CanCacheHashes(repeated));
    EXPECT_EQ(HashAll({&repeated, 1}, count), HashAll({&flat, 1}, count));
  }
}

TEST(Hash, StructsHashAlikeInEveryNumberOfRows) {
  constexpr duckdb::idx_t kMost = 2048;
  const auto text = duckdb::LogicalType::VARCHAR;
  duckdb::Vector texts{text, kRows};
  duckdb::FlatVector::SetSize(texts, kRows);
  for (duckdb::idx_t i = 0; i < kRows; ++i) {
    texts.SetValue(i,
                   duckdb::Value{absl::StrCat("longer than twelve bytes ", i)});
  }
  const auto empty =
    duckdb::Value::STRUCT(duckdb::child_list_t<duckdb::Value>{});
  const auto type = duckdb::LogicalType::STRUCT(
    {{"a", text}, {"b", text}, {"c", text}, {"d", empty.type()}});
  const auto hash_rows = [&](duckdb::idx_t count) {
    duckdb::SelectionVector rows{count};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      rows.set_index(i, i * 7919 % kRows);
    }
    duckdb::Vector structs{type, count};
    duckdb::FlatVector::SetSize(structs, count);
    auto& fields = duckdb::StructVector::GetEntries(structs);
    for (size_t field = 0; field < 3; ++field) {
      fields[field].Reference(duckdb::Vector{texts, rows, count});
    }
    fields[3].Reference(duckdb::Vector{empty, duckdb::count_t{count}});
    return HashAll({&structs, 1}, count);
  };
  const auto expected = hash_rows(kMost);
  for (duckdb::idx_t count = 8; count < kMost; count += 8) {
    ASSERT_TRUE(
      absl::c_equal(hash_rows(count), std::span{expected}.first(count)))
      << count;
  }
}

TEST(Hash, NestedValuesKeepEmptyAndNullApart) {
  const auto list = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto empty = HashOne(duckdb::Vector{
    duckdb::Value::LIST(duckdb::LogicalType::INTEGER, {}), duckdb::count_t{1}});
  const auto null =
    HashOne(duckdb::Vector{duckdb::Value{list}, duckdb::count_t{1}});
  const auto one =
    HashOne(duckdb::Vector{duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                                               {duckdb::Value::INTEGER(1)}),
                           duckdb::count_t{1}});
  const auto two = HashOne(duckdb::Vector{
    duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                        {duckdb::Value::INTEGER(1), duckdb::Value::INTEGER(2)}),
    duckdb::count_t{1}});
  const auto swapped = HashOne(duckdb::Vector{
    duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                        {duckdb::Value::INTEGER(2), duckdb::Value::INTEGER(1)}),
    duckdb::count_t{1}});
  EXPECT_EQ(null, duckdb::VectorOperations::kNullHash);
  EXPECT_NE(empty, null);
  EXPECT_NE(empty, one);
  EXPECT_NE(one, two);
  EXPECT_NE(two, swapped);
}

TEST(Hash, ValuesHashLikeValueMapsCompare) {
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<duckdb::Value> values = {
    duckdb::Value::DOUBLE(0.0),
    duckdb::Value::DOUBLE(-0.0),
    duckdb::Value::DOUBLE(nan),
    duckdb::Value::DOUBLE(-nan),
    duckdb::Value::INTEGER(1),
    duckdb::Value::BIGINT(1),
    duckdb::Value{duckdb::LogicalType::INTEGER},
    duckdb::Value{duckdb::LogicalType::BIGINT},
    duckdb::Value{"abc"},
    duckdb::Value{"abcdefghijklmnopq"},
    duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                        {duckdb::Value::INTEGER(1)}),
    duckdb::Value::LIST(duckdb::LogicalType::BIGINT,
                        {duckdb::Value::BIGINT(1)}),
  };
  for (const int32_t number : {5, 6}) {
    const auto integer = duckdb::Value::INTEGER(number);
    for (const auto& type :
         {duckdb::LogicalType::TINYINT, duckdb::LogicalType::SMALLINT,
          duckdb::LogicalType::UTINYINT, duckdb::LogicalType::USMALLINT,
          duckdb::LogicalType::UINTEGER, duckdb::LogicalType::UBIGINT,
          duckdb::LogicalType::HUGEINT, duckdb::LogicalType::UHUGEINT,
          duckdb::LogicalType::FLOAT}) {
      values.push_back(integer.DefaultCastAs(type));
    }
    values.push_back(duckdb::Value::BOOLEAN(number == 5));
    values.push_back(duckdb::Value::INTERVAL(number, 0, 0));
    values.push_back(duckdb::Value::STRUCT({{"a", integer}}));
    values.push_back(
      duckdb::Value::ARRAY(duckdb::LogicalType::INTEGER, {integer}));
  }
  const auto one = duckdb::Value::INTEGER(1);
  const auto two = duckdb::Value::INTEGER(2);
  for (const auto& value : {one, duckdb::Value::BIGINT(1), duckdb::Value{"1"},
                            duckdb::Value::STRUCT({{"a", one}, {"b", two}}),
                            duckdb::Value::STRUCT({{"b", two}, {"a", one}})}) {
    const auto variant = value.DefaultCastAs(duckdb::LogicalType::VARIANT());
    values.push_back(variant);
    values.push_back(duckdb::Value::STRUCT({{"x", variant}}));
    values.push_back(
      duckdb::Value::LIST(duckdb::LogicalType::VARIANT(), {variant}));
  }
  const duckdb::ValueEquality equal;
  for (const auto& a : values) {
    for (const auto& b : values) {
      EXPECT_EQ(absl::StableHash(a) == absl::StableHash(b), equal(a, b))
        << a.ToString() << " " << b.ToString();
    }
  }
  const duckdb::value_set_t set{values.begin(), values.end()};
  EXPECT_EQ(set.size(), values.size() - 8);
}

TEST(Hash, TypesHashLikeTheyCompare) {
  duckdb::Vector labels{duckdb::LogicalType::VARCHAR, 2};
  duckdb::FlatVector::SetSize(labels, 2);
  labels.SetValue(0, duckdb::Value{"x"});
  labels.SetValue(1, duckdb::Value{"y"});
  const std::vector<duckdb::LogicalType> types = {
    duckdb::LogicalType::INTEGER,
    duckdb::LogicalType::BIGINT,
    duckdb::LogicalType{duckdb::LogicalTypeId::INTEGER}.WithOid(
      sdb::catalog::kFirstStoredOid, "custom"),
    duckdb::LogicalType{duckdb::LogicalTypeId::INTEGER}.WithOid(
      sdb::catalog::kFirstStoredOid + 1, "custom"),
    duckdb::LogicalType::DECIMAL(18, 3),
    duckdb::LogicalType::DECIMAL(18, 4),
    duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
    duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT),
    duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}}),
    duckdb::LogicalType::STRUCT({{"b", duckdb::LogicalType::INTEGER}}),
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::INTEGER, 2),
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::INTEGER, 3),
    duckdb::LogicalType::ENUM(labels, 1),
    duckdb::LogicalType::ENUM(labels, 2),
    duckdb::LogicalType::ANY_PARAMS(duckdb::LogicalType::INTEGER, 1),
    duckdb::LogicalType::ANY_PARAMS(duckdb::LogicalType::INTEGER, 2),
    duckdb::LogicalType::TEMPLATE("T"),
    duckdb::LogicalType::TEMPLATE("U"),
  };
  for (size_t i = 0; i < types.size(); ++i) {
    for (size_t j = 0; j < types.size(); ++j) {
      EXPECT_EQ(types[i] == types[j], i == j)
        << types[i].ToString() << " " << types[j].ToString();
      EXPECT_EQ(absl::HashOf(types[i]) == absl::HashOf(types[j]), i == j)
        << types[i].ToString() << " " << types[j].ToString();
    }
    const auto copy = types[i].Copy();
    ASSERT_TRUE(copy == types[i]);
    EXPECT_EQ(absl::HashOf(copy), absl::HashOf(types[i])) << copy.ToString();
  }
  const irs::containers::FlatHashSet<duckdb::LogicalType> set{types.begin(),
                                                              types.end()};
  EXPECT_EQ(set.size(), types.size());

  const duckdb::LogicalType text{duckdb::LogicalType::VARCHAR};
  const auto collated = duckdb::LogicalType::VARCHAR_COLLATION("nocase");
  ASSERT_TRUE(text == collated);
  EXPECT_EQ(absl::HashOf(text), absl::HashOf(collated));
}

TEST(Hash, NumbersWithTheSameHashAreEqual) {
  const auto check = []<typename T>(const duckdb::LogicalType& type) {
    SCOPED_TRACE(type.ToString());
    ASSERT_TRUE(duckdb::VectorOperations::HashIdentifies(type.InternalType()));
    const auto values = EdgesAndRandom<T>();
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

TEST(Hash, UnhashGivesBackTheNumbers) {
  using Type = duckdb::LogicalType;
  const auto check = []<typename T>(const Type& type) {
    SCOPED_TRACE(type.ToString());
    ASSERT_TRUE(duckdb::VectorOperations::HashGivesValue(type.InternalType()));
    const auto values = EdgesAndRandom<T>();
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

TEST(Hash, AHashGivesBackOnlyValuesItKeepsWhole) {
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

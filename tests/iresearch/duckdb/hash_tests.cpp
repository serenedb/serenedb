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

#include <absl/hash/hash.h>
#include <absl/hash/stable_hash.h>

#include <array>
#include <cstdint>
#include <iresearch/common/string_map_set.hpp>
#include <iresearch/common/types/hash.hpp>
#include <iresearch/common/types/interval.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/sql_value_map.hpp>
#include <iresearch/common/types/type_map.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/value_map.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"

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
  Rows() {
    _columns.reserve(2 * kKinds);
    for (const auto& type :
         {duckdb::LogicalType::USMALLINT, duckdb::LogicalType::BLOB,
          duckdb::LogicalType::UINTEGER, duckdb::LogicalType::UHUGEINT,
          duckdb::LogicalType::DOUBLE, duckdb::LogicalType::UBIGINT}) {
      duckdb::FlatVector::SetSize(_columns.emplace_back(type, kRows), kRows);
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

  uint64_t Word(size_t column, duckdb::idx_t row) {
    switch (column % kKinds) {
      case 0:
        return duckdb::WordOf(U16()[row]);
      case 1:
        return duckdb::Hash(Strings()[row]);
      case 2:
        return duckdb::WordOf(U32()[row]);
      case 3:
        return duckdb::Hash(U128()[row]);
      case 4:
        return duckdb::WordOf(F64()[row]);
      default:
        return duckdb::WordOf(U64()[row]);
    }
  }

  duckdb::hash_t Single(size_t column, duckdb::idx_t row) {
    const auto kind = column % kKinds;
    return kind == 1 || kind == 3 ? Word(column, row)
                                  : absl::stable_hash::HashWord(Word(column, row));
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

  std::vector<duckdb::Vector> _columns;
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

}  // namespace

TEST(Hash, StringsArePinned) {
  EXPECT_EQ(duckdb::Hash(static_cast<const char*>(nullptr), 0),
            duckdb::Hash(duckdb::string_t{kBytes.data(), 0}));
  uint64_t digest = 0;
  for (uint32_t size = 0; size <= kLongest; ++size) {
    for (uint32_t at = 0; at < 64; at += 7) {
      const char* data = kBytes.data() + at;
      const auto hash = duckdb::Hash(duckdb::string_t{data, size});
      ASSERT_EQ(hash, duckdb::Hash(data, size)) << size << " " << at;
      ASSERT_EQ(hash, duckdb::Hash(std::string_view{data, size}))
        << size << " " << at;
      digest = digest * 31 + hash;
    }
  }
  EXPECT_EQ(digest, 0xcabb6b846e602f97ULL);
}

TEST(Hash, RowsArePinnedAndMatchTheScalarDefinition) {
  Rows rows;
  const auto columns = rows.Columns();
  uint64_t digest = 0;
  for (size_t first = 0; first < columns.size(); ++first) {
    for (size_t count = 1; first + count <= columns.size(); ++count) {
      const auto hashes = HashAll(columns.subspan(first, count), kRows);
      for (duckdb::idx_t row = 0; row < kRows; ++row) {
        const auto expected =
          count == 1 ? rows.Single(first, row)
                     : absl::stable_hash::HashWords(count, [&](size_t c) {
                         return rows.Word(first + c, row);
                       });
        ASSERT_EQ(hashes[row], expected)
          << "first " << first << " count " << count << " row " << row;
        digest = digest * 31 + hashes[row];
      }
    }
  }
  EXPECT_EQ(digest, 0x99763a76e73a78eaULL);
}

TEST(Hash, EqualWhateverTheVectorShape) {
  Rows rows;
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
        EXPECT_EQ(expected[i], duckdb::kNullHash);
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
    duckdb::VectorOperations::Hash(keys, hashes, every_other, selected);
    const auto* at_rows = duckdb::FlatVector::GetData<duckdb::hash_t>(hashes);
    for (duckdb::idx_t i = 0; i < selected; ++i) {
      ASSERT_EQ(at_rows[every_other.get_index(i)],
                expected[every_other.get_index(i)])
        << width << " " << i;
    }

    for (const duckdb::idx_t row : {duckdb::idx_t{0}, duckdb::idx_t{1},
                                    duckdb::idx_t{12}, kRows - 1}) {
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

      constants.back().Reference(keys.back());
      EXPECT_EQ(HashAll(constants, kRows)[row], expected[row])
        << width << " " << row;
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
    const std::array<uint64_t, 2> words{duckdb::WordOf(int32_t{-7}),
                                        duckdb::WordOf(bigints[i])};
    ASSERT_EQ(hashes[i], absl::stable_hash::HashWords(
                           words.size(), [&](size_t c) { return words[c]; }))
      << i;
  }
}

TEST(Hash, NestedEqualWhateverTheVectorShape) {
  const auto one_field = duckdb::LogicalType::STRUCT(
    {{"a", duckdb::LogicalType::INTEGER}});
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
        EXPECT_EQ(
          duckdb::FlatVector::GetData<duckdb::hash_t>(hashes)[i], flat[i])
          << used << " " << i;
      }
    }
  }
}

TEST(Hash, NestedValuesKeepEmptyAndNullApart) {
  const auto list = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto empty = HashOne(duckdb::Vector{
    duckdb::Value::LIST(duckdb::LogicalType::INTEGER, {}), duckdb::count_t{1}});
  const auto null =
    HashOne(duckdb::Vector{duckdb::Value{list}, duckdb::count_t{1}});
  const auto one = HashOne(duckdb::Vector{
    duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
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
  EXPECT_EQ(null, duckdb::kNullHash);
  EXPECT_NE(empty, null);
  EXPECT_NE(empty, one);
  EXPECT_NE(one, two);
  EXPECT_NE(two, swapped);
}

TEST(Hash, TableHashersFollowTheirEquality) {
  const auto alike = []<typename T>(const T& a, const T& b) {
    ASSERT_TRUE(duckdb::SQLValueEquality<T>{}(a, b));
    EXPECT_EQ(duckdb::SQLValueHashFunction<T>{}(a),
              duckdb::SQLValueHashFunction<T>{}(b));
  };
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  alike(0.0, -0.0);
  alike(nan, -nan);
  alike(0.0F, -0.0F);
  alike(static_cast<float>(nan), -static_cast<float>(nan));
  alike(duckdb::interval_t{1, 0, 0}, duckdb::interval_t{0, 30, 0});
  alike(duckdb::interval_t{0, 1, 0},
        duckdb::interval_t{0, 0, duckdb::Interval::MICROS_PER_DAY});
  for (const std::string_view text :
       {"", "short", "twelve bytes", "a string longer than twelve bytes"}) {
    const std::string first{text};
    const std::string second{text};
    const duckdb::string_t a{first};
    const duckdb::string_t b{second};
    alike(a, b);
    EXPECT_EQ(duckdb::StringHash{}(a), duckdb::StringHash{}(b)) << text;
  }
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
  const duckdb::ValueEquality equal;
  for (const auto& a : values) {
    for (const auto& b : values) {
      EXPECT_EQ(absl::HashOf(a) == absl::HashOf(b), equal(a, b))
        << a.ToString() << " " << b.ToString();
    }
  }
  const duckdb::value_set_t set{values.begin(), values.end()};
  EXPECT_EQ(set.size(), values.size() - 2);
}

TEST(Hash, TypesHashLikeTheyCompare) {
  duckdb::Vector labels{duckdb::LogicalType::VARCHAR, 2};
  duckdb::FlatVector::SetSize(labels, 2);
  labels.SetValue(0, duckdb::Value{"x"});
  labels.SetValue(1, duckdb::Value{"y"});
  const std::vector<duckdb::LogicalType> types = {
    duckdb::LogicalType::INTEGER,
    duckdb::LogicalType::BIGINT,
    duckdb::LogicalType{duckdb::LogicalTypeId::INTEGER}.WithAlias("custom"),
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
  const duckdb::type_set_t set{types.begin(), types.end()};
  EXPECT_EQ(set.size(), types.size());

  const auto lower = duckdb::LogicalType::STRUCT(
    {{"name", duckdb::LogicalType::INTEGER}});
  const auto upper = duckdb::LogicalType::STRUCT(
    {{"NAME", duckdb::LogicalType::INTEGER}});
  ASSERT_TRUE(lower == upper);
  EXPECT_EQ(absl::HashOf(lower), absl::HashOf(upper));
}

TEST(Hash, ParsedExpressionsHashLikeTheyCompare) {
  auto parser = duckdb::Parser::GetBuiltinParser();
  const auto parse = [&](std::string_view text) {
    auto list = parser.ParseExpressionList(text);
    EXPECT_EQ(list.size(), 1) << text;
    return std::move(list[0]);
  };
  const auto plus = parse("a + b");
  const auto upper = parse("A + B");
  const auto swapped = parse("b + a");
  ASSERT_TRUE(plus->Equals(*upper));
  EXPECT_EQ(plus->Hash(), upper->Hash());
  ASSERT_FALSE(plus->Equals(*swapped));
  EXPECT_NE(plus->Hash(), swapped->Hash());

  const auto replace = parse("* REPLACE (1 AS x, 2 AS y, 3 AS z)");
  const auto reordered = parse("* REPLACE (3 AS z, 1 AS x, 2 AS y)");
  ASSERT_TRUE(replace->Equals(*reordered));
  EXPECT_EQ(replace->Hash(), reordered->Hash());
}

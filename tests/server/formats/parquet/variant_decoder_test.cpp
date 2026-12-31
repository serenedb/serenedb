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

#include <string>

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/formats/parquet/variant_decoder.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::string_t;
using duckdb::VariantChildren;
using duckdb::VariantMetadata;

std::string Bytes(std::initializer_list<int> bytes) {
  return {bytes.begin(), bytes.end()};
}

const uint8_t* Data(const std::string& bytes) {
  return reinterpret_cast<const uint8_t*>(bytes.data());
}

TEST(variant_decoder_test, keys_of_the_dictionary) {
  const auto bytes = Bytes({1, 3, 0, 2, 2, 5}) + "ab" + "cde" + "value";
  const string_t blob(bytes);
  const VariantMetadata metadata(blob);
  ASSERT_EQ(3, metadata.KeyCount());
  ASSERT_EQ("ab", metadata.Key(0));
  ASSERT_EQ("", metadata.Key(1));
  ASSERT_EQ("cde", metadata.Key(2));
  ASSERT_THROW(metadata.Key(3), irs::BadCopyFileFormat);
  ASSERT_EQ(bytes.size() - 5, metadata.TotalSize());
}

TEST(variant_decoder_test, wide_offsets) {
  for (int size = 1; size <= 4; ++size) {
    std::string bytes = Bytes({1 | (size - 1) << 6});
    for (const int number : {2, 0, 1, 3}) {
      bytes += Bytes({number}) + std::string(size - 1, 0);
    }
    bytes += "abc";
    const string_t blob(bytes);
    const VariantMetadata metadata(blob);
    ASSERT_EQ("a", metadata.Key(0));
    ASSERT_EQ("bc", metadata.Key(1));
    ASSERT_EQ(bytes.size(), metadata.TotalSize());
  }
}

TEST(variant_decoder_test, damaged_dictionaries) {
  for (const auto& bytes :
       {std::string{}, Bytes({2, 0, 0}), Bytes({1}), Bytes({1, 1, 0}),
        Bytes({1, 1, 1, 0, 'a'}), Bytes({1, 1, 0, 2, 'a'})}) {
    const string_t blob(bytes);
    ASSERT_ANY_THROW(VariantMetadata{blob}) << bytes.size();
  }
}

TEST(variant_decoder_test, children_of_objects_and_arrays) {
  const auto object = Bytes({2, 2, 7, 4, 0, 1, 3, 0, 12, 5});
  const VariantChildren fields(Data(object), Data(object) + object.size());
  ASSERT_EQ(2, fields.Count());
  ASSERT_EQ(7, fields.KeyId(0));
  ASSERT_EQ(4, fields.KeyId(1));
  ASSERT_EQ(Data(object) + 7, fields.Child(0));
  ASSERT_EQ(Data(object) + 8, fields.Child(1));

  const auto array = Bytes({3 | 4 << 2, 1, 0, 0, 0, 0, 1, 0});
  const VariantChildren items(Data(array), Data(array) + array.size());
  ASSERT_EQ(1, items.Count());
  ASSERT_EQ(Data(array) + 7, items.Child(0));
  ASSERT_THROW(VariantChildren(Data(array), Data(array) + 6),
               irs::BadCopyFileFormat);
  ASSERT_THROW(VariantChildren(Data(array), Data(array) + 7).Child(0),
               irs::BadCopyFileFormat);
}

}  // namespace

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

#include <cstdint>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/string/char_traits_u8.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::CharTraitsU8;
using duckdb::string_t;
using duckdb::StringVector;

TEST(StringViewTest, ByteOrderingAndEndOfFile) {
  constexpr uint8_t kBytes[] = {0, 0x7f, 0x80, 0xff};
  EXPECT_TRUE(CharTraitsU8::lt(0x7f, 0x80));
  EXPECT_FALSE(CharTraitsU8::lt(0x80, 0x7f));
  EXPECT_TRUE(CharTraitsU8::eq(0xff, 0xff));
  EXPECT_FALSE(CharTraitsU8::eq(0x7f, 0x80));
  EXPECT_EQ(CharTraitsU8::find(kBytes, 4, 0x80), kBytes + 2);
  EXPECT_FALSE(CharTraitsU8::find(kBytes, 2, 0x80));
  EXPECT_FALSE(CharTraitsU8::find(nullptr, 0, 0x80));

  uint8_t out[4];
  EXPECT_EQ(CharTraitsU8::copy(out, kBytes, 4), out);
  EXPECT_EQ(CharTraitsU8::compare(out, kBytes, 4), 0);
  EXPECT_EQ(CharTraitsU8::move(out + 1, out, 3), out + 1);
  EXPECT_EQ(CharTraitsU8::assign(out, 1, 0xff), out);
  constexpr uint8_t kMoved[] = {0xff, 0, 0x7f, 0x80};
  EXPECT_EQ(CharTraitsU8::compare(out, kMoved, 4), 0);
  uint8_t byte = 0;
  CharTraitsU8::assign(byte, 0x80);
  EXPECT_EQ(byte, 0x80);
  EXPECT_FALSE(CharTraitsU8::copy(nullptr, nullptr, 0));
  EXPECT_FALSE(CharTraitsU8::move(nullptr, nullptr, 0));
  EXPECT_FALSE(CharTraitsU8::assign(nullptr, 0, 0xff));

  constexpr auto kEof = CharTraitsU8::eof();
  for (const auto raw : kBytes) {
    const auto value = CharTraitsU8::to_int_type(raw);
    EXPECT_EQ(CharTraitsU8::to_char_type(value), raw);
    EXPECT_FALSE(CharTraitsU8::eq_int_type(value, kEof));
    EXPECT_TRUE(CharTraitsU8::eq_int_type(CharTraitsU8::not_eof(value), value));
  }
  EXPECT_FALSE(CharTraitsU8::eq_int_type(CharTraitsU8::not_eof(kEof), kEof));
}

TEST(StringViewTest, CharacterAndByteViewsReferToTheStoredBytes) {
  for (const std::string_view text :
       {"", "inlined", "longer than the twelve inlined bytes"}) {
    const string_t value{text};
    EXPECT_EQ(value.AsView(), text);
    EXPECT_EQ(value.AsView().data(), value.GetData());
    const std::basic_string_view<uint8_t, CharTraitsU8> bytes{
      duckdb::const_data_ptr_cast(text.data()), text.size()};
    EXPECT_EQ(value.AsBytesView(), bytes);
    EXPECT_EQ(value.AsBytesView().data(),
              duckdb::const_data_ptr_cast(value.GetData()));
  }
}

TEST(StringViewTest, RejectsOversizedStringsBeforeNarrowingTheLength) {
  // A lazy mapping keeps the oversized view valid without filling four GiB.
  constexpr auto kSize = string_t::MAX_STRING_SIZE + 1;
  tests::GuardedMemory memory{kSize};
  auto* data = memory.First<char>();
  *data = 'x';
  const std::string_view oversized{data, kSize};
  duckdb::Vector vector{duckdb::LogicalType::VARCHAR};
  EXPECT_THROW(StringVector::AddString(vector, data, kSize),
               irs::ProgramLimitExceeded);
  EXPECT_THROW(StringVector::AddStringOrBlob(vector, data, kSize),
               irs::ProgramLimitExceeded);
  EXPECT_THROW(StringVector::AddString(vector, oversized),
               irs::ProgramLimitExceeded);
  EXPECT_THROW(string_t::Safe(oversized), irs::ProgramLimitExceeded);
  EXPECT_EQ(StringVector::AddString(vector, data, 1).GetString(), "x");
  EXPECT_EQ(string_t::Safe({data, 1}).GetString(), "x");
}

}  // namespace

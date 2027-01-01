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
#include <cstring>

#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(Utf8VectorTest, AcceptsCompleteSequencesAndRejectsMalformedInput) {
  duckdb::Vector vector{duckdb::LogicalType::VARCHAR};
  for (const auto* bytes : {"a", "\xc3\xb1", "\xe2\x82\xa1", "\xf0\x9f\xa6\x86",
                            "\xf0\x90\x8c\xbc"}) {
    const duckdb::Value value{bytes};
    ASSERT_NO_THROW(vector.SetValue(0, value));
    EXPECT_EQ(vector.GetValue(0), value);
  }

  for (const auto* bytes :
       {"\xc3\x28", "\xa0\xa1", "\xe2\x28\xa1", "\xe2\x82\x28",
        "\xf0\x28\x8c\xbc", "\xf0\x90\x28\xbc", "\xf0\x28\x8c\x28",
        "\xf0\x90\x8c\x28", "\xf8\xa1\xa1\xa1\xa1",
        "\xfc\xa1\xa1\xa1\xa1\xa1"}) {
    EXPECT_THROW(vector.SetValue(0, duckdb::Value{bytes}),
                 irs::CharacterNotInRepertoire);
  }
}

TEST(Utf8VectorTest, NegativeSubstringOffsetWithOnlyContinuationBytes) {
  constexpr uint32_t kSize = 20;
  // The byte after the input must be inaccessible even without a sanitizer.
  tests::GuardedMemory memory{kSize};
  auto* bytes = memory.Last<char>(kSize);
  std::memset(bytes, 0x80, kSize);
  duckdb::Vector result{duckdb::LogicalType::VARCHAR};
  const duckdb::string_t input{bytes, kSize};
  EXPECT_EQ(duckdb::SubstringUnicode(result, input, -1, 5).GetSize(), 0);
}

}  // namespace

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
#include <cstring>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/segment/case.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::analysis::casing::CaseConvertUtf8;
using irs::analysis::casing::CaseConvertUtf8Bound;

constexpr uint32_t kSize = 20;

TEST(Utf8BoundaryTest, TruncatedMultibyteCharacterAtTheEndOfAHeapString) {
  tests::GuardedMemory memory{kSize};
  auto* bytes = memory.Last<char>(kSize);
  std::memset(bytes, 'A', kSize - 1);
  for (const char lead : {'\xc2', '\xe0', '\xf0'}) {
    SCOPED_TRACE(lead);
    bytes[kSize - 1] = lead;
    int32_t codepoint;
    EXPECT_THROW(duckdb::DecodeCodepoint(bytes + kSize - 1, 1, codepoint),
                 duckdb::InternalException);
    const duckdb::string_t input{bytes, kSize};
    EXPECT_THROW((void)duckdb::Value{input}, duckdb::InvalidInputException);

    // SereneDB rejects malformed text at the value boundary. Its lower-level
    // case and grapheme routines preserve an invalid byte as a single unit.
    std::array<irs::byte_type, CaseConvertUtf8Bound(kSize)> output;
    ASSERT_EQ(CaseConvertUtf8<true>(input.AsView(), output.data()), kSize);
    EXPECT_EQ(
      std::string_view(reinterpret_cast<const char*>(output.data()), kSize - 1),
      "aaaaaaaaaaaaaaaaaaa");
    EXPECT_EQ(output[kSize - 1], static_cast<irs::byte_type>(lead));
    EXPECT_EQ((duckdb::GraphemeCount<duckdb::string_t, uint32_t>(input)),
              kSize);
  }
}

TEST(Utf8BoundaryTest, CompleteMultibyteCharacterAtTheEndOfAHeapString) {
  tests::GuardedMemory memory{kSize};
  auto* bytes = memory.Last<char>(kSize);
  std::memset(bytes, 'A', kSize - 2);
  bytes[kSize - 2] = '\xc3';
  bytes[kSize - 1] = '\x84';
  const duckdb::string_t input{bytes, kSize};
  std::array<irs::byte_type, CaseConvertUtf8Bound(kSize)> output;
  ASSERT_EQ(CaseConvertUtf8<true>(input.AsView(), output.data()), kSize);
  EXPECT_EQ(
    std::string_view(reinterpret_cast<const char*>(output.data()), kSize),
    "aaaaaaaaaaaaaaaaaa\xc3\xa4");
  EXPECT_EQ((duckdb::GraphemeCount<duckdb::string_t, uint32_t>(input)),
            kSize - 1);
}

}  // namespace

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

#include <string>
#include <vector>

#include "iresearch/utils/icu/collation/collator.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace {

using duckdb::collation::CollationBuffer;
using duckdb::collation::Collator;

std::string ToUtf8(uint32_t c) {
  irs::byte_type encoded[irs::utf8_utils::kMaxCharSize];
  const auto size = irs::utf8_utils::FromChar32(c, encoded);
  return {reinterpret_cast<const char*>(encoded), size};
}

std::vector<uint8_t> KeyOf(const Collator& collator, const std::string& text) {
  CollationBuffer buffer;
  const auto key = collator.GetSortKey(text, buffer);
  return {key.begin(), key.end()};
}

}  // namespace

TEST(CollatorTest, IgnorableCharacterKeepsTheKey) {
  std::vector<std::string> letters;
  for (uint32_t c = 'a'; c <= 'z'; ++c) {
    letters.push_back(ToUtf8(c));
  }
  for (const uint32_t c :
       {0x20, 0x2D, 0x39, 0x41, 0x48, 0x4E, 0x53, 0x5A, 0xE4, 0xE9, 0xF1, 0xDF,
        0x131, 0x159, 0x3B1, 0x438, 0x439, 0x451, 0x53F}) {
    letters.push_back(ToUtf8(c));
  }
  for (const auto& name : Collator::GetCollations()) {
    SCOPED_TRACE(name);
    const auto& collator = Collator::Get(name);
    for (const auto& first : letters) {
      for (const auto& second : letters) {
        const auto text = first + second + first;
        ASSERT_EQ(KeyOf(collator, text), KeyOf(collator, text + '\0')) << text;
      }
    }
  }
}

TEST(CollatorTest, LongRunsOfCommonWeights) {
  const auto& collator = Collator::Get("en");
  for (const size_t size : {31, 32, 33, 34, 63, 64, 65, 97, 98, 99, 1000}) {
    SCOPED_TRACE(size);
    const std::string text(size, 'a');
    for (const auto& tail : {"", "A", "\xC3\xA9"}) {
      ASSERT_EQ(KeyOf(collator, text + tail),
                KeyOf(collator, text + tail + '\0'));
    }
    ASSERT_LT(KeyOf(collator, text.substr(1)), KeyOf(collator, text));
    ASSERT_LT(KeyOf(collator, text), KeyOf(collator, text.substr(1) + 'A'));
  }
}

TEST(CollatorTest, OneCollatorForACollation) {
  ASSERT_EQ(&Collator::Get("de"), &Collator::Get("DE"));
  ASSERT_NE(&Collator::Get("de"), &Collator::Get("sv"));
  ASSERT_EQ(&Collator::Get("no such collation"), &Collator::Get("other"));
}

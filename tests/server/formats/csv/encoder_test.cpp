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

#include <array>
#include <bitset>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <random>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(CsvEncoderTest, FindsSpecialBytesAtEveryPosition) {
  constexpr std::string_view kSpecials = ",\"\n\r";
  duckdb::ByteSet specials;
  for (const auto c : kSpecials) {
    specials.Add(c);
  }
  std::string field;
  field.reserve(130);
  for (size_t size = 0; size <= 130; ++size) {
    field.resize(size, 'a');
    ASSERT_FALSE(specials.In(field));
    for (auto& byte : field) {
      for (const auto c : kSpecials) {
        byte = c;
        ASSERT_TRUE(specials.In(field)) << field;
      }
      byte = 'a';
    }
  }
  EXPECT_FALSE(specials.In(std::string(70, '\0')));
}

TEST(CsvEncoderTest, FindsFirstMemberFromAnyOffset) {
  std::mt19937_64 random{31};
  for (size_t round = 0; round < 2000; ++round) {
    SCOPED_TRACE(round);
    duckdb::ByteSet specials;
    std::bitset<256> member;
    std::array<uint16_t, 16> lows{};
    const auto count = 1 + random() % 24;
    for (size_t i = 0; i < count; ++i) {
      const auto byte = static_cast<uint8_t>(random());
      auto next = lows;
      next[byte >> 4] |= 1U << (byte & 15);
      size_t patterns = 0;
      for (size_t j = 0; j < next.size(); ++j) {
        if (next[j] &&
            !absl::c_linear_search(std::span{next}.first(j), next[j])) {
          ++patterns;
        }
      }
      if (patterns > 8) {
        EXPECT_THROW(specials.Add(static_cast<char>(byte)),
                     duckdb::InternalException);
        continue;
      }
      lows = next;
      member.set(byte);
      specials.Add(static_cast<char>(byte));
    }
    char data[200];
    const auto size = random() % sizeof(data);
    for (auto& c : std::span{data}.first(size)) {
      c = static_cast<char>(random() % 4 == 0 ? random() : 'a' + random() % 3);
    }
    const std::string_view field{data, size};
    const auto from = field.empty() ? 0 : random() % (field.size() + 1);
    auto expected = from;
    while (expected < field.size() &&
           !member[static_cast<uint8_t>(field[expected])]) {
      ++expected;
    }
    ASSERT_EQ(specials.Find(field, from), expected);
    ASSERT_EQ(specials.In(field), specials.Find(field, 0) < field.size());
    const uint8_t filler = member['a'] ? 0 : 'a';
    for (size_t byte = 0; byte < member.size(); ++byte) {
      char probe[100];
      const auto length = 1 + random() % sizeof(probe);
      if (member[filler]) {
        continue;
      }
      std::memset(probe, filler, length);
      const auto at = random() % length;
      probe[at] = static_cast<char>(byte);
      ASSERT_EQ(specials.Find({probe, length}, 0), member[byte] ? at : length)
        << byte;
    }
  }
}

TEST(CsvEncoderTest, QuotesFieldsInPlaceAndIntoAnotherBuffer) {
  constexpr size_t kMaxQuoted = 2 * 299 + 2;
  tests::GuardedMemory copied{kMaxQuoted};
  tests::GuardedMemory in_place{kMaxQuoted};
  const auto check = [&](std::string_view field, char quote, char escape,
                         std::string_view expected) {
    ASSERT_EQ(field.size() + duckdb::CsvEscapes(field, quote, escape) + 2,
              expected.size());
    auto* out = copied.Last<char>(expected.size());
    ASSERT_EQ(duckdb::CsvWriteQuoted(out, field, quote, escape),
              expected.size());
    EXPECT_EQ(std::string_view(out, expected.size()), expected);
    auto* buffer = in_place.Last<char>(expected.size());
    std::memcpy(buffer, field.data(), field.size());
    ASSERT_EQ(duckdb::CsvQuoteInPlace(buffer, field.size(), quote, escape),
              expected.size());
    EXPECT_EQ(std::string_view(buffer, expected.size()), expected);
  };
  check("", '"', '"', "\"\"");
  check("a", '"', '"', "\"a\"");
  check("a\"b", '"', '"', "\"a\"\"b\"");
  check("\"\"", '"', '"', "\"\"\"\"\"\"");
  check("a\\b\"c", '"', '\\', "\"a\\\\b\\\"c\"");
  check("a\"b", '"', '\0', "\"a\"b\"");

  std::mt19937 random{7};
  constexpr std::array kAlphabet{'a', '"', '\\', '\0', ','};
  for (size_t round = 0; round < 2000; ++round) {
    SCOPED_TRACE(round);
    const char quote = random() % 2 ? '"' : '\'';
    const char escape =
      random() % 3 == 0 ? '\0' : (random() % 2 ? quote : '\\');
    char field[300];
    const auto size = random() % sizeof(field);
    char quoted[kMaxQuoted];
    auto* cursor = quoted;
    *cursor++ = quote;
    for (auto& c : std::span{field}.first(size)) {
      c = kAlphabet[random() % kAlphabet.size()];
      if (escape && (c == quote || c == escape)) {
        *cursor++ = escape;
      }
      *cursor++ = c;
    }
    *cursor++ = quote;
    check({field, size}, quote, escape, {quoted, cursor});
  }
}

}  // namespace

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

#include <cctype>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <memory>
#include <random>
#include <string>
#include <string_view>

#include "iresearch/utils/string/byte_escaper.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

void CheckFields(std::mt19937& rng, std::string_view alphabet, auto check) {
  std::string field;
  for (uint32_t round = 0; round < 2000; ++round) {
    SCOPED_TRACE(round);
    field.resize_and_overwrite(rng() % 300, [&](char* out, size_t size) {
      for (size_t i = 0; i < size; ++i) {
        out[i] = alphabet[rng() % alphabet.size()];
      }
      return size;
    });
    check(field);
  }
}

void CheckWrite(std::string_view expected, size_t capacity, auto write) {
  // An exact allocation exposes overruns that a string's spare capacity hides.
  auto output = std::make_unique_for_overwrite<char[]>(capacity);
  const auto* end = write(output.get());
  ASSERT_EQ(end - output.get(), std::ssize(expected));
  EXPECT_EQ(std::string_view(output.get(), expected.size()), expected);
}

TEST(ByteEscaperTest, ByteRangesSharingLowNibblePatterns) {
  duckdb::ByteSet set;
  set.AddRange('\0', '\x1f');
  set.AddRange('\x7f', '\xff');
  set.Add('\\');
  set.Add('"');
  set.Add('|');
  constexpr size_t kSizes[] = {1, 17, 64, 65, 200};
  for (auto size : kSizes) {
    SCOPED_TRACE(size);
    std::string field(size, 'a');
    for (uint32_t value = 0; value < 256; ++value) {
      SCOPED_TRACE(value);
      const auto byte = static_cast<char>(value);
      const bool expected = value < 0x20 || value >= 0x7f || byte == '\\' ||
                            byte == '"' || byte == '|';
      field.back() = byte;
      EXPECT_EQ(set.In(field), expected);
      EXPECT_EQ(set.Find(field, 0), expected ? size - 1 : size);
    }
  }

  duckdb::ByteSet punctuation;
  punctuation.AddRange('!', '/');
  punctuation.AddRange(':', '@');
  punctuation.AddRange('[', '`');
  punctuation.AddRange('{', '~');
  for (uint32_t value = 0; value < 256; ++value) {
    SCOPED_TRACE(value);
    const auto byte = static_cast<char>(value);
    const bool expected = value < 0x80 && std::ispunct(static_cast<int>(value));
    EXPECT_EQ(punctuation.In(std::string_view(&byte, 1)), expected);
  }
}

TEST(ByteEscaperTest, SizesAndWritesVariableLengthSubstitutions) {
  const duckdb::ByteSet specials{"|\n\r"};
  const auto substitute = [](char* out, char byte) {
    switch (byte) {
      case '|':
        out[0] = '\\';
        out[1] = '|';
        return out + 2;
      case '\n':
        std::memcpy(out, "<br>", 4);
        return out + 4;
      default:
        return out;
    }
  };
  const auto extra = [](char byte) -> int64_t {
    return byte == '|' ? 1 : byte == '\n' ? 3 : -1;
  };
  std::mt19937 rng{11};
  std::string expected;
  CheckFields(rng, "ab|\n\r\"", [&](std::string_view field) {
    expected.clear();
    for (char byte : field) {
      if (byte == '|') {
        expected += "\\|";
      } else if (byte == '\n') {
        expected += "<br>";
      } else if (byte != '\r') {
        expected += byte;
      }
    }
    const auto size = duckdb::EscapedSize(field, specials, extra);
    ASSERT_EQ(size, expected.size());
    CheckWrite(expected, size, [&](char* out) {
      return duckdb::WriteEscaped(out, field, specials, substitute);
    });
  });
}

TEST(ByteEscaperTest, PrefixesSpecialsInPlaceWithOrWithoutALead) {
  std::mt19937 rng{5};
  const auto match = duckdb::MatchAny(',');
  std::string expected;
  CheckFields(rng, "a,b\t", [&](std::string_view field) {
    const auto lead = rng() % 3;
    SCOPED_TRACE(lead);
    expected.clear();
    for (char byte : field) {
      if (byte == ',') {
        expected += '\\';
      }
      expected += byte;
    }
    const auto specials = duckdb::CountSpecials(field, match);
    const auto size = field.size() + specials;
    ASSERT_EQ(size, expected.size());
    CheckWrite(expected, size, [&](char* out) {
      return duckdb::WritePrefixed(out, field, match, '\\');
    });
    auto in_place = std::make_unique_for_overwrite<char[]>(lead + size);
    std::memcpy(in_place.get(), field.data(), field.size());
    duckdb::PrefixInPlace(in_place.get(), field.size(), specials, lead, match,
                          '\\');
    EXPECT_EQ(std::string_view(in_place.get() + lead, size), expected);
  });
}

TEST(ByteEscaperTest, RewritesEscapeSequencesAcrossBlockBoundaries) {
  std::mt19937 rng{23};
  std::string expected;
  CheckFields(rng, "a\\b\\", [&](std::string_view field) {
    expected.clear();
    for (size_t i = 0; i < field.size(); ++i) {
      if (field[i] == '\\' && i + 1 < field.size()) {
        ++i;
      }
      expected += field[i];
    }
    CheckWrite(expected, field.size(), [&](char* data) {
      return duckdb::RewriteSpecials(data, field, duckdb::MatchAny('\\'),
                                     [&](char*& out, duckdb::idx_t at) {
                                       if (at + 1 < field.size()) {
                                         *out++ = field[at + 1];
                                         return at + 2;
                                       }
                                       *out++ = '\\';
                                       return at + 1;
                                     });
    });
  });
}

}  // namespace

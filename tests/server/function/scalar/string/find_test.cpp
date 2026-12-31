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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <string_view>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "re2/literal_finder.h"
#include "server/function/scalar/string/string_common.hpp"
#include "tests/iresearch/guarded_memory.hpp"

namespace {

constexpr size_t kMostText = 130;
constexpr size_t kMostNeedle = 40;

class FindStrInStrTest : public testing::Test {
 protected:
  void Check(std::string_view text, std::string_view needle) {
    auto* const haystack = _text.Last<unsigned char>(text.size());
    std::memcpy(haystack, text.data(), text.size());
    auto* const searched = _needle.Last<unsigned char>(needle.size());
    std::memcpy(searched, needle.data(), needle.size());
    const auto at = text.find(needle);
    const duckdb::idx_t expected = at == std::string_view::npos
                                     ? duckdb::DConstants::INVALID_INDEX
                                     : at;
    const duckdb::string_t haystack_s{reinterpret_cast<const char*>(haystack),
                                      static_cast<uint32_t>(text.size())};
    const duckdb::string_t needle_s{reinterpret_cast<const char*>(searched),
                                    static_cast<uint32_t>(needle.size())};
    ASSERT_EQ(expected, duckdb::FindStrInStr(haystack_s, needle_s))
      << needle << " in " << text;
    const re2::LiteralFinder finder{needle};
    ASSERT_EQ(expected, duckdb::FindStrInStr(haystack, text.size(), searched,
                                             needle.size(), finder))
      << needle << " in " << text;
    if (needle.size() > 1) {
      ASSERT_EQ(expected, duckdb::FindShort(haystack, text.size(), searched,
                                            needle.size()))
        << needle << " in " << text;
    }
  }

 private:
  tests::GuardedMemory _text{kMostText};
  tests::GuardedMemory _needle{kMostNeedle};
};

TEST_F(FindStrInStrTest, FindsANeedleAtEveryPlaceOfEveryText) {
  constexpr std::string_view kLetters =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMN";
  static_assert(kLetters.size() == kMostNeedle);
  for (const size_t needle_size :
       {1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 32, 33, 40}) {
    const auto needle = kLetters.substr(0, needle_size);
    for (size_t size = 0; size <= kMostText; ++size) {
      std::string text(size, 'a');
      ASSERT_NO_FATAL_FAILURE(Check(text, needle));
      for (size_t at = 0; at + needle_size <= size; ++at) {
        text.assign(size, 'a');
        text.replace(at, needle_size, needle);
        ASSERT_NO_FATAL_FAILURE(Check(text, needle));
      }
    }
  }
}

TEST_F(FindStrInStrTest, PassesByWhatOnlyBeginsLikeTheNeedle) {
  std::mt19937 rng{2};
  const auto random = [&](size_t size) {
    std::string text(size, 'a');
    for (auto& letter : text) {
      letter = static_cast<char>('a' + rng() % 2);
    }
    return text;
  };
  for (size_t needle_size = 1; needle_size <= 20; ++needle_size) {
    for (size_t size = 0; size <= kMostText; ++size) {
      const auto text = random(size);
      ASSERT_NO_FATAL_FAILURE(Check(text, random(needle_size)));
      if (size < needle_size) {
        continue;
      }
      const std::string_view view{text};
      const auto last = size - needle_size;
      for (const size_t at : {size_t{0}, last / 2, last}) {
        ASSERT_NO_FATAL_FAILURE(Check(text, view.substr(at, needle_size)));
        std::string other{view.substr(at, needle_size)};
        other.back() = 'c';
        ASSERT_NO_FATAL_FAILURE(Check(text, other));
      }
    }
  }
}

}  // namespace

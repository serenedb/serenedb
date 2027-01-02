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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/encoding/plain_search.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using irs::encoding::kPageTexts;
using irs::encoding::PlainSearch;

using Page = std::vector<std::string>;

void CheckPage(PlainSearch& search, const Page& page, std::string_view needle,
               bool prefix) {
  std::string bytes;
  std::vector<uint32_t> ends{0};
  for (const auto& text : page) {
    bytes += text;
    ends.push_back(static_cast<uint32_t>(bytes.size()));
  }
  const tests::GuardedPart part{
    {reinterpret_cast<const irs::byte_type*>(bytes.data()), bytes.size()}};
  const auto found =
    search.Find(reinterpret_cast<const char*>(part.Data()), bytes.size(),
                [&] { return std::span<const uint32_t>{ends}; });
  for (size_t text = 0; text != kPageTexts; ++text) {
    const bool expected =
      text < page.size() &&
      (prefix ? page[text].starts_with(needle) : page[text].contains(needle));
    ASSERT_EQ(expected, (found[text / 64] >> text % 64 & 1) != 0)
      << "text " << text << " of " << page.size() << ", needle of "
      << needle.size() << " bytes, prefix " << prefix;
  }
}

Page PageOf(size_t texts, size_t most, uint32_t letters, std::mt19937& gen) {
  Page page(texts);
  for (auto& text : page) {
    text.resize(gen() % (most + 1));
    for (auto& letter : text) {
      letter =
        static_cast<char>(letters == 256 ? gen() : 'a' + gen() % letters);
    }
  }
  return page;
}

std::string NeedleOf(const Page& page, size_t size, std::mt19937& gen) {
  for (size_t tries = 0; tries != 64; ++tries) {
    const auto& text = page[gen() % page.size()];
    if (text.size() >= size) {
      return text.substr(gen() % 3 == 0 ? 0 : gen() % (text.size() - size + 1),
                         size);
    }
  }
  return std::string(size, 'a');
}

TEST(PlainSearchTest, FindsWhatASearchOfEachTextFinds) {
  std::mt19937 gen{17};
  for (const uint32_t letters : {1, 2, 4, 26, 256}) {
    for (const size_t most : {0, 1, 7, 40, 300}) {
      for (const size_t texts : {1, 2, 63, 64, 65, 127, 128}) {
        const auto page = PageOf(texts, most, letters, gen);
        const auto other = PageOf(texts, most, letters, gen);
        for (const size_t size :
             {1, 2, 3, 4, 5, 8, 31, 32, 33, 63, 64, 65, 90}) {
          const auto needle = NeedleOf(page, size, gen);
          for (const bool prefix : {false, true}) {
            PlainSearch search{needle, prefix};
            ASSERT_NO_FATAL_FAILURE(CheckPage(search, page, needle, prefix));
            ASSERT_NO_FATAL_FAILURE(CheckPage(search, other, needle, prefix));
          }
        }
      }
    }
  }
}

TEST(PlainSearchTest, NeedlesAcrossTwoTextsAreNotFound) {
  const Page page{"needle at the start", "no nee", "dle",
                  "the end is a needle", "needl",  "e",
                  "needleneedle",        "",       "needle"};
  for (const bool prefix : {false, true}) {
    PlainSearch search{"needle", prefix};
    ASSERT_NO_FATAL_FAILURE(CheckPage(search, page, "needle", prefix));
  }
}

TEST(PlainSearchTest, LongTexts) {
  std::mt19937 gen{18};
  auto page = PageOf(5, 200'000, 26, gen);
  const std::string needle = "a needle of some bytes";
  page[1].insert(page[1].size() / 2, needle);
  page[3] += needle;
  page.push_back(needle + std::string(1'000, 'x'));
  for (const bool prefix : {false, true}) {
    PlainSearch search{needle, prefix};
    ASSERT_NO_FATAL_FAILURE(CheckPage(search, page, needle, prefix));
  }
}

}  // namespace

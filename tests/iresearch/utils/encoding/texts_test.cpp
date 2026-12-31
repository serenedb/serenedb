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

#include "iresearch/utils/encoding/texts.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/encoding/text_writer.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

using Random = std::mt19937_64;
using Group = std::vector<std::string>;

uint32_t Shared(std::string_view a, std::string_view b) {
  const auto most = std::min(a.size(), b.size());
  size_t shared = 0;
  while (shared != most && a[shared] == b[shared]) {
    ++shared;
  }
  return static_cast<uint32_t>(shared);
}

void Check(std::vector<Group> groups, bool sorted, bool compact,
           std::string* described = nullptr) {
  NumberWriter numbers{
    compact ? NumberConfig{.bit_price = kSizeOnly, .slack = 1.2}
            : NumberConfig{}};
  TextWriter writer{numbers};
  PiecePool pool;
  std::vector<Buffer> parts;
  std::vector<size_t> fronts;
  for (auto& group : groups) {
    std::vector<uint32_t> shared;
    if (sorted) {
      std::sort(group.begin(), group.end());
      group.erase(std::unique(group.begin(), group.end()), group.end());
      for (size_t i = 0; i != group.size(); ++i) {
        shared.push_back(i == 0 ? 0 : Shared(group[i - 1], group[i]));
      }
    }
    const std::vector<std::string_view> texts{group.begin(), group.end()};
    size_t bytes = 0;
    bool holds_ends = false;
    for (const auto text : texts) {
      bytes += text.size();
      holds_ends =
        holds_ends || text.find(static_cast<char>(kTextEnd)) != text.npos;
    }
    auto& part = parts.emplace_back();
    part.push_back(byte_type{7});
    fronts.push_back(writer.Write({.texts = texts,
                                   .shared = shared,
                                   .bytes = bytes,
                                   .holds_ends = holds_ends},
                                  compact ? kCompactTexts : TextConfig{}, pool,
                                  part));
  }
  Buffer pool_bytes;
  pool.Write(pool_bytes);
  const tests::GuardedPart pool_part{pool_bytes};
  PoolView view;
  view.Open(pool_part.Data());
  for (size_t g = 0; g != groups.size(); ++g) {
    const auto& group = groups[g];
    const tests::GuardedPart part{parts[g]};
    PartCursor in{part.Data()};
    ++in.at;
    Texts texts;
    texts.OpenSizes(in, group.size());
    ASSERT_EQ(part.Data() + fronts[g], in.at);
    texts.OpenTexts(in, view);
    ASSERT_EQ(part.Data() + parts[g].size(), in.at);
    if (described && g == 0) {
      texts.Describe(*described);
    }
    std::vector<char> read;
    std::vector<uint32_t> ends(kPageTexts + 1);
    for (size_t page = 0; page != texts.Pages(); ++page) {
      const size_t bytes = texts.BytesIn(page);
      read.assign(bytes + 64, 0x5A);
      texts.Read(page, read.data(), ends.data());
      for (size_t i = 32; i != 64; ++i) {
        ASSERT_EQ(0x5A, read[bytes + i]) << "written behind page " << page;
      }
      const auto* const sizes = texts.Sizes(page);
      for (size_t i = 0; i != texts.TextsIn(page); ++i) {
        const auto& text = group[page * kPageTexts + i];
        ASSERT_EQ(text.size(), sizes[i]);
        ASSERT_EQ(text, (std::string_view{read.data() + ends[i],
                                          ends[i + 1] - ends[i]}))
          << "group " << g << ", text " << page * kPageTexts + i;
      }
    }
    for (size_t i = 0; i < group.size(); i += 1 + group.size() / 150) {
      ASSERT_EQ(group[i], texts.ReadOne(i)) << "group " << g << ", text " << i;
    }
  }
}

template<typename Make>
std::vector<Group> Groups(size_t groups, size_t texts, Make&& make) {
  std::vector<Group> made(groups);
  for (auto& group : made) {
    for (size_t i = 0; i != texts; ++i) {
      group.push_back(make(i));
    }
  }
  return made;
}

std::string Bytes(Random& gen, size_t size) {
  std::string bytes(size, 0);
  for (auto& byte : bytes) {
    byte = static_cast<char>(gen());
  }
  return bytes;
}

std::string Ends(size_t size) {
  return std::string(size, static_cast<char>(kTextEnd));
}

void CheckEveryWay(const std::vector<Group>& groups) {
  for (const bool sorted : {false, true}) {
    for (const bool compact : {false, true}) {
      SCOPED_TRACE(testing::Message() << (sorted ? "sorted" : "in row order")
                                      << (compact ? ", compact" : ""));
      ASSERT_NO_FATAL_FAILURE(Check(groups, sorted, compact));
    }
  }
}

TEST(TextsTest, WordsAndAddresses) {
  Random gen{15};
  CheckEveryWay(Groups(4, 9000, [&](size_t i) {
    return absl::StrCat("https://www.example.org/catalog/", gen() % 40,
                        "/item-", gen() % 5000, "?source=mail&row=", i % 77);
  }));
}

TEST(TextsTest, EveryNumberOfTexts) {
  Random gen{16};
  for (const size_t texts :
       {size_t{1}, size_t{2}, size_t{127}, size_t{128}, size_t{129},
        size_t{1024}, size_t{3000}}) {
    ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(2, texts, [&](size_t i) {
      return absl::StrCat("customer number ", gen() % 900, " of ", i % 11);
    })));
  }
}

TEST(TextsTest, UnicodeAndRandomBytes) {
  Random gen{17};
  ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(2, 6000, [&](size_t) {
    return absl::StrCat("Straße Füße Öl \xD0\x9C\xD0\xB8\xD1\x80 ",
                        gen() % 300, " \xE6\x97\xA5\xE6\x9C\xAC");
  })));
  ASSERT_NO_FATAL_FAILURE(CheckEveryWay(
    Groups(2, 5000, [&](size_t) { return Bytes(gen, gen() % 40); })));
}

TEST(TextsTest, EmptyTextsAnywhere) {
  Random gen{18};
  ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(2, 4000, [&](size_t i) {
    return i % 3 == 0 ? std::string{}
                      : absl::StrCat("a text beside empty ones ", gen() % 50);
  })));
  ASSERT_NO_FATAL_FAILURE(
    CheckEveryWay(Groups(2, 300, [](size_t) { return std::string{}; })));
}

TEST(TextsTest, TheByteThatEndsATextInsideTexts) {
  Random gen{19};
  ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(3, 5000, [&](size_t i) {
    return absl::StrCat(Ends(i % 3), "begin of row ", i % 700, Ends(gen() % 90),
                        " end", Ends(i % 5));
  })));
  ASSERT_NO_FATAL_FAILURE(CheckEveryWay(
    Groups(2, 3000, [&](size_t) { return Ends(gen() % 70); })));
}

TEST(TextsTest, TextsThatShareLongBeginnings) {
  Random gen{20};
  std::string deep;
  std::vector<Group> groups(2);
  for (auto& group : groups) {
    for (int i = 0; i != 4000; ++i) {
      deep.resize(gen() % (deep.size() + 1));
      deep += absl::StrCat("/level-", gen() % 30);
      group.push_back(deep);
    }
  }
  CheckEveryWay(groups);
}

TEST(TextsTest, RowGroupsWithNothingInCommon) {
  Random gen{21};
  std::vector<Group> groups;
  for (int g = 0; g != 5; ++g) {
    const auto word = Bytes(gen, 30);
    groups.push_back(Groups(1, 3000, [&](size_t i) {
      return absl::StrCat(word, i % 100, word.substr(i % 20), g);
    }).front());
  }
  CheckEveryWay(groups);
}

TEST(TextsTest, VeryLongTexts) {
  Random gen{22};
  const auto page = Bytes(gen, 4000);
  for (const size_t size : {size_t{70000}, size_t{1200000}}) {
    ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(1, 140, [&](size_t i) {
      std::string text;
      while (text.size() < size) {
        text += absl::StrCat(page.substr(gen() % 3000, 700), i, "\n");
      }
      return text;
    })));
  }
}

TEST(TextsTest, FormsFollowTheContent) {
  Random gen{23};
  std::string how;
  Check(Groups(1, 5000, [&](size_t) { return Bytes(gen, 16); }), false, false,
        &how);
  EXPECT_NE(std::string::npos, how.find("raw")) << how;
  how.clear();
  Check(Groups(1, 5000,
               [&](size_t) {
                 return absl::StrCat("order ", gen() % 100, " was delivered");
               }),
        false, false, &how);
  EXPECT_EQ(std::string::npos, how.find("raw")) << how;
}

}  // namespace

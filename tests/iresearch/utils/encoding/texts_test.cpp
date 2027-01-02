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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/encoding/text_writer.hpp"
#include "iresearch/utils/encoding/texts.hpp"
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

class KeptTables final : public PieceTables {
 public:
  std::shared_ptr<const PieceTable> FindTable() final { return _table; }

  std::shared_ptr<const PieceRows> FindRows() final { return _rows; }

  void Keep(const std::shared_ptr<const PieceTable>& table) final {
    _table = table;
  }

  void Keep(const std::shared_ptr<const PieceRows>& rows) final {
    _rows = rows;
  }

 private:
  std::shared_ptr<const PieceTable> _table;
  std::shared_ptr<const PieceRows> _rows;
};

void ReadsSingleTexts(Texts& texts, const Group& group, Random& gen) {
  for (size_t i = 0; i < group.size(); i += 1 + group.size() / 150) {
    ASSERT_EQ(group[i], texts.ReadOne(i)) << "text " << i;
  }
  for (const size_t count : {size_t{1}, 1 + gen() % 15, 17 + gen() % 50}) {
    std::vector<uint32_t> some(count);
    for (auto& text : some) {
      text = static_cast<uint32_t>(gen() % group.size());
    }
    if (gen() % 2 == 0) {
      std::sort(some.begin(), some.end());
    }
    size_t next = 0;
    texts.ReadEach(some, [&](size_t i, std::string_view text) {
      ASSERT_EQ(next++, i);
      ASSERT_EQ(group[some[i]], text) << "text " << some[i] << " of " << count;
    });
    ASSERT_EQ(count, next);
  }
}

size_t FindsNeedle(Texts& texts, const PoolView& pool, const Group& group,
                   std::string_view needle, bool prefix = false) {
  const auto marks = std::make_shared<NeedleMarks>(needle, prefix, pool);
  const auto search = texts.SearchFor(marks);
  EXPECT_EQ(texts.Form() == TextForm::Pieces && !marks->Everywhere(),
            search.has_value());
  size_t read = search ? 0 : texts.Pages();
  for (size_t page = 0; search && page != texts.Pages(); ++page) {
    PageSearch::Mask found;
    if (!texts.Find(page, *search, found)) {
      ++read;
      continue;
    }
    for (size_t i = 0; i != kPageTexts; ++i) {
      const size_t text = page * kPageTexts + i;
      const bool holds =
        text < group.size() && (prefix ? group[text].starts_with(needle)
                                       : group[text].contains(needle));
      EXPECT_EQ(holds, (found[i / 64] >> i % 64 & 1) != 0)
        << "page " << page << ", \"" << needle << "\" in text " << i;
    }
  }
  return read;
}

void Check(std::vector<Group> groups, bool sorted, bool compact,
           std::string* described = nullptr) {
  NumberWriter numbers{{.bit_price = compact ? kSizeOnly : 0.2,
                        .sampled_blocks = compact ? size_t{4} : size_t{2},
                        .looks_twice = compact}};
  TextWriter writer{numbers};
  Random gen{16};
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
                                  TextConfig::At(compact ? kSizeOnly : 0.2),
                                  pool, part));
  }
  Buffer pool_bytes;
  pool.Write(pool_bytes);
  const tests::GuardedPart pool_part{pool_bytes};
  PartCursor pool_in{pool_part.Bytes()};
  PoolView view;
  view.Open(pool_in);
  ASSERT_TRUE(pool_in.AtEnd());
  for (size_t g = 0; g != groups.size(); ++g) {
    const auto& group = groups[g];
    tests::GuardedPart part{parts[g]};
    PartCursor in{part.Bytes()};
    in.Advance(1);
    Texts texts;
    texts.OpenSizes(in, group.size());
    ASSERT_EQ(fronts[g], in.Position());
    texts.OpenTexts(in, view);
    ASSERT_TRUE(in.AtEnd());
    const auto open = [&](size_t size) {
      PartCursor damaged{part.Bytes()};
      damaged.Advance(1);
      Texts other;
      other.OpenSizes(damaged, size);
      other.OpenTexts(damaged, view);
    };
    tests::OpenOtherRows(group.size(), open);
    tests::OpenFlippedBits(part, gen, [&] { open(group.size()); });
    if (described && g == 0) {
      texts.Describe(*described);
    }
    std::vector<char> read;
    std::vector<uint32_t> ends(kPageTexts + 1);
    for (size_t page = 0; page != texts.Pages(); ++page) {
      const size_t bytes = texts.BytesIn(page);
      read.assign(bytes + 2 * kReadRoom, 0x5A);
      texts.Read(page, read.data(), ends.data());
      for (size_t i = kReadRoom; i != 2 * kReadRoom; ++i) {
        ASSERT_EQ(0x5A, read[bytes + i]) << "written behind page " << page;
      }
      for (const size_t wanted :
           {size_t{0}, size_t{1}, 1 + gen() % 40, bytes / 128 + 1}) {
        texts.Read(page, read.data(), ends.data(), wanted);
        for (size_t i = 0; i != texts.TextsIn(page); ++i) {
          const auto& text = group[page * kPageTexts + i];
          const std::string_view beginning{read.data() + ends[i],
                                           ends[i + 1] - ends[i]};
          ASSERT_LE(std::min(wanted, text.size()), beginning.size());
          ASSERT_TRUE(text.starts_with(beginning)) << text;
        }
      }
      texts.Read(page, read.data(), ends.data());
      const auto* const sizes = texts.Sizes(page);
      for (size_t i = 0; i != texts.TextsIn(page); ++i) {
        const auto& text = group[page * kPageTexts + i];
        ASSERT_EQ(text.size(), sizes[i]);
        ASSERT_EQ(text, (std::string_view{read.data() + ends[i],
                                          ends[i + 1] - ends[i]}))
          << "group " << g << ", text " << page * kPageTexts + i;
      }
    }
    KeptTables tables;
    for (size_t visit = 0; visit != 4; ++visit) {
      SCOPED_TRACE(absl::StrCat("group ", g, ", visit ", visit));
      PartCursor again{part.Bytes()};
      again.Advance(1);
      Texts opened;
      opened.OpenSizes(again, group.size());
      opened.OpenTexts(again, view, visit == 0 ? nullptr : &tables);
      ReadsSingleTexts(opened, group, gen);
      ASSERT_FALSE(testing::Test::HasFailure());
    }
    for (size_t i = 0; i != 20; ++i) {
      const auto& text = group[gen() % group.size()];
      const size_t wanted = i % 2 == 0 ? 1 + i % 13 : 1 + gen() % 90;
      const auto size = std::min<size_t>(text.size(), wanted);
      if (size == 0) {
        continue;
      }
      FindsNeedle(texts, view, group,
                  text.substr(gen() % (text.size() - size + 1), size));
      FindsNeedle(texts, view, group, text.substr(0, size), /*prefix=*/true);
      ASSERT_FALSE(testing::Test::HasFailure());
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
  for (const size_t texts : {size_t{1}, size_t{2}, size_t{127}, size_t{128},
                             size_t{129}, size_t{1024}, size_t{3000}}) {
    ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(2, texts, [&](size_t i) {
      return absl::StrCat("customer number ", gen() % 900, " of ", i % 11);
    })));
  }
}

TEST(TextsTest, UnicodeAndRandomBytes) {
  Random gen{17};
  ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(2, 6000, [&](size_t) {
    return absl::StrCat("Straße Füße Öl \xD0\x9C\xD0\xB8\xD1\x80 ", gen() % 300,
                        " \xE6\x97\xA5\xE6\x9C\xAC");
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
  ASSERT_NO_FATAL_FAILURE(
    CheckEveryWay(Groups(2, 3000, [&](size_t) { return Ends(gen() % 70); })));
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

TEST(TextsTest, NeedlesThatCrossPiecesAndBeginnings) {
  Random gen{23};
  for (const size_t letters : {size_t{2}, size_t{3}, size_t{5}}) {
    SCOPED_TRACE(letters);
    std::string deep;
    std::vector<Group> groups(2);
    for (auto& group : groups) {
      for (int i = 0; i != 3000; ++i) {
        deep.resize(gen() % (std::min<size_t>(deep.size(), 40) + 1));
        for (size_t left = gen() % 12; left != 0; --left) {
          deep += static_cast<char>('a' + gen() % letters);
        }
        group.push_back(deep);
      }
    }
    ASSERT_NO_FATAL_FAILURE(CheckEveryWay(groups));
  }
}

TEST(TextsTest, PagesWithoutANeedleAreLeftOut) {
  Random gen{24};
  std::vector<std::string> texts;
  for (size_t i = 0; i != 40000; ++i) {
    texts.push_back(absl::StrCat(
      "https://www.example.org/catalog/", gen() % 400, "/item-", gen() % 50000,
      i % 20000 == 77 ? "?color=zebra-grey" : "?source=mail", "&row=", i % 77));
  }
  std::sort(texts.begin(), texts.end());
  std::vector<uint32_t> shared;
  for (size_t i = 0; i != texts.size(); ++i) {
    shared.push_back(i == 0 ? 0 : Shared(texts[i - 1], texts[i]));
  }
  const std::vector<std::string_view> views{texts.begin(), texts.end()};
  size_t bytes = 0;
  for (const auto text : views) {
    bytes += text.size();
  }
  NumberWriter numbers;
  TextWriter writer{numbers};
  PiecePool pool;
  Buffer stored;
  writer.Write({.texts = views, .shared = shared, .bytes = bytes}, {}, pool,
               stored);
  Buffer pool_bytes;
  pool.Write(pool_bytes);
  const tests::GuardedPart pool_part{pool_bytes};
  PartCursor pool_in{pool_part.Bytes()};
  PoolView view;
  view.Open(pool_in);
  const tests::GuardedPart part{stored};
  PartCursor in{part.Bytes()};
  Texts read;
  read.OpenSizes(in, texts.size());
  read.OpenTexts(in, view);
  ASSERT_EQ(TextForm::Pieces, read.Form());
  for (const std::string_view needle : {"zebra", "color=zebra-grey&row"}) {
    EXPECT_GE(read.Pages() / 20, FindsNeedle(read, view, texts, needle))
      << needle;
  }
}

TEST(TextsTest, RowGroupsWithNothingInCommon) {
  Random gen{21};
  std::vector<Group> groups;
  for (int g = 0; g != 5; ++g) {
    const auto word = Bytes(gen, 30);
    groups.push_back(Groups(1, 3000, [&](size_t i) {
                       return absl::StrCat(word, i % 100, word.substr(i % 20),
                                           g);
                     }).front());
  }
  CheckEveryWay(groups);
}

TEST(TextsTest, APoolThatGrowsWithEveryRowGroup) {
  Random gen{20270101};
  std::vector<Group> groups(48);
  for (size_t g = 0; g != groups.size(); ++g) {
    std::vector<std::string> words;
    for (size_t i = 0; i != 60; ++i) {
      std::string word;
      for (size_t size = 3 + gen() % 20; size != 0; --size) {
        word += static_cast<char>('a' + (gen() % 9 + g) % 26);
      }
      words.push_back(std::move(word));
    }
    for (size_t i = 0; i != 400; ++i) {
      std::string text;
      for (size_t count = 2 + gen() % 9; count != 0; --count) {
        text += words[gen() % words.size()];
        text += static_cast<char>('0' + gen() % 10);
      }
      groups[g].push_back(std::move(text));
    }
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

TEST(TextsTest, IdsOfOneShape) {
  Random gen{24};
  constexpr std::string_view kBase32 = "234567abcdefghijklmnopqrstuvwxyz";
  const auto digits = [&](std::string_view alphabet, size_t count) {
    std::string text;
    for (size_t i = 0; i != count; ++i) {
      text += alphabet[gen() % alphabet.size()];
    }
    return text;
  };
  const auto hex = [&](size_t count) {
    return digits("0123456789abcdef", count);
  };
  const auto numbers = [&](size_t count) {
    return digits("0123456789", count);
  };
  const std::vector<
    std::pair<std::string_view, std::function<std::string(size_t)>>>
    shapes{
      {"trace ids", [&](size_t) { return hex(32); }},
      {"short ids", [&](size_t) { return hex(5); }},
      {"upper case", [&](size_t) { return digits("0123456789ABCDEF", 13); }},
      {"uuids",
       [&](size_t) {
         return absl::StrCat(hex(8), "-", hex(4), "-4", hex(3), "-",
                             digits("89ab", 1), hex(3), "-", hex(12));
       }},
      {"addresses with an id",
       [&](size_t) {
         return absl::StrCat("https://api.example.org/1.1/geo/id/", hex(16),
                             ".json");
       }},
      {"customers",
       [](size_t i) {
         return absl::StrCat("Customer#", absl::Dec(i + 995, absl::kZeroPad9));
       }},
      {"phones",
       [&](size_t) {
         return absl::StrCat(numbers(2), "-", numbers(3), "-", numbers(3), "-",
                             numbers(4));
       }},
      {"long numbers", [&](size_t) { return numbers(39); }},
      {"times",
       [&](size_t i) {
         return absl::StrFormat("2025-0%d-%02d %02d:%02d:%02d",
                                1 + i / 2000 % 9, 1 + i / 90 % 28, i / 4 % 24,
                                gen() % 60, gen() % 60);
       }},
      {"names of accounts",
       [&](size_t) { return absl::StrCat("did:plc:", digits(kBase32, 24)); }},
      {"content ids",
       [&](size_t) { return absl::StrCat("bafyrei", digits(kBase32, 52)); }},
      {"keys and some words",
       [&](size_t) {
         return gen() % 50 == 0 ? std::string{"self"} : digits(kBase32, 13);
       }},
      {"ids and empty texts",
       [&](size_t) { return gen() % 6 == 0 ? std::string{} : hex(16); }},
      {"ids and other ids",
       [&](size_t) { return gen() % 6 == 0 ? numbers(9) : hex(16); }},
      {"one odd text",
       [&](size_t i) { return i == 1700 ? std::string{"zz"} : hex(16); }},
      {"other letters late",
       [&](size_t i) {
         return i % 2000 == 1999 ? digits("ghijkl", 16) : hex(16);
       }},
  };
  for (const auto& [name, text] : shapes) {
    SCOPED_TRACE(name);
    for (const size_t texts : {size_t{130}, size_t{1024}, size_t{5000}}) {
      ASSERT_NO_FATAL_FAILURE(CheckEveryWay(Groups(2, texts, text)));
    }
    std::string how;
    Check(Groups(1, 3000, text), false, false, &how);
    EXPECT_NE(std::string::npos, how.find("fields")) << how;
  }
}

TEST(TextsTest, RisingNumbersOfAWholeRowGroup) {
  std::string how;
  Check(Groups(1, 122880,
               [](size_t i) {
                 return absl::StrCat("Customer#",
                                     absl::Dec(i, absl::kZeroPad9));
               }),
        false, false, &how);
  EXPECT_NE(std::string::npos, how.find("fields1(line)")) << how;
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

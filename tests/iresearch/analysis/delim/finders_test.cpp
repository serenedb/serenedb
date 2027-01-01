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

#include <cstddef>
#include <cstdint>
#include <ostream>
#include <random>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/analysis/delim/finders.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/string/string.hpp"
#include "tests/iresearch/guarded_memory.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

namespace delim = irs::analysis::delim;
using irs::byte_type;
using irs::ByteSet;

struct Found {
  size_t pos;
  size_t size;

  bool operator==(const Found&) const = default;
};

void PrintTo(const Found& found, std::ostream* out) {
  *out << found.pos << "+" << found.size;
}

ByteSet SetOf(std::string_view bytes) {
  ByteSet set;
  irs::AddBytes(set, irs::ViewCast<byte_type>(bytes));
  return set;
}

ByteSet Complement(ByteSet set) {
  for (auto& word : set.words) {
    word = ~word;
  }
  return set;
}

ByteSet WithDifferentRows(size_t different) {
  ByteSet set;
  for (size_t high = 0; high != 16; ++high) {
    set.Add(static_cast<byte_type>(high << 4 | 0x0F));
    set.Add(static_cast<byte_type>(high << 4 | high % different));
  }
  return set;
}

template<typename Find, typename Expect>
void CheckEveryLength(std::string_view delimiters, Find&& find,
                      Expect&& expect) {
  std::mt19937 rng{130};
  tests::GuardedMemory memory{256};
  for (size_t size = 0; size <= 130; ++size) {
    auto* const data = memory.Last(size);
    for (const uint32_t rare : {1, 6, 50}) {
      for (size_t i = 0; i != size; ++i) {
        const char byte = rng() % rare == 0
                            ? delimiters[rng() % delimiters.size()]
                            : static_cast<char>(rng());
        data[i] = static_cast<byte_type>(byte);
      }
      const irs::bytes_view text{data, size};
      ASSERT_EQ(expect(text), find(text)) << size << " bytes, one of " << rare;
    }
  }
}

template<typename Finder>
std::vector<Found> Delimiters(const Finder& finder, irs::bytes_view text) {
  std::vector<Found> found;
  finder.ForEachDelim(
    text, [&](size_t pos, size_t length) { found.push_back({pos, length}); });
  return found;
}

std::vector<Found> Pieces(const delim::ByteRangesFinder& finder,
                          irs::bytes_view text) {
  std::vector<Found> pieces;
  finder.SplitAtRuns(text, [&](size_t begin, size_t end) {
    pieces.push_back({begin, end - begin});
  });
  return pieces;
}

std::vector<Found> PiecesByByte(const ByteSet& set, irs::bytes_view text) {
  std::vector<Found> pieces;
  for (size_t i = 0; i != text.size(); ++i) {
    if (set.Contains(text[i])) {
      continue;
    }
    if (i != 0 && !set.Contains(text[i - 1])) {
      ++pieces.back().size;
    } else {
      pieces.push_back({i, 1});
    }
  }
  return pieces;
}

template<typename Finder>
void CheckBytes(const ByteSet& set, bool blockable) {
  const Finder finder{set};
  EXPECT_EQ(blockable, finder.Blockable());
  std::string members;
  for (uint32_t b = 0; b != 256; ++b) {
    if (set.Contains(static_cast<byte_type>(b))) {
      members.push_back(static_cast<char>(b));
    }
  }
  CheckEveryLength(
    members, [&](irs::bytes_view text) { return Delimiters(finder, text); },
    [&](irs::bytes_view text) {
      std::vector<Found> expected;
      for (size_t i = 0; i != text.size(); ++i) {
        if (set.Contains(text[i])) {
          expected.push_back({i, 1});
        }
      }
      return expected;
    });
  if constexpr (std::is_same_v<Finder, delim::ByteRangesFinder>) {
    if (blockable) {
      CheckEveryLength(
        members, [&](irs::bytes_view text) { return Pieces(finder, text); },
        [&](irs::bytes_view text) { return PiecesByByte(set, text); });
    }
  }
}

TEST(DelimFindersTest, EveryNumberOfBytes) {
  constexpr std::string_view kDelimiters = ", ;|\t\n:!?*#a\xE2~";
  for (size_t count = 1; count <= kDelimiters.size(); ++count) {
    SCOPED_TRACE(count);
    const auto set = SetOf(kDelimiters.substr(0, count));
    EXPECT_EQ(count <= delim::FewBytes::kMost, delim::FewBytes{set}.Fit());
    CheckBytes<delim::ManyCharsFinder>(set, true);
    CheckBytes<delim::ByteRangesFinder>(set, true);
    CheckBytes<delim::ByteRangesFinder>(Complement(set), true);
  }
}

TEST(DelimFindersTest, RunsAcrossBlocks) {
  const auto set = SetOf(", ;");
  const delim::ByteRangesFinder finder{set};
  for (size_t before = 0; before <= 70; ++before) {
    for (size_t run = 0; run <= 70; ++run) {
      for (const size_t after : {0, 1, 31, 32, 33}) {
        const auto text = std::string(before, 'a') + std::string(run, ' ') +
                          std::string(after, 'b');
        const auto bytes = irs::ViewCast<byte_type>(std::string_view{text});
        ASSERT_EQ(PiecesByByte(set, bytes), Pieces(finder, bytes))
          << before << ", " << run << ", " << after;
      }
    }
  }
}

TEST(DelimFindersTest, EveryNumberOfRanges) {
  ByteSet set;
  for (size_t count = 1; count <= 12; ++count) {
    SCOPED_TRACE(count);
    const auto first = static_cast<byte_type>(20 * (count - 1) + 3);
    set.AddRange(first, static_cast<byte_type>(first + count % 4 * 5));
    EXPECT_EQ(count <= delim::FewRanges::kMost, delim::FewRanges{set}.Fit());
    const bool blockable =
      delim::FewRanges{set}.Fit() || irs::ByteClassifier::Of(set);
    CheckBytes<delim::ByteRangesFinder>(set, blockable);
  }
}

TEST(DelimFindersTest, SixteenRowsFitWhenEightDiffer) {
  for (const size_t different : {1, 7, 8, 9, 15}) {
    SCOPED_TRACE(different);
    const auto set = WithDifferentRows(different);
    CheckBytes<delim::ManyCharsFinder>(set, different <= 8);
    CheckBytes<delim::ByteRangesFinder>(set, different <= 8);
  }
}

TEST(DelimFindersTest, NumberOfBytesChoosesTheFinder) {
  constexpr std::string_view kDelimiters = ",;|.:!?*#";
  const auto finder = [&](size_t count) {
    return delim::FinderFor(SetOf(kDelimiters.substr(0, count)));
  };
  EXPECT_TRUE(std::holds_alternative<std::monostate>(finder(0)));
  EXPECT_TRUE(std::holds_alternative<delim::OneCharFinder>(finder(1)));
  EXPECT_TRUE(std::holds_alternative<delim::ManyCharsFinder>(finder(2)));
  EXPECT_TRUE(std::holds_alternative<delim::ManyCharsFinder>(finder(8)));
  EXPECT_TRUE(std::holds_alternative<delim::ByteRangesFinder>(finder(9)));
}

TEST(DelimFindersTest, ManyStringsWithMoreThanEightFirstBytes) {
  constexpr std::string_view kDelimiters[] = {
    "ab", ",",    "\xC3\xA9", "\xE2\x82\xACx",    "\xE6\xB1\x89", "::",
    "--", "====", "%",        "a-long-delimiter",
  };
  std::vector<irs::bstring> delimiters;
  std::string bytes;
  for (const auto delimiter : kDelimiters) {
    delimiters.emplace_back(irs::ViewCast<byte_type>(delimiter));
    bytes += delimiter;
  }
  const delim::MultiStringFinder finder{std::move(delimiters)};
  EXPECT_FALSE(finder.first.few.Fit());
  EXPECT_TRUE(finder.first.Blockable());
  const auto find = [&](irs::bytes_view text) {
    return Delimiters(finder, text);
  };
  CheckEveryLength(bytes, find, [&](irs::bytes_view text) {
    const auto view = irs::ViewCast<char>(text);
    std::vector<Found> expected;
    for (size_t pos = 0; pos != view.size();) {
      size_t size = 0;
      for (const auto delimiter : kDelimiters) {
        if (view.substr(pos).starts_with(delimiter)) {
          size = delimiter.size();
          break;
        }
      }
      if (size == 0) {
        ++pos;
        continue;
      }
      expected.push_back({pos, size});
      pos += size;
    }
    return expected;
  });
}

}  // namespace

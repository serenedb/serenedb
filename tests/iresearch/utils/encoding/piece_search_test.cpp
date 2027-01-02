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
#include <cstdint>
#include <cstring>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/encoding/piece_pool.hpp"
#include "iresearch/utils/encoding/piece_search.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

using Random = std::mt19937_64;

constexpr size_t kMostJudged = 64;

NeedleMarks::Kind KindOf(std::string_view piece, std::string_view needle,
                         bool prefix) {
  needle =
    prefix
      ? needle.substr(0, kMostJudged)
      : needle.substr(needle.size() - std::min(needle.size(), kMostJudged));
  NeedleMarks::Kind kind;
  for (size_t cut = prefix ? 0 : 1; cut < needle.size(); ++cut) {
    const auto rest = needle.substr(cut);
    const size_t both = std::min(piece.size(), rest.size());
    if (piece.substr(0, both) == rest.substr(0, both)) {
      kind.rests |= uint64_t{1} << cut;
      kind.finishes |= uint64_t{piece.size() >= rest.size()} << cut;
    }
    if (!prefix && piece.ends_with(needle.substr(0, cut))) {
      kind.ends |= uint64_t{1} << cut;
    }
  }
  if (!prefix && piece.contains(needle)) {
    kind.finishes |= NeedleMarks::kWithin;
  }
  return kind;
}

class Pieces {
 public:
  explicit Pieces(const std::set<std::string>& texts) {
    PieceList list;
    for (const auto& text : texts) {
      Piece piece{};
      std::memcpy(&piece, text.data(), text.size());
      list.Add(piece, static_cast<uint32_t>(text.size()));
    }
    PiecePool pool;
    std::vector<uint32_t> ids(texts.size());
    pool.Add(list, ids);
    Buffer bytes;
    pool.Write(bytes);
    _part.emplace(bytes);
    PartCursor in{_part->Bytes()};
    _view.Open(in);
    _texts.resize(texts.size());
    size_t next = 0;
    for (const auto& text : texts) {
      _texts[ids[next++]] = text;
    }
  }

  const PoolView& View() const noexcept { return _view; }

  const std::vector<std::string>& Texts() const noexcept { return _texts; }

 private:
  std::optional<tests::GuardedPart> _part;
  PoolView _view;
  std::vector<std::string> _texts;
};

void CheckMarks(const Pieces& pieces, std::string_view needle, bool prefix) {
  const NeedleMarks marks{needle, prefix, pieces.View()};
  const auto& texts = pieces.Texts();
  const size_t size = std::min(needle.size(), kMostJudged);
  std::vector<uint32_t> wanted;
  std::vector<std::vector<uint32_t>> ends(size);
  std::vector<std::vector<uint32_t>> rests(size);
  std::vector<uint32_t> within;
  for (uint32_t id = 0; id != texts.size(); ++id) {
    const auto& mark = marks.Marks()[id];
    const auto kind = KindOf(texts[id], needle, prefix);
    ASSERT_TRUE(marks.KindOf(mark) == kind)
      << "\"" << texts[id] << "\" against \"" << needle << "\"";
    ASSERT_EQ(texts[id].size(), mark.size);
    if (mark.wanted) {
      wanted.push_back(id);
    }
    for (size_t cut = 0; cut != size; ++cut) {
      if ((kind.ends >> cut & 1) != 0) {
        ends[cut].push_back(id);
      }
      if ((kind.rests >> cut & 1) != 0) {
        rests[cut].push_back(id);
      }
    }
    if ((kind.finishes & NeedleMarks::kWithin) != 0) {
      within.push_back(id);
    }
  }
  const auto listed = marks.WantedPieces();
  ASSERT_TRUE(std::ranges::equal(wanted, listed));
  const auto holds = [&](const std::vector<uint32_t>& some) {
    return std::ranges::includes(wanted, some);
  };
  if (prefix) {
    EXPECT_TRUE(wanted == rests[0]);
    return;
  }
  EXPECT_TRUE(holds(within));
  for (size_t cut = 1; cut != size; ++cut) {
    const bool by_ends = (marks.WantedEnds() >> cut & 1) != 0;
    EXPECT_EQ(by_ends, ends[cut].size() < rests[cut].size()) << cut;
    EXPECT_TRUE(holds(by_ends ? ends[cut] : rests[cut])) << cut;
  }
}

std::string RandomText(Random& random, size_t size, size_t letters) {
  std::string text(size, '\0');
  for (auto& c : text) {
    c = static_cast<char>('a' + random() % letters);
  }
  return text;
}

TEST(piece_search_test, MarksAreThoseOfAPlainComparison) {
  Random random{11};
  for (const size_t letters : {2, 4, 26}) {
    std::set<std::string> texts;
    for (size_t i = 0; i != 6000; ++i) {
      texts.insert(RandomText(random, 1 + random() % kLongestPiece, letters));
      texts.insert(RandomText(random, 1 + random() % 4, letters));
    }
    const Pieces pieces{texts};
    for (const size_t size : {1, 2, 3, 4, 7, 12, 30, 31, 32, 63, 64, 90}) {
      for (size_t i = 0; i != 6; ++i) {
        const auto needle = RandomText(random, size, letters);
        CheckMarks(pieces, needle, false);
        CheckMarks(pieces, needle, true);
      }
    }
  }
}

TEST(piece_search_test, MarksOfPiecesCutFromTheNeedle) {
  Random random{12};
  for (size_t round = 0; round != 30; ++round) {
    const auto needle = RandomText(random, 2 + random() % 40, 5);
    std::set<std::string> texts;
    for (size_t from = 0; from != needle.size(); ++from) {
      for (size_t size = 1; size <= std::min<size_t>(needle.size() - from, 25);
           ++size) {
        const auto cut = needle.substr(from, size);
        texts.insert(cut);
        texts.insert(cut + RandomText(random, 1 + random() % 5, 5));
        texts.insert(RandomText(random, 1 + random() % 5, 5) + cut);
      }
    }
    const Pieces pieces{texts};
    CheckMarks(pieces, needle, false);
    CheckMarks(pieces, needle, true);
  }
}

TEST(piece_search_test, MarksInSmallPools) {
  for (const auto* const text : {"a", "b", "ab", "ba", "aab"}) {
    const Pieces pieces{{text}};
    for (const auto* const needle : {"a", "b", "ab", "ba", "aa", "aab"}) {
      CheckMarks(pieces, needle, false);
      CheckMarks(pieces, needle, true);
    }
  }
}

}  // namespace

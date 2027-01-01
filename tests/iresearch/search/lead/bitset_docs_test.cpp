////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2017 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <algorithm>
#include <bit>
#include <memory>
#include <random>
#include <roaring/roaring.hh>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/search/count/make.hpp"
#include "iresearch/search/docs/boolean_bitset.hpp"
#include "iresearch/search/docs/boolean_window.hpp"
#include "iresearch/search/fill/bitset_docs.hpp"
#include "iresearch/search/fill/node.hpp"
#include "iresearch/search/fill/walk.hpp"
#include "iresearch/search/lead/bitset_docs.hpp"
#include "iresearch/search/probe/bitset_docs.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/memory.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/string/string.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr auto kBits = irs::detail::BitsetStorage::kBits;

irs::detail::BitsetStorage MakeSet(irs::doc_id_t docs_count,
                                   const std::vector<irs::doc_id_t>& docs) {
  irs::detail::BitsetStorage set{docs_count};
  auto* words = set.Words();
  for (auto doc : docs) {
    EXPECT_TRUE(irs::doc_limits::valid(doc));
    EXPECT_LT(doc, docs_count);
    irs::SetBit(words[doc / kBits], doc % kBits);
  }
  set.Trim();
  return set;
}

irs::detail::FoldPtr MakeShared(irs::doc_id_t docs_count,
                                const std::vector<irs::doc_id_t>& docs,
                                bool index_windows = true) {
  return irs::detail::BitsetStorage::Share(MakeSet(docs_count, docs),
                                           index_windows);
}

irs::probe::BitsetDocs MakeProbe(irs::doc_id_t docs_count,
                                 const std::vector<irs::doc_id_t>& docs) {
  return irs::probe::BitsetDocs{MakeShared(docs_count, docs, false)};
}

uint64_t CountSet(const irs::detail::BitsetStorage& set) {
  return irs::CountBits(set.Words(), set.WordCount());
}

std::vector<irs::doc_id_t> Range(irs::doc_id_t first, irs::doc_id_t last,
                                 irs::doc_id_t step = 1) {
  std::vector<irs::doc_id_t> docs;
  for (auto doc = first; doc <= last; doc += step) {
    docs.emplace_back(doc);
  }
  return docs;
}

class Cursor {
 public:
  explicit Cursor(irs::detail::BitsetStorage&& set)
    : _it{std::make_shared<const irs::detail::BitsetStorage>(std::move(set))} {}

  irs::doc_id_t Value() const noexcept { return _doc; }

  irs::doc_id_t Next() { return _doc = _it.Next(); }

  irs::doc_id_t Seek(irs::doc_id_t target) { return _doc = _it.Seek(target); }

 private:
  irs::lead::BitsetDocs _it;
  irs::doc_id_t _doc = irs::doc_limits::kInvalid;
};

std::vector<irs::doc_id_t> Drain(Cursor& it) {
  std::vector<irs::doc_id_t> docs;
  for (auto doc = it.Next(); !irs::doc_limits::eof(doc); doc = it.Next()) {
    docs.emplace_back(doc);
  }
  return docs;
}

// Every document the root emits, driven the way the scan drives it: fixed
// windows of `capacity` rows walked from the segment start to its end.
std::vector<irs::doc_id_t> Emit(irs::docs::Root& root, uint32_t capacity,
                                irs::doc_id_t docs_count) {
  std::vector<irs::doc_id_t> out(capacity + irs::doc_limits::kDocsSlack);
  std::vector<irs::doc_id_t> docs;
  const auto end = docs_count;
  for (auto min = irs::doc_limits::kMin; min < end; min += capacity) {
    const auto max = std::min<irs::doc_id_t>(min + capacity, end);
    const auto n = root.Run(min, max, out.data());
    EXPECT_LE(n, max - min);
    docs.insert(docs.end(), out.begin(), out.begin() + n);
  }
  return docs;
}

// A fill node over a set, counting the windows it was asked to open. What a
// `LazyBitset` is filled from is a clause; this one is a set that already
// knows every answer, so what the count proves is how far the questions
// reached and not what they found.
class WindowFill : public irs::fill::Node {
 public:
  WindowFill(irs::detail::BitsetStorage&& set, size_t& windows) noexcept
    : _set{std::move(set)}, _windows{windows} {}

  irs::doc_id_t FillOr(irs::doc_id_t min, irs::doc_id_t max,
                       uint64_t* IRS_RESTRICT mask) final {
    ++_windows;
    return _set.FillOr(min, max, mask);
  }

  irs::doc_id_t FillAndNot(irs::doc_id_t min, irs::doc_id_t max,
                           uint64_t* IRS_RESTRICT mask) final {
    ++_windows;
    return _set.FillAndNot(min, max, mask);
  }

 private:
  irs::fill::BitsetDocs _set;
  size_t& _windows;
};

}  // namespace

TEST(bitset_docs_test, walk_lead_first_window) {
  const std::vector<irs::doc_id_t> expected{5, 10, 4100};
  irs::docs::BooleanWindow<irs::fill::WalkDocs<irs::lead::BitsetDocs>,
                           irs::utils::Empty, irs::utils::Empty,
                           irs::utils::Empty>
    root{std::piecewise_construct,
         std::forward_as_tuple(MakeShared(4200, expected)),
         std::forward_as_tuple(), std::forward_as_tuple(),
         std::forward_as_tuple()};
  ASSERT_EQ(expected, Emit(root, irs::doc_limits::kMinCapacity, 4200));
}

TEST(bitset_lead_test, advance) {
  // empty segment
  {
    auto set = MakeSet(0, {});
    ASSERT_EQ(0, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // non-empty segment holding nothing
  {
    auto set = MakeSet(13, {});
    ASSERT_EQ(0, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // dense
  {
    const auto expected = Range(0, 72);
    auto set = MakeSet(73, expected);
    ASSERT_EQ(73, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_EQ(expected, Drain(it));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }

  // sparse: every second document
  {
    const auto expected = Range(1, 175, 2);
    auto set = MakeSet(176, expected);
    ASSERT_EQ(88, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_EQ(expected, Drain(it));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }

  // sparse with a dense region
  {
    auto expected = Range(64, 126);
    expected.emplace_back(191);
    auto set = MakeSet(192, expected);
    ASSERT_EQ(64, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_EQ(expected, Drain(it));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }

  // sparse with a sparse region
  {
    const std::vector<irs::doc_id_t> expected{71,  74,  82,  86,  93,
                                              101, 103, 113, 121, 126};
    auto set = MakeSet(173, expected);
    ASSERT_EQ(10, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_EQ(expected, Drain(it));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }

  // one document, in the last word
  {
    const std::vector<irs::doc_id_t> expected{185};
    auto set = MakeSet(189, expected);
    ASSERT_EQ(1, CountSet(set));
    Cursor it{std::move(set)};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_EQ(expected, Drain(it));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }
}

TEST(bitset_lead_test, seek) {
  // empty segment
  {
    Cursor it{MakeSet(0, {})};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(1)));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // non-empty segment holding nothing
  {
    Cursor it{MakeSet(13, {})};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(1)));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));

    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }

  // dense, ascending targets
  {
    Cursor it{MakeSet(173, Range(0, 172))};
    ASSERT_FALSE(irs::doc_limits::valid(it.Value()));

    for (irs::doc_id_t expected = 0; expected < 173; ++expected) {
      ASSERT_EQ(expected, it.Seek(expected));
      ASSERT_EQ(expected, it.Value());
    }
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // dense, a target at or below where it stands is where it stays
  {
    Cursor it{MakeSet(173, Range(0, 172))};

    ASSERT_EQ(100, it.Seek(100));
    for (irs::doc_id_t target = 100; target >= 0; --target) {
      ASSERT_EQ(100, it.Seek(target));
      ASSERT_EQ(100, it.Value());
    }
    ASSERT_EQ(101, it.Next());
  }

  // dense, seek past the last document
  {
    Cursor it{MakeSet(173, Range(0, 172))};
    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(173)));
  }

  // dense, seek to the last document
  {
    Cursor it{MakeSet(173, Range(0, 172))};
    ASSERT_EQ(172, it.Seek(172));
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
  }

  // dense, seek to 'eof'
  {
    Cursor it{MakeSet(173, Range(0, 172))};
    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(irs::doc_limits::kEOF)));
  }

  // dense, seek before the first document
  {
    Cursor it{MakeSet(173, Range(0, 172))};
    ASSERT_FALSE(irs::doc_limits::valid(it.Seek(irs::doc_limits::kInvalid)));
    ASSERT_EQ(0, it.Next());
  }

  // sparse: a target on a document nobody holds lands on the next one
  {
    Cursor it{MakeSet(176, Range(1, 175, 2))};

    ASSERT_EQ(1, it.Seek(1));
    for (irs::doc_id_t expected = 3; expected < 176; expected += 2) {
      ASSERT_EQ(expected, it.Seek(expected - 1));
      ASSERT_EQ(expected, it.Value());
      ASSERT_EQ(expected, it.Seek(expected));
      ASSERT_EQ(expected, it.Value());
    }
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // sparse, a target at or below where it stands is where it stays
  {
    Cursor it{MakeSet(176, Range(1, 175, 2))};

    ASSERT_EQ(101, it.Seek(100));
    for (irs::doc_id_t target = 101; target != 0; --target) {
      ASSERT_EQ(101, it.Seek(target));
      ASSERT_EQ(101, it.Value());
    }
    ASSERT_EQ(103, it.Next());
  }

  // sparse with a dense region
  {
    Cursor it{MakeSet(173, Range(64, 126))};

    const std::vector<std::pair<irs::doc_id_t, irs::doc_id_t>> seeks{
      {64, 43},
      {64, 43},
      {64, 64},
      {68, 68},
      {78, 78},
      {irs::doc_limits::kEOF, 128},
      {irs::doc_limits::kEOF, irs::doc_limits::kEOF}};

    for (auto& [expected, target] : seeks) {
      ASSERT_EQ(expected, it.Seek(target));
      ASSERT_EQ(expected, it.Value());
    }
  }

  // sparse with a sparse region
  {
    Cursor it{MakeSet(173, {71, 74, 82, 86, 93, 101, 103, 113, 121, 126})};

    const std::vector<std::pair<irs::doc_id_t, irs::doc_id_t>> seeks{
      {71, 70},
      {74, 72},
      {126, 125},
      {irs::doc_limits::kEOF, 128},
      {irs::doc_limits::kEOF, irs::doc_limits::kEOF}};

    for (auto& [expected, target] : seeks) {
      ASSERT_EQ(expected, it.Seek(target));
      ASSERT_EQ(expected, it.Value());
    }
  }

  // a target past the last document of the last word
  {
    Cursor it{MakeSet(189, {71, 121, 182, 186})};
    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(187)));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  {
    Cursor it{MakeSet(189, {71, 121, 182, 186})};
    ASSERT_EQ(186, it.Seek(186));
    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(187)));
  }

  {
    Cursor it{MakeSet(189, {71, 121, 182, 186})};
    ASSERT_EQ(182, it.Seek(181));
    ASSERT_EQ(186, it.Seek(186));
    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(187)));
  }

  // a target that crosses two empty words
  {
    Cursor it{MakeSet(189, {185})};
    ASSERT_EQ(185, it.Seek(2));
    ASSERT_TRUE(irs::doc_limits::eof(it.Seek(187)));
  }
}

TEST(bitset_lead_test, seek_advance) {
  constexpr irs::doc_id_t kSteps = 5;

  // dense
  {
    Cursor it{MakeSet(173, Range(0, 172))};

    for (irs::doc_id_t target = 0; target < 173; target += kSteps + 1) {
      ASSERT_EQ(target, it.Seek(target));
      ASSERT_EQ(target, it.Value());

      for (irs::doc_id_t j = 1; j <= kSteps && !irs::doc_limits::eof(it.Next());
           ++j) {
        ASSERT_EQ(target + j, it.Value());
      }
    }
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // dense, a target below where it stands leaves the walk where it was
  {
    Cursor it{MakeSet(173, Range(0, 172))};

    ASSERT_EQ(50, it.Seek(50));
    for (irs::doc_id_t j = 1; j <= kSteps; ++j) {
      ASSERT_EQ(50 + j, it.Next());
    }
    ASSERT_EQ(50 + kSteps, it.Seek(3));
    ASSERT_EQ(50 + kSteps + 1, it.Next());
  }

  // sparse: every second document
  {
    Cursor it{MakeSet(176, Range(1, 175, 2))};

    ASSERT_EQ(1, it.Seek(1));
    for (irs::doc_id_t target = 3; target <= 176; target += 2 * (kSteps + 1)) {
      ASSERT_EQ(target, it.Seek(target - 1));
      ASSERT_EQ(target, it.Value());

      for (irs::doc_id_t j = 1; j <= kSteps && !irs::doc_limits::eof(it.Next());
           ++j) {
        ASSERT_EQ(target + 2 * j, it.Value());
      }
    }
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }

  // sparse with a sparse region
  {
    Cursor it{
      MakeSet(189, {71, 74, 82, 86, 93, 101, 103, 113, 121, 126, 182, 186})};

    ASSERT_EQ(71, it.Seek(68));
    ASSERT_EQ(74, it.Next());
    ASSERT_EQ(82, it.Next());
    ASSERT_EQ(86, it.Next());
    ASSERT_EQ(182, it.Seek(181));
    ASSERT_EQ(186, it.Next());
    ASSERT_TRUE(irs::doc_limits::eof(it.Next()));
    ASSERT_TRUE(irs::doc_limits::eof(it.Value()));
  }
}

// A probe asks whether the node holds one document rather than walking to the
// next one it does. It answers out of the target's own word: the document
// itself when it is held, otherwise the next one that word holds, and the
// first document of the next word when it holds none at all. So an answer
// above the target is a bound and not necessarily a match -- what it
// guarantees is that nothing between the two is held.
TEST(bitset_probe_test, probe) {
  // empty segment
  {
    auto it = MakeProbe(0, {});
    ASSERT_TRUE(irs::doc_limits::eof(it.Probe(1)));
  }

  // one document, then the words past it
  {
    auto it = MakeProbe(128, {7});
    ASSERT_EQ(7, it.Probe(7));
    ASSERT_EQ(kBits, it.Probe(8));
    ASSERT_EQ(2 * kBits, it.Probe(kBits));
    ASSERT_TRUE(irs::doc_limits::eof(it.Probe(2 * kBits)));
  }

  // a miss inside the word answers with the next document that word holds
  {
    auto it = MakeProbe(128, {3, 7, 13, 30});
    ASSERT_EQ(7, it.Probe(7));
    ASSERT_EQ(13, it.Probe(8));
    ASSERT_EQ(30, it.Probe(14));
    ASSERT_EQ(kBits, it.Probe(31));
  }

  // nothing is remembered: the same question has the same answer
  {
    auto it = MakeProbe(128, {1, 5, 17});
    for (int i = 0; i != 8; ++i) {
      ASSERT_EQ(5, it.Probe(5));
      ASSERT_EQ(5, it.Probe(2));
      ASSERT_EQ(17, it.Probe(17));
      ASSERT_EQ(1, it.Probe(1));
    }
  }

  // bit zero of the second word: the widest shift the hit path takes
  {
    auto it = MakeProbe(192, {1, 64, 65, 90});
    ASSERT_EQ(1, it.Probe(1));
    ASSERT_EQ(64, it.Probe(64));
    ASSERT_EQ(65, it.Probe(65));
    ASSERT_EQ(90, it.Probe(66));
    ASSERT_EQ(2 * kBits, it.Probe(91));
  }

  // bit sixty-three of the first word, hit and miss
  {
    auto it = MakeProbe(192, {1, 63, 64, 65});
    ASSERT_EQ(63, it.Probe(63));
    ASSERT_EQ(64, it.Probe(64));
  }
  {
    auto it = MakeProbe(192, {1, 60, 64});
    ASSERT_EQ(60, it.Probe(60));
    ASSERT_EQ(kBits, it.Probe(63));
    ASSERT_EQ(64, it.Probe(64));
  }

  // consecutive documents of one word
  {
    auto it = MakeProbe(128, {5, 12, 13, 25});
    ASSERT_EQ(5, it.Probe(5));
    ASSERT_EQ(12, it.Probe(12));
    ASSERT_EQ(13, it.Probe(13));
    ASSERT_EQ(25, it.Probe(25));
  }

  // a miss at one document, a hit at the next
  {
    auto it = MakeProbe(128, {1, 5, 6, 50});
    ASSERT_EQ(5, it.Probe(4));
    ASSERT_EQ(5, it.Probe(5));
    ASSERT_EQ(6, it.Probe(6));
    ASSERT_EQ(50, it.Probe(7));
  }

  // a word holding nothing is stepped over one word at a time
  {
    auto it = MakeProbe(256, {3, 200});
    ASSERT_EQ(3, it.Probe(3));
    ASSERT_EQ(2 * kBits, it.Probe(100));
    ASSERT_EQ(3 * kBits, it.Probe(2 * kBits));
    ASSERT_EQ(200, it.Probe(3 * kBits));
  }

  // the first row of a segment is a match only when the set holds it
  {
    ASSERT_EQ(0, MakeProbe(128, {0, 9}).Probe(0));
    ASSERT_EQ(9, MakeProbe(128, {9}).Probe(0));
    ASSERT_EQ(kBits, MakeProbe(128, {70}).Probe(0));
  }

  // past every document, and then past every word
  {
    auto it = MakeProbe(128, {1, 50, 90});
    ASSERT_EQ(90, it.Probe(90));
    ASSERT_EQ(2 * kBits, it.Probe(91));
    ASSERT_TRUE(irs::doc_limits::eof(it.Probe(2 * kBits)));
  }

  // a word holding every document
  {
    auto it = MakeProbe(128, Range(1, 63));
    for (irs::doc_id_t target = 1; target != kBits; ++target) {
      ASSERT_EQ(target, it.Probe(target));
    }
  }

  // a word holding every second document
  {
    auto it = MakeProbe(128, Range(2, 126, 2));
    ASSERT_EQ(2, it.Probe(2));
    ASSERT_EQ(4, it.Probe(3));
    ASSERT_EQ(4, it.Probe(4));
    ASSERT_EQ(6, it.Probe(5));
    ASSERT_EQ(64, it.Probe(64));
    ASSERT_EQ(66, it.Probe(66));
  }
}

// The two guarantees a bound has to keep, over every target of a segment:
// it never stands below the target, and it never stands above the document
// the node would have walked to.
TEST(bitset_probe_test, never_skips_a_document) {
  constexpr irs::doc_id_t kDocs = 192;
  const std::vector<irs::doc_id_t> docs{1,  5,   9,   13,  64,
                                        68, 100, 127, 130, 180};

  const auto reference = MakeSet(kDocs, docs);
  auto it = MakeProbe(kDocs, docs);

  for (irs::doc_id_t target = 0; target <= kDocs; ++target) {
    const auto next = irs::detail::NextBit(reference, target);
    const auto bound = it.Probe(target);

    ASSERT_GE(bound, target);
    ASSERT_LE(bound, next);
    if (std::binary_search(docs.begin(), docs.end(), target)) {
      ASSERT_EQ(target, bound);
    }
    if (std::binary_search(docs.begin(), docs.end(), bound)) {
      ASSERT_EQ(next, bound);
    }
  }
}

TEST(bitset_probe_test, a_plan_of_a_part_gets_the_next_document) {
  constexpr auto kWindow = irs::detail::kWindowDocs;
  constexpr auto kDocs = 200 * kWindow;
  const std::vector<std::vector<irs::doc_id_t>> sets{
    {},
    {0},
    {3, 2 * kWindow + 70, 150 * kWindow},
    {kWindow - 1, kWindow, 70 * kWindow + 5, kDocs - 1},
    Range(40 * kBits + 7, 40 * kWindow, 97),
  };
  const auto set = MakeShared(kDocs, {3, 150 * kWindow});
  ASSERT_EQ(kBits, irs::probe::BitsetDocs{set}.Probe(4));
  const irs::detail::FoldReachScope part{kWindow};
  ASSERT_EQ(150 * kWindow, irs::probe::BitsetDocs{set}.Probe(4));
  ASSERT_EQ(kBits, MakeProbe(kDocs, {3, 150 * kWindow}).Probe(4));
  for (const auto& docs : sets) {
    const auto reference = MakeSet(kDocs, docs);
    irs::probe::BitsetDocs it{MakeShared(kDocs, docs)};
    for (irs::doc_id_t target = 1; target < kDocs; target += 13) {
      ASSERT_EQ(irs::detail::NextBit(reference, target), it.Probe(target));
    }
    for (const auto doc : docs) {
      ASSERT_EQ(doc, it.Probe(doc));
    }
    ASSERT_TRUE(irs::doc_limits::eof(it.Probe(kDocs)));
  }
}

TEST(bitset_fill_test, fill_or) {
  irs::fill::BitsetDocs it{MakeSet(192, {3, 70, 130})};

  uint64_t mask[2]{};
  ASSERT_EQ(130, it.FillOr(1, 100, mask));
  EXPECT_TRUE(irs::CheckBit(mask[0], 3 - 1));
  EXPECT_TRUE(irs::CheckBit(mask[1], 70 - 1 - kBits));
  EXPECT_EQ(2, std::popcount(mask[0]) + std::popcount(mask[1]));

  // The window it already stands past is not opened again.
  mask[0] = 0;
  mask[1] = 0;
  ASSERT_EQ(130, it.FillOr(100, 130, mask));
  EXPECT_EQ(0, std::popcount(mask[0]) + std::popcount(mask[1]));
}

TEST(bitset_fill_test, fill_and_not) {
  irs::fill::BitsetDocs it{MakeSet(192, {3, 70, 130})};

  uint64_t mask[2]{~uint64_t{0}, ~uint64_t{0}};
  ASSERT_EQ(130, it.FillAndNot(1, 129, mask));
  EXPECT_FALSE(irs::CheckBit(mask[0], 3 - 1));
  EXPECT_FALSE(irs::CheckBit(mask[1], 70 - 1 - kBits));
  EXPECT_EQ(2 * kBits - 2, std::popcount(mask[0]) + std::popcount(mask[1]));
}

TEST(bitset_fill_test, window_past_the_end) {
  irs::fill::BitsetDocs fill_or{MakeSet(100, {3, 70})};
  uint64_t mask[2]{};
  ASSERT_TRUE(irs::doc_limits::eof(fill_or.FillOr(129, 257, mask)));
  EXPECT_EQ(0, std::popcount(mask[0]) + std::popcount(mask[1]));

  irs::fill::BitsetDocs fill_and_not{MakeSet(100, {3, 70})};
  uint64_t keep[2]{~uint64_t{0}, ~uint64_t{0}};
  ASSERT_TRUE(irs::doc_limits::eof(fill_and_not.FillAndNot(129, 257, keep)));
  EXPECT_EQ(2 * kBits, std::popcount(keep[0]) + std::popcount(keep[1]));
}

TEST(bitset_fill_test, shared_set) {
  const auto set = MakeShared(192, {3, 70, 130});
  irs::fill::BitsetDocs own{MakeSet(192, {3, 70, 130})};
  irs::fill::BitsetDocs shared{set};
  EXPECT_NE(nullptr, own.Folded());
  EXPECT_EQ(nullptr, shared.Folded());

  uint64_t mask[2]{};
  ASSERT_EQ(130, shared.FillOr(1, 100, mask));
  EXPECT_TRUE(irs::CheckBit(mask[0], 3 - 1));
  EXPECT_TRUE(irs::CheckBit(mask[1], 70 - 1 - kBits));
  EXPECT_EQ(2, std::popcount(mask[0]) + std::popcount(mask[1]));

  irs::fill::BitsetDocs excluded{set};
  uint64_t keep[2]{~uint64_t{0}, ~uint64_t{0}};
  ASSERT_EQ(130, excluded.FillAndNot(1, 129, keep));
  EXPECT_FALSE(irs::CheckBit(keep[0], 3 - 1));
  EXPECT_FALSE(irs::CheckBit(keep[1], 70 - 1 - kBits));
  EXPECT_EQ(2 * kBits - 2, std::popcount(keep[0]) + std::popcount(keep[1]));
  EXPECT_EQ(3, CountSet(*set));
}

TEST(bitset_docs_test, run) {
  // one batch, and then nothing
  {
    const std::vector<irs::doc_id_t> expected{3, 70, 130, 4095};
    irs::docs::BooleanBitset root{MakeShared(4096, expected)};
    ASSERT_EQ(expected, Emit(root, irs::doc_limits::kMinCapacity, 4096));
  }

  // more documents than one batch holds: a word is never split across two
  {
    const auto expected = Range(0, 299);
    irs::docs::BooleanBitset root{MakeShared(300, expected)};
    ASSERT_EQ(expected, Emit(root, irs::doc_limits::kMinCapacity, 300));
  }

  // a segment holding nothing
  {
    irs::docs::BooleanBitset root{MakeShared(300, {})};
    ASSERT_TRUE(Emit(root, irs::doc_limits::kMinCapacity, 300).empty());
  }
}

TEST(bitset_docs_test, run_across_dense_sparse_and_empty_words) {
  constexpr irs::doc_id_t kDocs = 20000;
  auto expected = Range(0, 4200);
  for (const auto doc : Range(4300, 9000, 301)) {
    expected.push_back(doc);
  }
  for (const auto doc : Range(15000, 15500)) {
    expected.push_back(doc);
  }
  expected.push_back(kDocs - 1);
  for (const uint32_t capacity : {uint32_t{kDocs}, uint32_t{5000},
                                  uint32_t{irs::doc_limits::kMinCapacity}}) {
    irs::docs::BooleanBitset root{MakeShared(kDocs, expected)};
    ASSERT_EQ(expected, Emit(root, capacity, kDocs)) << capacity;
  }
}

// What a count's root reduces to once its buckets are folded.
TEST(bitset_count_test, count) {
  ASSERT_EQ(0, CountSet(MakeSet(0, {})));
  ASSERT_EQ(0, CountSet(MakeSet(13, {})));
  ASSERT_EQ(73, CountSet(MakeSet(73, Range(0, 72))));
  ASSERT_EQ(88, CountSet(MakeSet(176, Range(1, 175, 2))));
  ASSERT_EQ(1, CountSet(MakeSet(189, {185})));
  ASSERT_EQ(4, CountSet(MakeSet(256, {1, 64, 130, 255})));
}

// A holder that is interrogated rather than swept fills only as far as the
// question that needs it, and the windows the clause holds nothing in are
// never opened.
TEST(lazy_bitset_test, fills_only_as_far_as_asked) {
  constexpr irs::doc_id_t kDocs = 10000;
  const std::vector<irs::doc_id_t> docs{3, 5000, 9000};

  size_t windows = 0;
  irs::detail::LazyBitset set{
    std::make_unique<WindowFill>(MakeSet(kDocs, docs), windows), kDocs,
    irs::MakeGenericDocsMask(nullptr)};

  ASSERT_EQ(0, windows);
  ASSERT_EQ(irs::doc_limits::kMin, set.Filled());
  ASSERT_EQ(kDocs, set.End());

  ASSERT_TRUE(set.Contains(3));
  ASSERT_EQ(1, windows);
  ASSERT_EQ(irs::detail::kWindowDocs, set.Filled());

  // Already decided, so nothing is filled to answer it.
  ASSERT_FALSE(set.Contains(7));
  ASSERT_EQ(1, windows);

  ASSERT_TRUE(set.Contains(5000));
  ASSERT_EQ(2, windows);
  ASSERT_EQ(2 * irs::detail::kWindowDocs, set.Filled());

  // A probe that finds nothing in what is decided fills on, and what it
  // reaches is coherent afterwards.
  ASSERT_EQ(9000, set.Probe(5001));
  ASSERT_EQ(3, windows);
  ASSERT_EQ(kDocs, set.Filled());

  ASSERT_TRUE(set.Contains(9000));
  ASSERT_FALSE(set.Contains(8999));
  ASSERT_EQ(3, windows);
  ASSERT_TRUE(irs::doc_limits::eof(set.Probe(9001)));
}

// A window the clause holds nothing in is never opened: the fill says where
// it stands next, and the fold starts again there.
TEST(lazy_bitset_test, skips_the_windows_it_holds_nothing_in) {
  constexpr irs::doc_id_t kDocs = 10000;
  const std::vector<irs::doc_id_t> docs{3, 9000};

  size_t windows = 0;
  irs::detail::LazyBitset set{
    std::make_unique<WindowFill>(MakeSet(kDocs, docs), windows), kDocs,
    irs::MakeGenericDocsMask(nullptr)};

  // The segment spans three windows, the middle one holds nothing, and two
  // fills answer a probe that crosses all three.
  ASSERT_EQ(9000, set.Probe(4));
  ASSERT_EQ(2, windows);
  ASSERT_EQ(kDocs, set.Filled());

  ASSERT_TRUE(set.Contains(3));
  ASSERT_TRUE(set.Contains(9000));
  ASSERT_FALSE(set.Contains(5000));
  ASSERT_EQ(2, windows);
}

TEST(lazy_bitset_test, unfilled_windows_read_empty_over_reused_memory) {
  constexpr irs::doc_id_t kDocs = 100000;
  const std::vector<irs::doc_id_t> docs{3, 60000};

  size_t windows = 0;
  auto node = std::make_unique<WindowFill>(MakeSet(kDocs, docs), windows);
  {
    irs::detail::BitsetStorage dirty{kDocs, irs::memory::kAllocateOnly};
    std::fill_n(dirty.Words(), dirty.Alloc(), ~uint64_t{0});
  }
  irs::detail::LazyBitset set{std::move(node), kDocs,
                              irs::MakeGenericDocsMask(nullptr)};

  ASSERT_EQ(60000, set.Probe(4));
  for (irs::doc_id_t doc = irs::doc_limits::kMin; doc < kDocs; ++doc) {
    ASSERT_EQ(doc == 3 || doc == 60000, set.Contains(doc)) << doc;
  }
  ASSERT_EQ(uint64_t{2}, set.Count());
}

TEST(lazy_bitset_test, skipped_windows_read_empty_over_reused_memory) {
  constexpr irs::doc_id_t kDocs = 100000;
  const std::vector<irs::doc_id_t> docs{3, 20000, 70000};

  size_t windows = 0;
  auto node = std::make_unique<WindowFill>(MakeSet(kDocs, docs), windows);
  {
    irs::detail::BitsetStorage dirty{kDocs, irs::memory::kAllocateOnly};
    std::fill_n(dirty.Words(), dirty.Alloc(), ~uint64_t{0});
  }
  irs::detail::LazyBitset set{std::move(node), kDocs,
                              irs::MakeGenericDocsMask(nullptr)};

  set.SkipTo(50000);
  ASSERT_EQ(70000, set.Probe(50000));
  for (irs::doc_id_t doc = 50000; doc < kDocs; ++doc) {
    ASSERT_EQ(doc == 70000, set.Contains(doc)) << doc;
  }
}

// Windows the clause holds nothing in read empty without being opened, before
// a skip and after it.
TEST(lazy_bitset_test, gaps_and_skips_read_empty_over_reused_memory) {
  constexpr irs::doc_id_t kDocs = 100000;
  const std::vector<irs::doc_id_t> docs{3, 20000, 20001, 70000, 99999};

  size_t windows = 0;
  auto node = std::make_unique<WindowFill>(MakeSet(kDocs, docs), windows);
  {
    irs::detail::BitsetStorage dirty{kDocs, irs::memory::kAllocateOnly};
    std::fill_n(dirty.Words(), dirty.Alloc(), ~uint64_t{0});
  }
  irs::detail::LazyBitset set{std::move(node), kDocs,
                              irs::MakeGenericDocsMask(nullptr)};

  ASSERT_EQ(20000, set.Probe(4));
  ASSERT_EQ(2, windows);
  ASSERT_EQ(irs::detail::BitsetStorage::WindowMin(70000), set.Filled());
  ASSERT_FALSE(set.Contains(50000));
  ASSERT_TRUE(set.Contains(20001));
  ASSERT_FALSE(set.Contains(20002));
  ASSERT_EQ(2, windows);
  ASSERT_EQ(20001, set.Probe(20001, 30000));
  ASSERT_TRUE(irs::doc_limits::eof(set.Probe(20002, 60000)));
  ASSERT_EQ(2, windows);

  set.SkipTo(60000);
  ASSERT_FALSE(set.Contains(60000));
  ASSERT_EQ(2, windows);
  ASSERT_EQ(70000, set.Probe(60000));
  ASSERT_EQ(3, windows);
  for (irs::doc_id_t doc = 60000; doc < kDocs; ++doc) {
    ASSERT_EQ(doc == 70000 || doc == 99999, set.Contains(doc)) << doc;
  }
}

namespace {

irs::DocumentMaskBuilder MakeBuilder(const std::vector<irs::doc_id_t>& docs) {
  irs::DocumentMaskBuilder mask;
  for (auto doc : docs) {
    mask.Add(doc);
  }
  return mask;
}

irs::DocumentMask MakeMask(const std::vector<irs::doc_id_t>& docs) {
  return MakeBuilder(docs).Finish();
}

irs::GenericDocsMask ProbeOver(const irs::DocumentMask* mask) {
  return irs::MakeGenericDocsMask(mask);
}

}  // namespace

TEST(docs_mask_test, probe_answers_out_of_the_targets_own_word) {
  const auto removals = MakeMask({3, 64, 4999});
  auto probe = ProbeOver(&removals);

  // A hit answers with the target itself; a miss answers with a bound saying
  // nothing between it and the target is deleted, not with the next deletion.
  ASSERT_EQ(3, probe.Probe(1));
  ASSERT_EQ(3, probe.Probe(3));
  ASSERT_EQ(64, probe.Probe(4));
  ASSERT_EQ(64, probe.Probe(64));
  const auto bound = probe.Probe(65);
  ASSERT_LT(65, bound);
  ASSERT_GE(4999, bound);
  ASSERT_EQ(4999, probe.Probe(4993));
  ASSERT_LT(5000, probe.Probe(5000));
  ASSERT_TRUE(irs::doc_limits::eof(probe.Probe(100000)));
}

TEST(docs_mask_test, probe_is_stateless_under_arbitrary_order) {
  const auto removals = MakeMask({3, 64, 4999});
  auto probe = ProbeOver(&removals);

  ASSERT_EQ(4999, probe.Probe(4999));
  ASSERT_EQ(3, probe.Probe(1));
  ASSERT_EQ(64, probe.Probe(64));
  ASSERT_EQ(4999, probe.Probe(4999));
}

TEST(docs_mask_test, probe_without_removals_excludes_nothing) {
  auto probe = ProbeOver(nullptr);

  ASSERT_TRUE(irs::doc_limits::eof(probe.Probe(1)));
  ASSERT_TRUE(irs::doc_limits::eof(probe.Probe(10000)));
}

TEST(docs_mask_test, fill_sets_deleted_bits_in_a_window) {
  const auto removals = MakeMask({1, 3, 64, 127, 128});
  auto fill = irs::MakeGenericDocsMask(&removals);

  uint64_t words[3]{};
  const auto next = fill.FillOr(1, 1 + 3 * kBits, words);

  ASSERT_TRUE(irs::CheckBit(words[0], 0));
  ASSERT_FALSE(irs::CheckBit(words[0], 1));
  ASSERT_TRUE(irs::CheckBit(words[0], 2));
  ASSERT_TRUE(irs::CheckBit(words[0], 63));
  ASSERT_TRUE(irs::CheckBit(words[1], 62));
  ASSERT_TRUE(irs::CheckBit(words[1], 63));
  ASSERT_EQ(0, words[2]);
  ASSERT_TRUE(irs::doc_limits::eof(next));
}

TEST(docs_mask_test, clear_empties_a_reusable_mask) {
  auto mask = MakeBuilder({1, 64, 4999});
  ASSERT_FALSE(mask.Empty());

  mask.Clear();

  ASSERT_TRUE(mask.Empty());
  ASSERT_EQ(0, mask.Count());

  ASSERT_TRUE(mask.Add(7));
  ASSERT_FALSE(mask.Add(7));
  ASSERT_EQ(1, mask.Count());
  const auto finished = std::move(mask).Finish();
  ASSERT_FALSE(finished.Contains(64));
  ASSERT_TRUE(finished.Contains(7));
}

TEST(docs_mask_test, finish_releases_an_all_zero_mask) {
  auto builder = MakeBuilder({1, 4999});
  builder.Clear();

  const auto mask = std::move(builder).Finish();

  ASSERT_TRUE(mask.Empty());
  ASSERT_EQ(0, mask.ByteCapacity());
  ASSERT_FALSE(mask.Contains(1));
}

TEST(docs_mask_test, fill_agrees_with_probe_across_windows) {
  std::vector<irs::doc_id_t> docs;
  for (irs::doc_id_t doc = 1; doc < 20000; ++doc) {
    if (doc % 7 == 0 || doc % 13 == 0 || (doc >= 8000 && doc < 9000)) {
      docs.push_back(doc);
    }
  }
  const auto removals = MakeMask(docs);

  auto fill = irs::MakeGenericDocsMask(&removals);
  auto probe = ProbeOver(&removals);

  constexpr uint32_t kWords = 64;
  constexpr irs::doc_id_t kSpan = kWords * kBits;
  for (irs::doc_id_t base = 1; base < 1 + 4 * kSpan; base += kSpan) {
    std::vector<uint64_t> words(kWords, 0);
    fill.FillOr(base, base + kSpan, words.data());

    for (uint32_t w = 0; w != kWords; ++w) {
      for (uint32_t bit = 0; bit != kBits; ++bit) {
        const auto doc = static_cast<irs::doc_id_t>(base + w * kBits + bit);
        const bool excluded = probe.Probe(doc) == doc;
        ASSERT_EQ(excluded, irs::CheckBit(words[w], bit)) << "doc " << doc;
      }
    }
  }
}

TEST(docs_mask_test, and_not_agrees_with_fill_across_chunks) {
  std::vector<irs::doc_id_t> docs;
  for (irs::doc_id_t doc = 1; doc < 300000; ++doc) {
    if ((doc < 65536 && doc % 97 == 0) ||
        (doc >= 65536 && doc < 131072 && doc % 3 == 0) ||
        (doc >= 140000 && doc < 150000) || doc == 131072 || doc == 196607) {
      docs.push_back(doc);
    }
  }
  const auto removals = MakeMask(docs);
  constexpr uint32_t kWords = 64;
  constexpr irs::doc_id_t kSpan = kWords * kBits;

  const auto expect = [&](irs::doc_id_t min, irs::doc_id_t max) {
    auto fill = irs::MakeGenericDocsMask(&removals);
    std::vector<uint64_t> words((max - min + kBits - 1) / kBits, ~uint64_t{0});
    for (auto base = min; base < max; base += kSpan) {
      const auto stop = std::min(base + kSpan, max);
      std::vector<uint64_t> dead(kWords, 0);
      fill.FillOr(base, stop, dead.data());
      const auto first = (base - min) / kBits;
      for (uint32_t w = 0; w != (stop - base + kBits - 1) / kBits; ++w) {
        words[first + w] &= ~dead[w];
      }
    }
    return words;
  };

  for (const auto [min, max] :
       {std::pair<irs::doc_id_t, irs::doc_id_t>{1, 1 + 5000 * kBits},
        {1 + 1000 * kBits, 1 + 4000 * kBits + 17},
        {65537, 131137}}) {
    auto fill = irs::MakeGenericDocsMask(&removals);
    std::vector<uint64_t> words((max - min + kBits - 1) / kBits, ~uint64_t{0});
    fill.Remove(min, max, words.data());
    const auto expected = expect(min, max);
    ASSERT_EQ(expected, words) << "range [" << min << ", " << max << ")";

    auto bulk = irs::MakeGenericDocsMask(&removals);
    std::vector<uint64_t> filled(words.size(), 0);
    bulk.FillOr(min, max, filled.data());
    for (size_t w = 0; w != filled.size(); ++w) {
      const auto used = std::min<uint64_t>(kBits, max - min - w * kBits);
      const auto keep =
        used == kBits ? ~uint64_t{0} : ~uint64_t{0} >> (kBits - used);
      ASSERT_EQ(~expected[w] & keep, filled[w])
        << "word " << w << " of [" << min << ", " << max << ")";
    }
  }
}

namespace {

constexpr irs::doc_id_t kInterleavedEnd = 6 * 65536;

template<typename Mask>
void CheckInterleaved(Mask docs_mask, const std::vector<bool>& masked,
                      uint64_t seed) {
  const auto is_masked = [&](irs::doc_id_t doc) {
    return doc < kInterleavedEnd && masked[doc];
  };
  const auto none_masked = [&](irs::doc_id_t from, irs::doc_id_t to) {
    for (auto doc = from; doc < std::min(to, kInterleavedEnd); ++doc) {
      if (is_masked(doc)) {
        return false;
      }
    }
    return true;
  };
  const auto check_probe = [&](irs::doc_id_t doc, irs::doc_id_t got) {
    if (is_masked(doc)) {
      ASSERT_EQ(doc, got) << "probe " << doc;
    } else {
      ASSERT_LT(doc, got) << "probe " << doc;
      ASSERT_TRUE(none_masked(doc, got)) << "probe " << doc << " -> " << got;
    }
  };
  const auto check_doc = [&](irs::doc_id_t doc, uint32_t op) {
    switch (op) {
      case 0:
        check_probe(doc, docs_mask.Probe(doc));
        break;
      case 1:
        ASSERT_EQ(is_masked(doc), docs_mask.Test(doc)) << "test " << doc;
        break;
      case 2: {
        const auto span = docs_mask.NextSpan(doc);
        check_probe(doc, span.first);
        if (!irs::doc_limits::eof(span.first)) {
          ASSERT_LT(span.first, span.last) << "span " << doc;
          for (auto d = span.first; d < std::min(span.last, kInterleavedEnd);
               ++d) {
            ASSERT_TRUE(is_masked(d)) << "span " << doc << " covers " << d;
          }
        }
        break;
      }
      default: {
        const auto live = docs_mask.NextLive(doc);
        ASSERT_LE(doc, live) << "live " << doc;
        for (auto d = doc; d < std::min(live, kInterleavedEnd); ++d) {
          ASSERT_TRUE(is_masked(d)) << "live " << doc << " skips " << d;
        }
        if (!irs::doc_limits::eof(live)) {
          ASSERT_FALSE(is_masked(live)) << "live " << doc;
        }
        break;
      }
    }
  };

  constexpr irs::doc_id_t kWindow = 64 * kBits;
  std::mt19937_64 rng{seed};
  std::vector<uint64_t> words(64);
  std::vector<uint32_t> live(kWindow + irs::doc_limits::kDocsSlack);
  auto min = irs::doc_limits::kMin;
  while (min < kInterleavedEnd) {
    const auto max = min + kWindow;
    for (auto probes = rng() % 4; probes != 0; --probes) {
      check_doc(static_cast<irs::doc_id_t>(min + rng() % (2 * kWindow)),
                static_cast<uint32_t>(rng() % 4));
      if (testing::Test::HasFatalFailure()) {
        return;
      }
    }
    switch (rng() % 3) {
      case 0: {
        std::fill(words.begin(), words.end(), uint64_t{0});
        const auto next = docs_mask.FillOr(min, max, words.data());
        for (auto doc = min; doc < max; ++doc) {
          const auto offset = doc - min;
          ASSERT_EQ(is_masked(doc),
                    irs::CheckBit(words[offset / kBits], offset % kBits))
            << "fill " << min << " at " << doc;
        }
        check_probe(max, next);
        break;
      }
      case 1: {
        std::fill(words.begin(), words.end(), ~uint64_t{0});
        docs_mask.Remove(min, max, words.data());
        for (auto doc = min; doc < max; ++doc) {
          const auto offset = doc - min;
          ASSERT_EQ(!is_masked(doc),
                    irs::CheckBit(words[offset / kBits], offset % kBits))
            << "remove " << min << " at " << doc;
        }
        break;
      }
      default: {
        const auto count = docs_mask.FillLive(min, kWindow, live.data());
        uint32_t expected = 0;
        for (uint32_t i = 0; i != kWindow; ++i) {
          if (!is_masked(min + i)) {
            ASSERT_LT(expected, count) << "fill live " << min;
            ASSERT_EQ(i, live[expected]) << "fill live " << min;
            ++expected;
          }
        }
        ASSERT_EQ(expected, count) << "fill live " << min;
        break;
      }
    }
    if (testing::Test::HasFatalFailure()) {
      return;
    }
    if (rng() % 8 == 0) {
      check_doc(static_cast<irs::doc_id_t>(1 + rng() % (max - 1)), 0);
    }
    min = max + (rng() % 4 == 0
                   ? kWindow * static_cast<irs::doc_id_t>(1 + rng() % 3)
                   : 0);
  }
}

}  // namespace

TEST(docs_mask_test, one_cursor_serves_interleaved_probes_and_windows) {
  std::mt19937_64 rng{7};
  std::bernoulli_distribution sparse{1.0 / 97};
  std::bernoulli_distribution dense{1.0 / 5};
  const auto masked_by = [&](uint32_t layout, irs::doc_id_t doc) {
    switch (layout) {
      case 0:
        return sparse(rng) || doc % (64 * kBits) == 4 ||
               doc % (64 * kBits) == 5;
      case 1:
        return doc % 1024 < 40;
      default: {
        const auto chunk = doc >> 16;
        return chunk != 0 && chunk != 5 && dense(rng);
      }
    }
  };

  for (const auto [layout, kind] : {std::pair{0u, irs::MaskKind::Arrays},
                                    {1u, irs::MaskKind::Runs},
                                    {2u, irs::MaskKind::Bitsets},
                                    {3u, irs::MaskKind::Mixed},
                                    {4u, irs::MaskKind::Array},
                                    {5u, irs::MaskKind::Run},
                                    {6u, irs::MaskKind::Bitset}}) {
    std::vector<bool> masked(kInterleavedEnd, false);
    irs::DocumentMaskBuilder builder;
    for (auto doc = irs::doc_limits::kMin; doc < kInterleavedEnd; ++doc) {
      const auto chunk_layout = layout == 3 ? (doc >> 16) % 3 : layout % 4;
      if ((layout < 4 || doc >> 16 == 2) && masked_by(chunk_layout, doc)) {
        masked[doc] = true;
        builder.Add(doc);
      }
    }
    const auto mask = std::move(builder).Finish(
      layout % 4 == 2 ? 1 : irs::DocumentMaskBuilder::kCanonical);
    ASSERT_EQ(kind, mask.Kind()) << "layout " << layout;

    for (uint64_t seed = 0; seed != 8; ++seed) {
      irs::ResolveDocsMask(&mask, [&]<irs::DocsMaskType Mask>(Mask docs_mask) {
        CheckInterleaved(std::move(docs_mask), masked, seed);
      });
      ASSERT_FALSE(testing::Test::HasFatalFailure())
        << "layout " << layout << " seed " << seed;
    }
  }
}

TEST(docs_mask_test, mask_round_trips_and_mutates) {
  std::vector<irs::doc_id_t> docs;
  for (irs::doc_id_t doc = 1; doc < 200000; doc += 97) {
    docs.push_back(doc);
  }
  for (irs::doc_id_t doc = 250000; doc < 250100; ++doc) {
    docs.push_back(doc);
  }
  auto mask = MakeMask(docs);

  const auto round_trip = [](const irs::DocumentMask& source) {
    std::string blob(source.FrozenSize(), '\0');
    source.WriteFrozen(blob.data());
    duckdb::MemoryStream in{reinterpret_cast<duckdb::data_ptr_t>(blob.data()),
                            blob.size()};
    return irs::DocumentMask::ReadFrozen(in, blob.size());
  };

  const auto restored = round_trip(mask);
  ASSERT_EQ(mask.Count(), restored.Count());
  for (const auto doc : docs) {
    ASSERT_TRUE(restored.Contains(doc)) << doc;
  }
  ASSERT_FALSE(restored.Contains(2));
  ASSERT_FALSE(restored.Contains(250100));
  ASSERT_TRUE(restored == mask);

  irs::DocumentMaskBuilder builder{mask};
  ASSERT_TRUE(builder.Add(2));
  builder.Merge(MakeBuilder({300000}));
  const auto mutated = std::move(builder).Finish();
  ASSERT_TRUE(mutated.Contains(2));
  ASSERT_TRUE(mutated.Contains(250099));
  ASSERT_TRUE(mutated.Contains(300000));
  ASSERT_EQ(mask.Count() + 2, mutated.Count());
  ASSERT_FALSE(mask.Contains(2));

  const auto copy = irs::DocumentMaskBuilder{mutated}.Finish();
  ASSERT_TRUE(copy == mutated);
  const auto again = round_trip(copy);
  ASSERT_TRUE(again == mutated);
  ASSERT_EQ(mutated.Count(), again.Count());
}

// A set that is already folded has no clause left to fill from, so a question
// past its end has to stop at the end rather than reach for one. CountAgainst
// asks exactly that of the last leaf of a bounded scan.
TEST(lazy_bitset_test, reaching_past_the_end_of_a_folded_set) {
  constexpr irs::doc_id_t kDocs = 300;
  irs::detail::LazyBitset set{MakeSet(kDocs, {3, 100, 299}),
                              irs::MakeGenericDocsMask(nullptr)};

  ASSERT_EQ(kDocs, set.End());
  ASSERT_EQ(kDocs, set.Filled());

  set.Reach(kDocs);
  set.Reach(kDocs + 1);
  set.Reach(irs::doc_limits::kEOF);
  ASSERT_EQ(kDocs, set.Filled());

  ASSERT_TRUE(set.Contains(3));
  ASSERT_TRUE(set.Contains(299));
  ASSERT_FALSE(set.Contains(4));
  ASSERT_TRUE(irs::doc_limits::eof(set.Probe(kDocs)));
}

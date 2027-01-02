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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/match/phrase_open_gap_matcher.hpp"
#include "iresearch/search/match/phrase_slop_matcher.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "tests/iresearch/search/match/phrase_reference.hpp"

namespace {

namespace ord = irs::detail::open_gap;
namespace ref = tests::phrase_ref;
using value_t = irs::PosAttr::value_t;
using Slots = irs::TrackedVector<irs::TrackedVector<value_t>>;
using Gaps = std::vector<ref::Gap>;
using Spans = std::vector<std::pair<value_t, value_t>>;

constexpr value_t kOpen = irs::pos_limits::kOpenGap;

ref::Gap Exact(value_t d) { return {d, d}; }
ref::Gap Range(value_t lo, value_t hi) { return {lo, hi}; }
ref::Gap Open(value_t lo) { return {lo, kOpen}; }

auto GapOf(const Gaps& gaps) {
  return [&](size_t i) -> const ref::Gap& { return gaps[i]; };
}

std::string Describe(const Slots& slots, const Gaps& gaps) {
  std::string out;
  for (size_t i = 0; i < slots.size(); ++i) {
    if (i > 0) {
      out += gaps[i].offs_max == kOpen
               ? " [" + std::to_string(gaps[i].offs_min) + ",inf] "
               : " [" + std::to_string(gaps[i].offs_min) + "," +
                   std::to_string(gaps[i].offs_max) + "] ";
    }
    out += "{";
    for (const auto p : slots[i]) {
      out += std::to_string(p) + ",";
    }
    out += "}";
  }
  return out;
}

irs::detail::MatchResult MatchOf(const Slots& slots, const Gaps& gaps,
                                 bool early_exit, Spans& spans,
                                 value_t max_width = 0) {
  spans.clear();
  irs::detail::slop::MatchScratch scratch;
  irs::detail::slop::SpanCursors cursors{slots, scratch};
  std::vector<ord::Slot<false>> chains(slots.size());
  return ord::Match<false, false>(cursors, std::span{chains}, GapOf(gaps),
                                  ord::SpanOf(max_width), early_exit,
                                  [&](const ord::Chain& chain) {
                                    spans.emplace_back(chain.start, chain.end);
                                  });
}

Gaps Limited(const Gaps& gaps, value_t max_width) {
  irs::ByPhraseOptions phrase;
  for (const auto& gap : gaps) {
    phrase.push_back<irs::ByTermOptions>(gap.offs_min, gap.offs_max);
  }
  phrase.LimitWidth(max_width);
  Gaps out;
  for (const auto& info : phrase) {
    out.push_back({info.offs_min, info.offs_max});
  }
  return out;
}

bool Exists(const Slots& slots, const Gaps& gaps) {
  irs::detail::slop::MatchScratch scratch;
  irs::detail::slop::SpanCursors cursors{slots, scratch};
  return ord::Exists(cursors, slots.size(), GapOf(gaps));
}

void Check(const Slots& slots, const Gaps& gaps, value_t max_width = 0) {
  SCOPED_TRACE(Describe(slots, gaps));
  SCOPED_TRACE(max_width);
  const auto expected = ref::Enumerate(slots, gaps, max_width);

  Spans spans;
  const auto res = MatchOf(slots, gaps, false, spans, max_width);
  EXPECT_EQ(res.any, expected.matched);
  EXPECT_EQ(res.freq, expected.freq);
  EXPECT_NEAR(res.weight, expected.weight, 1e-9);
  Spans expected_spans;
  for (const auto s : expected.spans) {
    expected_spans.emplace_back(s.start, s.end);
  }
  EXPECT_EQ(spans, expected_spans);

  const auto early = MatchOf(slots, gaps, true, spans, max_width);
  EXPECT_EQ(early.any, expected.matched);
  EXPECT_EQ(early.freq, expected.matched ? 1U : 0U);

  if (max_width == 0 &&
      absl::c_all_of(std::span{gaps}.subspan(1), [](const ref::Gap& gap) {
        return gap.offs_max == kOpen;
      })) {
    EXPECT_EQ(Exists(slots, gaps), expected.matched);
  }
}

void CheckWidth(const Slots& slots, const Gaps& gaps, value_t max_width) {
  Check(slots, gaps, max_width);
  const auto limited = Limited(gaps, max_width);
  const auto expected = ref::Enumerate(slots, gaps, max_width);
  const auto narrowed = ref::Enumerate(slots, limited, max_width);
  EXPECT_EQ(narrowed.spans, expected.spans);
  EXPECT_NEAR(narrowed.weight, expected.weight, 1e-9);
  Check(slots, limited, max_width);
}

void ExpectSpans(const Slots& slots, const Gaps& gaps, const Spans& want,
                 value_t max_width = 0) {
  Spans spans;
  const auto res = MatchOf(slots, gaps, false, spans, max_width);
  EXPECT_EQ(spans, want);
  EXPECT_EQ(res.freq, want.size());
  EXPECT_EQ(res.any, !want.empty());
  if (max_width == 0) {
    Check(slots, gaps);
  } else {
    CheckWidth(slots, gaps, max_width);
  }
}

struct At {
  value_t pos = 0;
  irs::score_t boost = irs::kNoBoost;
};

using BoostedSlots = std::vector<std::vector<At>>;

class BoostedCursors {
 public:
  explicit BoostedCursors(const BoostedSlots& slots)
    : _slots{slots}, _next(slots.size()) {}

  value_t Start(size_t i) const { return Value(i); }

  value_t Advance(size_t i) {
    ++_next[i];
    return Value(i);
  }

  value_t Seek(size_t i, value_t target) {
    while (Value(i) < target) {
      ++_next[i];
    }
    return Value(i);
  }

  irs::score_t Boost(size_t i) const { return _slots[i][_next[i]].boost; }

 private:
  value_t Value(size_t i) const {
    return _next[i] != _slots[i].size() ? _slots[i][_next[i]].pos
                                        : irs::pos_limits::eof();
  }

  const BoostedSlots& _slots;
  std::vector<size_t> _next;
};

irs::detail::MatchResult MatchBoosted(const BoostedSlots& slots,
                                      const Gaps& gaps) {
  BoostedCursors cursors{slots};
  std::vector<ord::Slot<true>> chains(slots.size());
  return ord::Match<false, true>(cursors, std::span{chains}, GapOf(gaps),
                                 ord::SpanOf(0), false,
                                 [](const ord::Chain&) {});
}

irs::score_t ReferenceBoost(const BoostedSlots& slots, const Gaps& gaps) {
  Slots positions;
  for (const auto& slot : slots) {
    auto& out = positions.emplace_back();
    for (const auto at : slot) {
      out.push_back(at.pos);
    }
  }
  irs::score_t best = 0.f;
  for (const auto span : ref::Enumerate(positions, gaps).spans) {
    std::vector<At> chain(slots.size());
    auto walk = [&](auto& self, size_t i) -> void {
      if (i == slots.size()) {
        if (chain.back().pos == span.end) {
          irs::score_t weakest = irs::kNoBoost;
          for (const auto at : chain) {
            weakest = std::min(weakest, at.boost);
          }
          best = std::max(best, weakest);
        }
        return;
      }
      for (const auto at : slots[i]) {
        if (i == 0 ? at.pos != span.start
                   : !ref::Fits(gaps[i], chain[i - 1].pos, at.pos)) {
          continue;
        }
        chain[i] = at;
        self(self, i + 1);
      }
    };
    walk(walk, 0);
  }
  return best;
}

}  // namespace

TEST(PhraseOpenGapMatcher, TwoSlotsOpen) {
  ExpectSpans({{1, 5}, {3, 8}}, {{0, 0}, Open(1)}, {{1, 3}, {5, 8}});
}

TEST(PhraseOpenGapMatcher, NestedCandidatesKeepInnermost) {
  ExpectSpans({{1, 2}, {3}}, {{0, 0}, Open(1)}, {{2, 3}});
  ExpectSpans({{1}, {2, 3}}, {{0, 0}, Open(1)}, {{1, 2}});
}

TEST(PhraseOpenGapMatcher, RepeatedWordNeedsDistinctPositions) {
  const irs::TrackedVector<value_t> a{2, 4, 9};
  ExpectSpans({a, a}, {{0, 0}, Open(1)}, {{2, 4}, {4, 9}});
  ExpectSpans({{3}, {3}}, {{0, 0}, Open(1)}, {});
}

TEST(PhraseOpenGapMatcher, ZeroLowerBoundAllowsSamePosition) {
  ExpectSpans({{3}, {3}}, {{0, 0}, Open(0)}, {{3, 3}});
  ExpectSpans({{3, 7}, {3, 7}}, {{0, 0}, Open(0)}, {{3, 3}, {7, 7}});
}

TEST(PhraseOpenGapMatcher, ExactThenOpen) {
  ExpectSpans({{1, 10}, {2, 11}, {5, 20}}, {{0, 0}, Exact(1), Open(1)},
              {{1, 5}, {10, 20}});
}

TEST(PhraseOpenGapMatcher, RangeThenOpen) {
  ExpectSpans({{1, 10}, {3, 14}, {6, 30}}, {{0, 0}, Range(1, 3), Open(1)},
              {{1, 6}});
}

TEST(PhraseOpenGapMatcher, OpenThenExact) {
  ExpectSpans({{1, 4}, {6, 9}, {7}}, {{0, 0}, Open(2), Exact(1)}, {{4, 7}});
}

TEST(PhraseOpenGapMatcher, LowerBoundOnOpenJunction) {
  ExpectSpans({{1, 4}, {3, 8}}, {{0, 0}, Open(3)}, {{4, 8}});
}

TEST(PhraseOpenGapMatcher, SlotsFarApart) {
  ExpectSpans({{1}, {40'000'000}}, {{0, 0}, Open(1)}, {{1, 40'000'000}});
  ExpectSpans({{16'777'216}, {16'777'217, 80'000'000}}, {{0, 0}, Open(1)},
              {{16'777'216, 16'777'217}});
  ExpectSpans({{1, 40'000'000}, {2, 4'000'000'000U}}, {{0, 0}, Open(1)},
              {{1, 2}, {40'000'000, 4'000'000'000U}});
}

TEST(PhraseOpenGapMatcher, EmptySlotNeverMatches) {
  ExpectSpans({{1, 2}, {}}, {{0, 0}, Open(1)}, {});
  ExpectSpans({{}, {1, 2}}, {{0, 0}, Open(1)}, {});
  ExpectSpans({{1}, {}, {5}}, {{0, 0}, Exact(1), Open(1)}, {});
}

TEST(PhraseOpenGapMatcher, EarlyExitReportsAny) {
  const Slots hit{{1, 5}, {3, 8}};
  const Slots miss{{9}, {3, 8}};
  const Gaps gaps{{0, 0}, Open(1)};
  Spans spans;
  EXPECT_TRUE(MatchOf(hit, gaps, true, spans).any);
  EXPECT_FALSE(MatchOf(miss, gaps, true, spans).any);
}

TEST(PhraseOpenGapMatcher, WeightDecaysWithWidth) {
  const Slots slots{{1, 10}, {2, 30}};
  const Gaps gaps{{0, 0}, Open(1)};
  Spans spans;
  const auto res = MatchOf(slots, gaps, false, spans);
  EXPECT_EQ(res.freq, 2U);
  EXPECT_DOUBLE_EQ(res.weight, 1.0 + 1.0 / 20.0);
  Check(slots, gaps);
}

TEST(PhraseOpenGapMatcher, MaxWidthKeepsTheMatchesThatFit) {
  const Gaps gaps{{0, 0}, Open(1), Open(1)};
  ExpectSpans({{1}, {2}, {3}}, gaps, {{1, 3}}, 4);
  ExpectSpans({{1}, {2}, {4}}, gaps, {{1, 4}}, 4);
  ExpectSpans({{1}, {4}, {5}}, gaps, {}, 4);
  ExpectSpans({{1}, {4}, {5}}, gaps, {{1, 5}}, 5);
  Spans spans;
  EXPECT_DOUBLE_EQ(MatchOf({{1}, {2}, {4}}, gaps, false, spans, 4).weight, 0.5);
}

TEST(PhraseOpenGapMatcher, MaxWidthCountsTheNarrowestPlacement) {
  ExpectSpans({{1, 7}, {9}}, {{0, 0}, Open(1)}, {{7, 9}}, 3);
  ExpectSpans({{1, 7}, {9}}, {{0, 0}, Open(1)}, {}, 2);
  const irs::TrackedVector<value_t> a{2, 4, 5};
  ExpectSpans({a, a}, {{0, 0}, Open(1)}, {{4, 5}}, 2);
  ExpectSpans({a, a}, {{0, 0}, Open(1)}, {{2, 4}, {4, 5}}, 3);
  ExpectSpans({{1}, {2, 3}, {5}}, {{0, 0}, Open(1), Open(1)}, {}, 4);
  ExpectSpans({{1}, {2, 3}, {5}}, {{0, 0}, Open(1), Open(1)}, {{1, 5}}, 5);
  ExpectSpans({{3}, {3}}, {{0, 0}, Open(0)}, {{3, 3}}, 1);
}

TEST(PhraseOpenGapMatcher, MaxWidthOverRanges) {
  const Gaps gaps{{0, 0}, Range(1, 3), Exact(1)};
  ExpectSpans({{1}, {3}, {4}}, gaps, {{1, 4}}, 4);
  ExpectSpans({{1}, {4}, {5}}, gaps, {}, 4);
  ExpectSpans({{1, 2}, {4}, {5}}, gaps, {{2, 5}}, 4);
}

TEST(PhraseOpenGapMatcher, LimitWidthNarrowsEveryJunction) {
  irs::ByPhraseOptions phrase;
  phrase.push_back<irs::ByTermOptions>(0, 0);
  phrase.push_back<irs::ByTermOptions>(1, kOpen);
  phrase.push_back<irs::ByTermOptions>(2, 9);
  phrase.push_back<irs::ByTermOptions>(1, 1);
  EXPECT_EQ(5U, phrase.LeastWidth());
  phrase.LimitWidth(8);
  EXPECT_EQ(8U, phrase.max_width());
  const Gaps want{{0, 0}, Range(1, 4), Range(2, 5), Exact(1)};
  Gaps got;
  for (const auto& info : phrase) {
    got.push_back({info.offs_min, info.offs_max});
  }
  ASSERT_EQ(want.size(), got.size());
  for (size_t i = 0; i != want.size(); ++i) {
    EXPECT_EQ(want[i].offs_min, got[i].offs_min) << i;
    EXPECT_EQ(want[i].offs_max, got[i].offs_max) << i;
  }

  irs::ByPhraseOptions exact;
  exact.push_back<irs::ByTermOptions>(0, 0);
  exact.push_back<irs::ByTermOptions>(1, kOpen);
  exact.push_back<irs::ByTermOptions>(2, 4);
  exact.LimitWidth(4);
  EXPECT_EQ(0U, exact.max_width());
  EXPECT_EQ(Limited({{0, 0}, Open(1), Range(2, 4)}, 4).back().offs_max, 2U);

  irs::ByPhraseOptions single;
  single.push_back<irs::ByTermOptions>(0, 0);
  EXPECT_EQ(1U, single.LeastWidth());
  single.LimitWidth(1);
  EXPECT_EQ(0U, single.max_width());
}

TEST(PhraseOpenGapMatcher, RandomWidthAgainstReference) {
  std::mt19937 rng{20262};
  const auto uniform = [&](uint32_t lo, uint32_t hi) {
    return std::uniform_int_distribution<uint32_t>{lo, hi}(rng);
  };

  for (size_t iter = 0; iter < 4000; ++iter) {
    const size_t n = uniform(2, 5);
    Slots slots(n);
    for (auto& slot : slots) {
      const uint32_t density =
        uniform(0, 2) == 0 ? 15 : (uniform(0, 1) == 0 ? 80 : 35);
      for (value_t p = 1; p <= 30; ++p) {
        if (uniform(0, 99) < density) {
          slot.push_back(p);
        }
      }
    }
    Gaps gaps(n, ref::Gap{0, 0});
    value_t least = 1;
    for (size_t i = 1; i < n; ++i) {
      switch (uniform(0, 2)) {
        case 0: {
          gaps[i] = Exact(uniform(0, 3));
        } break;
        case 1: {
          const value_t lo = uniform(0, 2);
          gaps[i] = Range(lo, lo + uniform(0, 3));
        } break;
        default: {
          gaps[i] = Open(uniform(0, 3));
        } break;
      }
      least += gaps[i].offs_min;
    }
    CheckWidth(slots, gaps, least + uniform(0, 6));
    if (HasFatalFailure() || HasFailure()) {
      return;
    }
  }
}

TEST(PhraseOpenGapMatcher, RandomAgainstReference) {
  std::mt19937 rng{20260};
  const auto uniform = [&](uint32_t lo, uint32_t hi) {
    return std::uniform_int_distribution<uint32_t>{lo, hi}(rng);
  };

  for (size_t iter = 0; iter < 4000; ++iter) {
    const size_t n = uniform(2, 5);
    Slots slots(n);
    for (auto& slot : slots) {
      const uint32_t density =
        uniform(0, 2) == 0 ? 0 : (uniform(0, 1) == 0 ? 80 : 20);
      for (value_t p = 1; p <= 30; ++p) {
        if (uniform(0, 99) < density) {
          slot.push_back(p);
        }
      }
    }

    Gaps gaps(n, ref::Gap{0, 0});
    for (size_t i = 1; i < n; ++i) {
      switch (uniform(0, 2)) {
        case 0: {
          gaps[i] = Exact(uniform(0, 3));
        } break;
        case 1: {
          const value_t lo = uniform(0, 2);
          gaps[i] = Range(lo, lo + uniform(0, 3));
        } break;
        default: {
          gaps[i] = Open(uniform(0, 3));
        } break;
      }
    }
    if (absl::c_none_of(std::span{gaps}.subspan(1),
                        [](ref::Gap g) { return g.offs_max == kOpen; })) {
      gaps[uniform(1, n - 1)] = Open(uniform(0, 3));
    }
    Check(slots, gaps);
    if (HasFatalFailure() || HasFailure()) {
      return;
    }
  }
}

TEST(PhraseOpenGapMatcher, LongPhraseKeepsTheStackFlat) {
  constexpr size_t kSlots = 200'000;
  const Slots slots(kSlots, irs::TrackedVector<value_t>{1});
  Gaps gaps(kSlots, Open(0));
  gaps[0] = {0, 0};
  Spans spans;
  const auto res = MatchOf(slots, gaps, false, spans);
  EXPECT_EQ(res.freq, 1U);
  EXPECT_DOUBLE_EQ(res.weight, 1.0);
}

TEST(PhraseOpenGapMatcher, StrongerAlternativeWinsInsideTheSpan) {
  const Gaps gaps{{0, 0}, Open(1), Range(1, 2)};
  const BoostedSlots exact_first{{{1, 1.f}}, {{2, 1.f}, {3, 0.5f}}, {{4, 1.f}}};
  const BoostedSlots fuzzy_first{{{1, 1.f}}, {{2, 0.5f}, {3, 1.f}}, {{4, 1.f}}};
  for (const auto* slots : {&exact_first, &fuzzy_first}) {
    const auto res = MatchBoosted(*slots, gaps);
    EXPECT_EQ(res.freq, 1U);
    EXPECT_FLOAT_EQ(res.boost, 1.f);
  }
}

TEST(PhraseOpenGapMatcher, StrongerAlternativeMustReachTheNextWord) {
  const Gaps gaps{{0, 0}, Open(1), Range(1, 2)};
  const BoostedSlots slots{{{1, 1.f}}, {{2, 1.f}, {3, 0.5f}}, {{5, 1.f}}};
  const auto res = MatchBoosted(slots, gaps);
  EXPECT_EQ(res.freq, 1U);
  EXPECT_FLOAT_EQ(res.boost, 0.5f);
}

TEST(PhraseOpenGapMatcher, RandomBoostsAgainstReference) {
  std::mt19937 rng{20261};
  const auto uniform = [&](uint32_t lo, uint32_t hi) {
    return std::uniform_int_distribution<uint32_t>{lo, hi}(rng);
  };
  constexpr irs::score_t kBoosts[] = {0.25f, 0.5f, 0.75f, 1.f};

  for (size_t iter = 0; iter < 4000; ++iter) {
    const size_t n = uniform(2, 5);
    BoostedSlots slots(n);
    for (auto& slot : slots) {
      for (value_t p = 1; p <= 20; ++p) {
        if (uniform(0, 99) < 40) {
          slot.push_back({p, kBoosts[uniform(0, 3)]});
        }
      }
    }
    Gaps gaps(n, ref::Gap{0, 0});
    for (size_t i = 1; i < n; ++i) {
      const value_t lo = uniform(0, 2);
      gaps[i] = uniform(0, 1) == 0 ? Open(lo) : Range(lo, lo + uniform(0, 3));
    }
    gaps[uniform(1, n - 1)].offs_max = kOpen;
    const auto res = MatchBoosted(slots, gaps);
    ASSERT_FLOAT_EQ(res.boost, ReferenceBoost(slots, gaps)) << iter;
  }
}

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

// Property-based oracle for the sloppy-phrase matcher (irs::detail::slop),
// on in-memory position vectors. Each random case is checked against a
// transcription of Lucene's SloppyPhraseMatcher with its priority queue
// intact, so the two implementations of the same specification are
// structurally different and a bug in one cannot cancel out in the other:
// Run's freq/best_distance and early-exit, the groups-aware collector,
// the compile-time arity specialisation at n == 2, and the variadic n == 2
// path over the merged, duplicate-free slot lists. New matcher paths go here
// before any timing.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iresearch/search/detail/phrase_matcher.hpp>
#include <iresearch/search/detail/phrase_slop_matcher.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/queries/phrase_query.hpp>
#include <optional>
#include <queue>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "filter_test_case_base.hpp"
#include "phrase_slop_run.hpp"
#include "tests_shared.hpp"

namespace {

namespace spm = irs::detail::slop;
using value_t = irs::PosAttr::value_t;

struct Case {
  // per-slot sorted positions, may repeat (delta-0 tokens)
  std::vector<std::vector<value_t>> slots;
  // size == slots.size() - 1
  std::vector<value_t> expected_steps;
  // empty, or size == slots.size()
  std::vector<uint32_t> groups;
  value_t slop{0};
};

spm::RunResult LuceneRun(const Case& c) {
  spm::RunResult res{};
  const size_t n = c.slots.size();
  if (n < 2) {
    return res;
  }
  for (const auto& sp : c.slots) {
    if (sp.empty()) {
      return res;
    }
  }

  std::vector<int64_t> offsets(n, 0);
  for (size_t i = 1; i < n; ++i) {
    offsets[i] = offsets[i - 1] + c.expected_steps[i - 1];
  }

  std::vector<size_t> idx(n, 0);
  std::vector<int64_t> shift(n);
  int64_t end = std::numeric_limits<int64_t>::min();
  for (size_t i = 0; i < n; ++i) {
    shift[i] = static_cast<int64_t>(c.slots[i][0]) - offsets[i];
    end = std::max(end, shift[i]);
  }

  using Entry = std::pair<int64_t, size_t>;  // (shift, slot)
  std::priority_queue<Entry, std::vector<Entry>, std::greater<Entry>> pq;
  for (size_t i = 0; i < n; ++i) {
    pq.emplace(shift[i], i);
  }

  const auto emit = [&](int64_t window) {
    ++res.freq;
    res.weight += 1.0 / (1.0 + static_cast<double>(window));
    const auto d = static_cast<value_t>(window);
    if (!res.any || d < res.best_distance) {
      res.best_distance = d;
    }
    res.any = true;
  };

  const auto docpos = [&](size_t i) { return shift[i] + offsets[i]; };
  const auto advance = [&](size_t i) {
    if (++idx[i] >= c.slots[i].size()) {
      return false;
    }
    shift[i] = static_cast<int64_t>(c.slots[i][idx[i]]) - offsets[i];
    end = std::max(end, shift[i]);
    return true;
  };
  const auto advance_rpts = [&] {
    for (;;) {
      size_t a = n;
      size_t b = n;
      for (size_t i = 0; i < n && a == n; ++i) {
        for (size_t j = i + 1; j < n; ++j) {
          if (docpos(i) == docpos(j) &&
              (c.groups.empty() || c.groups[i] == c.groups[j])) {
            a = i;
            b = j;
            break;
          }
        }
      }
      if (a == n) {
        return true;
      }
      const size_t lesser = (shift[a] < shift[b] ||
                             (shift[a] == shift[b] && offsets[a] < offsets[b]))
                              ? a
                              : b;
      if (!advance(lesser)) {
        return false;
      }
    }
  };
  const auto requeue = [&] {
    pq = {};
    for (size_t i = 0; i < n; ++i) {
      pq.emplace(shift[i], i);
    }
  };

  if (!advance_rpts()) {
    return res;
  }
  requeue();

  auto [_, pp] = pq.top();
  pq.pop();
  int64_t window = end - shift[pp];
  int64_t next = pq.top().first;
  for (;;) {
    if (!advance(pp)) {
      break;
    }
    if (!advance_rpts()) {
      break;
    }
    requeue();
    {
      auto rest = pq;
      next = std::numeric_limits<int64_t>::max();
      while (!rest.empty()) {
        const auto [sh, slot] = rest.top();
        rest.pop();
        if (slot != pp) {
          next = std::min(next, sh);
        }
      }
    }
    if (shift[pp] > next) {
      if (window <= static_cast<int64_t>(c.slop)) {
        emit(window);
      }
      pp = 0;
      for (size_t i = 1; i < n; ++i) {
        if (shift[i] < shift[pp]) {
          pp = i;
        }
      }
      next = std::numeric_limits<int64_t>::max();
      for (size_t i = 0; i < n; ++i) {
        if (i != pp) {
          next = std::min(next, shift[i]);
        }
      }
      window = end - shift[pp];
    } else {
      window = std::min(window, end - shift[pp]);
    }
  }
  if (window <= static_cast<int64_t>(c.slop)) {
    emit(window);
  }
  return res;
}

std::optional<int64_t> SpreadByBruteForce(const Case& c) {
  const size_t n = c.slots.size();
  if (n < 2) {
    return std::nullopt;
  }
  std::vector<int64_t> offsets(n, 0);
  for (size_t i = 1; i < n; ++i) {
    offsets[i] = offsets[i - 1] + c.expected_steps[i - 1];
  }
  std::vector<value_t> taken(n);
  std::optional<int64_t> best;
  const auto dfs = [&](auto& self, size_t i, int64_t lo, int64_t hi) -> void {
    if (i == n) {
      best = hi - lo;
      return;
    }
    for (const auto pos : c.slots[i]) {
      bool clash = false;
      for (size_t j = 0; j != i && !clash; ++j) {
        clash =
          taken[j] == pos && (c.groups.empty() || c.groups[j] == c.groups[i]);
      }
      if (clash) {
        continue;
      }
      const int64_t shift = static_cast<int64_t>(pos) - offsets[i];
      const int64_t next_lo = i == 0 ? shift : std::min(lo, shift);
      const int64_t next_hi = i == 0 ? shift : std::max(hi, shift);
      if (next_hi - next_lo > static_cast<int64_t>(c.slop) ||
          (best && next_hi - next_lo >= *best)) {
        continue;
      }
      taken[i] = pos;
      self(self, i + 1, next_lo, next_hi);
    }
  };
  dfs(dfs, 0, 0, 0);
  return best;
}

spm::RunResult Reference(const Case& c) {
  auto res = LuceneRun(c);
  if (res.any) {
    return res;
  }
  if (const auto spread = SpreadByBruteForce(c)) {
    res.freq = 1;
    res.weight = 1.0 / (1.0 + static_cast<double>(*spread));
    res.best_distance = static_cast<value_t>(*spread);
    res.any = true;
  }
  return res;
}

std::string Show(const Case& c) {
  std::string s = "slop=" + std::to_string(c.slop) + " expected=[";
  for (size_t i = 0; i < c.expected_steps.size(); ++i) {
    s += std::to_string(c.expected_steps[i]);
    if (i + 1 < c.expected_steps.size()) {
      s += ",";
    }
  }
  s += "] groups=";
  if (c.groups.empty()) {
    s += "(none)";
  } else {
    s += "[";
    for (size_t i = 0; i < c.groups.size(); ++i) {
      s += std::to_string(c.groups[i]);
      if (i + 1 < c.groups.size()) {
        s += ",";
      }
    }
    s += "]";
  }
  s += " slots=";
  for (const auto& sp : c.slots) {
    s += "{";
    for (size_t i = 0; i < sp.size(); ++i) {
      s += std::to_string(sp[i]);
      if (i + 1 < sp.size()) {
        s += ",";
      }
    }
    s += "}";
  }
  return s;
}

std::string Show(const spm::RunResult& r) {
  return "{any=" + std::string(r.any ? "1" : "0") +
         " freq=" + std::to_string(r.freq) +
         " best=" + std::to_string(r.best_distance) + "}";
}

// The compile-time arity specialisation must agree with the dynamic one on
// every n == 2 case: same freq, same best distance, same collected spans.
bool CheckStaticArity(const Case& c, const spm::RunResult& ref,
                      const std::vector<spm::MatchSpan>& run_out) {
  SDB_ASSERT(c.slots.size() == 2);
  spm::MatchScratch scratch;
  std::vector<spm::MatchSpan> out;
  const spm::RunResult fixed =
    spm::Run<2>(c.slots, c.slop, c.expected_steps, scratch,
                /*early_exit=*/false, c.groups, &out);

  bool ok = true;
  if (fixed.any != ref.any || fixed.freq != ref.freq ||
      (ref.any && fixed.best_distance != ref.best_distance)) {
    std::printf(
      "MISMATCH Sweep<2> vs Lucene\n  case: %s\n  fixed: %s\n  ref  : %s\n",
      Show(c).c_str(), Show(fixed).c_str(), Show(ref).c_str());
    ok = false;
  }
  if (out.size() != run_out.size()) {
    std::printf(
      "MISMATCH Sweep<2> collector size\n  case: %s\n  fixed=%zu dyn=%zu\n",
      Show(c).c_str(), out.size(), run_out.size());
    return false;
  }
  for (size_t k = 0; k < out.size(); ++k) {
    const auto& f = out[k];
    const auto& r = run_out[k];
    if (std::tie(f.leftmost, f.rightmost, f.leftmost_slot, f.rightmost_slot) !=
        std::tie(r.leftmost, r.rightmost, r.leftmost_slot, r.rightmost_slot)) {
      std::printf("MISMATCH Sweep<2> span %zu\n  case: %s\n", k,
                  Show(c).c_str());
      ok = false;
      break;
    }
  }

  spm::MatchScratch scratch2;
  const spm::RunResult fixed_exit =
    spm::Run<2>(c.slots, c.slop, c.expected_steps, scratch2,
                /*early_exit=*/true, c.groups);
  if (fixed_exit.any != ref.any) {
    std::printf("MISMATCH Sweep<2>(early_exit).any\n  case: %s\n",
                Show(c).c_str());
    ok = false;
  }
  return ok;
}

bool Check(const Case& c) {
  spm::MatchScratch scratch;

  // run_full also collects: one DFS pass counts and emits.
  std::vector<spm::MatchSpan> out;
  const spm::RunResult run_full =
    spm::Run(c.slots, c.slop, c.expected_steps, scratch, /*early_exit=*/false,
             c.groups, &out);
  // early_exit cannot collect (Run asserts !(early_exit && out)).
  const spm::RunResult run_exit = spm::Run(
    c.slots, c.slop, c.expected_steps, scratch, /*early_exit=*/true, c.groups);
  const spm::RunResult ref = Reference(c);

  bool ok = true;

  if (run_full.any != ref.any || run_full.freq != ref.freq ||
      run_full.best_distance != ref.best_distance) {
    std::printf(
      "MISMATCH Run(full) vs Lucene\n  case: %s\n  run : %s\n  ref : %s\n",
      Show(c).c_str(), Show(run_full).c_str(), Show(ref).c_str());
    ok = false;
  }

  if (run_exit.any != (ref.freq > 0)) {
    std::printf(
      "MISMATCH Run(early_exit).any\n  case: %s\n  run.any=%d ref.freq=%llu\n",
      Show(c).c_str(), static_cast<int>(run_exit.any),
      static_cast<unsigned long long>(ref.freq));
    ok = false;
  }

  // one tuple per counted match, so size == freq (what BuildMatches
  // asserts); groups-aware, so it also equals the groups-aware reference count.
  if (out.size() != run_full.freq) {
    std::printf(
      "MISMATCH collector size vs freq\n  case: %s\n  out=%zu freq=%llu\n",
      Show(c).c_str(), out.size(),
      static_cast<unsigned long long>(run_full.freq));
    ok = false;
  }

  // Emitted matches must be sorted ascending by (leftmost, rightmost, slots).
  for (size_t i = 1; i < out.size(); ++i) {
    const auto& a = out[i - 1];
    const auto& b = out[i];
    const bool ordered =
      std::tie(a.leftmost, a.rightmost, a.leftmost_slot, a.rightmost_slot) <=
      std::tie(b.leftmost, b.rightmost, b.leftmost_slot, b.rightmost_slot);
    if (!ordered) {
      std::printf("MISMATCH collector not sorted\n  case: %s at index %zu\n",
                  Show(c).c_str(), i);
      ok = false;
      break;
    }
  }

  // n == 2: hold the compile-time arity specialisation to the same
  // references, reusing run_full's spans as the oracle.
  if (c.slots.size() == 2) {
    ok &= CheckStaticArity(c, ref, out);
  }

  return ok;
}

// A variadic n == 2 case: each slot is a set of per-term sub position
// lists. The engine merges each slot with duplicates collapsed. same_group
// models
// whether the two slots' query term sets intersect: one component
// (enforced pair uniqueness) or two (a shared position is legal).
struct MergedCase {
  std::array<std::vector<std::vector<value_t>>, 2> subs;
  value_t expected{1};
  value_t slop{0};
  bool same_group{true};
};

std::string Show(const MergedCase& c) {
  std::string s = "slop=" + std::to_string(c.slop) +
                  " expected=" + std::to_string(c.expected) +
                  " same_group=" + std::string(c.same_group ? "1" : "0") +
                  " subs=";
  for (const auto& slot : c.subs) {
    s += "[";
    for (const auto& sub : slot) {
      s += "{";
      for (size_t i = 0; i < sub.size(); ++i) {
        s += std::to_string(sub[i]);
        if (i + 1 < sub.size()) {
          s += ",";
        }
      }
      s += "}";
    }
    s += "]";
  }
  return s;
}

// Sorted duplicate-free union of one slot's sub lists - what one variadic
// slot's positions come to once its terms are merged.
std::vector<value_t> MergedUnion(
  const std::vector<std::vector<value_t>>& subs) {
  std::vector<value_t> all;
  for (const auto& s : subs) {
    all.insert(all.end(), s.begin(), s.end());
  }
  std::sort(all.begin(), all.end());
  all.erase(std::unique(all.begin(), all.end()), all.end());
  return all;
}

// The variadic n == 2 path: the full plain battery -- Run and its collector --
// over the merged, duplicate-free slot lists the engine builds from a
// variadic slot's terms. same_group mirrors the production mapping
// (same-group pairs over the two slots' group ids).
bool CheckMerged(const MergedCase& c) {
  const std::vector<uint32_t> groups =
    c.same_group ? std::vector<uint32_t>{0, 0} : std::vector<uint32_t>{0, 1};
  Case merged{.slots = {MergedUnion(c.subs[0]), MergedUnion(c.subs[1])},
              .expected_steps = {c.expected},
              .groups = groups,
              .slop = c.slop};

  return Check(merged);
}

std::vector<value_t> RandomSlot(std::mt19937_64& rng, value_t universe,
                                bool allow_empty) {
  // random sorted-unique subset of [1, universe], usually non-empty
  std::vector<value_t> all;
  all.reserve(universe);
  for (value_t v = 1; v <= universe; ++v) {
    all.push_back(v);
  }
  std::shuffle(all.begin(), all.end(), rng);
  size_t lo = allow_empty ? 0 : 1;
  std::uniform_int_distribution<size_t> sz_dist(lo, all.size());
  size_t sz = sz_dist(rng);
  all.resize(sz);
  // occasionally duplicate a position (increment-0 tokens)
  if (!all.empty() && rng() % 8 == 0) {
    all.push_back(all[rng() % all.size()]);
  }
  std::sort(all.begin(), all.end());
  return all;
}

Case RandomCase(std::mt19937_64& rng) {
  Case c;
  std::uniform_int_distribution<size_t> n_dist(2, 4);
  // occasionally n=5 with a tiny universe to bound the product
  const size_t n = (rng() % 8 == 0) ? 5 : n_dist(rng);

  std::uniform_int_distribution<value_t> universe_dist(static_cast<value_t>(n),
                                                       n == 5 ? 8 : 12);
  const value_t universe = universe_dist(rng);

  const bool allow_empty = (rng() % 16 == 0);  // exercise the empty-slot return
  c.slots.resize(n);
  for (size_t i = 0; i < n; ++i) {
    c.slots[i] = RandomSlot(rng, universe, allow_empty);
  }

  c.expected_steps.resize(n - 1);
  for (auto& e : c.expected_steps) {
    // weight 1 heavily, sometimes 2/3, occasionally 0 (increment-0 parts)
    const uint32_t roll = rng() % 6;
    e = (roll < 3) ? 1u : (roll == 3 ? 2u : (roll == 4 ? 3u : 0u));
  }

  std::uniform_int_distribution<value_t> slop_dist(0, 6);
  c.slop = slop_dist(rng);

  // Groups: 50% none, 25% all-distinct, 25% with a deliberate collision.
  const uint32_t mode = rng() % 4;
  if (mode == 0 || mode == 1) {
    c.groups.clear();
  } else if (mode == 2) {
    c.groups.resize(n);
    for (size_t i = 0; i < n; ++i) {
      c.groups[i] = static_cast<uint32_t>(i);  // all distinct
    }
  } else {
    c.groups.resize(n);
    for (size_t i = 0; i < n; ++i) {
      c.groups[i] = static_cast<uint32_t>(rng() % n);  // collisions likely
    }
  }

  return c;
}

int RunEdgeCases() {
  int failures = 0;
  auto expect = [&](const Case& c, bool want_any, uint64_t want_freq,
                    value_t want_best, const char* name) {
    const spm::RunResult ref = Reference(c);
    if (!Check(c)) {
      std::printf("  (in edge case '%s')\n", name);
      ++failures;
    }
    if (ref.any != want_any || ref.freq != want_freq ||
        (want_any && ref.best_distance != want_best)) {
      std::printf(
        "EDGE '%s' reference disagrees with hand value: %s want{any=%d "
        "freq=%llu best=%u}\n",
        name, Show(ref).c_str(), want_any,
        static_cast<unsigned long long>(want_freq), want_best);
      ++failures;
    }
  };

  // Adjacent forward pair, exact.
  expect({.slots = {{1}, {2}}, .expected_steps = {1}, .groups = {}, .slop = 0},
         true, 1, 0, "adjacent_exact");
  // Reversed pair needs slop>=2: the shifts differ by 2.
  expect({.slots = {{2}, {1}}, .expected_steps = {1}, .groups = {}, .slop = 1},
         false, 0, 0, "reversed_slop1_miss");
  expect({.slots = {{2}, {1}}, .expected_steps = {1}, .groups = {}, .slop = 2},
         true, 1, 2, "reversed_slop2_hit");
  // Same position, no groups -> strict -> dropped.
  expect({.slots = {{1}, {1}}, .expected_steps = {1}, .groups = {}, .slop = 1},
         false, 0, 0, "samepos_nogroups");
  // Same position, distinct groups -> allowed, window 1.
  expect(
    {.slots = {{1}, {1}}, .expected_steps = {1}, .groups = {0, 1}, .slop = 1},
    true, 1, 1, "samepos_distinct_groups");
  // Reversed pair under a declared gap: query offsets [0, 2], document
  // [2, 1], shifts {2, -1} -> cost 3, no extra reversal surcharge.
  expect({.slots = {{2}, {1}}, .expected_steps = {2}, .groups = {}, .slop = 2},
         false, 0, 0, "reversed_gap2_slop2_miss");
  expect({.slots = {{2}, {1}}, .expected_steps = {2}, .groups = {}, .slop = 3},
         true, 1, 3, "reversed_gap2_slop3_hit");
  // Adjacent swap inside a three-term phrase ("a b c" vs "a c b"): shifts
  // {0, 1, -1} -> cost 2, not the 3 a per-pair sum would charge.
  expect({.slots = {{1}, {3}, {2}},
          .expected_steps = {1, 1},
          .groups = {},
          .slop = 1},
         false, 0, 0, "adjacent_swap_three_terms_slop1_miss");
  expect({.slots = {{1}, {3}, {2}},
          .expected_steps = {1, 1},
          .groups = {},
          .slop = 2},
         true, 1, 2, "adjacent_swap_three_terms_slop2_hit");
  // "a b c d" vs "a c b d": shifts {0, 1, -1, 0} -> cost 2.
  expect({.slots = {{1}, {3}, {2}, {4}},
          .expected_steps = {1, 1, 1},
          .groups = {},
          .slop = 2},
         true, 1, 2, "adjacent_swap_four_terms_slop2_hit");
  // ES-verified (b): repeat + a third term on the repeat's position.
  // Groups {0,1,0}: slot 1 may share position 2 with slot 2 (different
  // groups); the two group-0 slots sit on distinct positions. One tuple
  // (1,2,2), cost 1.
  expect({.slots = {{1}, {2}, {2}},
          .expected_steps = {1, 1},
          .groups = {0, 1, 0},
          .slop = 0},
         false, 0, 0, "samepos_repeat_third_slop0");
  expect({.slots = {{1}, {2}, {2}},
          .expected_steps = {1, 1},
          .groups = {0, 1, 0},
          .slop = 1},
         true, 1, 1, "samepos_repeat_third_slop1");
  // Same-group slots forced onto one position stay barred at any slop.
  expect({.slots = {{2}, {1}, {2}},
          .expected_steps = {1, 1},
          .groups = {0, 1, 0},
          .slop = 5},
         false, 0, 0, "samepos_same_group_barred");
  // Increment-0 pair (expected 0): the same position costs 0, so it hits at
  // slop 0 across groups; within one group it stays barred.
  expect(
    {.slots = {{3}, {3}}, .expected_steps = {0}, .groups = {0, 1}, .slop = 0},
    true, 1, 0, "increment0_distinct_groups");
  expect(
    {.slots = {{3}, {3}}, .expected_steps = {0}, .groups = {0, 0}, .slop = 0},
    false, 0, 0, "increment0_same_group_barred");
  // Adjacent (delta 1) under expected 0 costs 1.
  expect({.slots = {{3}, {4}}, .expected_steps = {0}, .groups = {}, .slop = 0},
         false, 0, 0, "increment0_adjacent_slop0_miss");
  expect({.slots = {{3}, {4}}, .expected_steps = {0}, .groups = {}, .slop = 1},
         true, 1, 1, "increment0_adjacent_slop1_hit");
  expect({.slots = {{1, 2}, {1}},
          .expected_steps = {1},
          .groups = {0, 0},
          .slop = 2},
         true, 1, 2, "collision_lesser_exhausted");
  expect({.slots = {{1, 3}, {1}},
          .expected_steps = {1},
          .groups = {0, 0},
          .slop = 3},
         true, 1, 3, "collision_pattern_takes_later_word");
  expect({.slots = {{1, 2}, {1}, {3}},
          .expected_steps = {1, 1},
          .groups = {0, 0, 0},
          .slop = 3},
         true, 1, 2, "collision_three_slots");
  expect({.slots = {{1, 2, 101}, {1, 101}},
          .expected_steps = {1},
          .groups = {0, 0},
          .slop = 2},
         true, 1, 2, "collision_lesser_jumps_away");
  // Empty slot -> no match.
  expect({.slots = {{}, {1}}, .expected_steps = {1}, .groups = {}, .slop = 5},
         false, 0, 0, "empty_slot");
  // Dense 3-term, small slop -- just exercise the n>=3 path against Lucene.
  if (!Check({.slots = {{1, 2, 3}, {1, 2, 3}, {1, 2, 3}},
              .expected_steps = {1, 1},
              .groups = {},
              .slop = 2})) {
    std::printf("  (in edge case 'dense3_small_slop')\n");
    ++failures;
  }

  if (failures == 0) {
    std::printf("edge cases: OK\n");
  }
  return failures;
}

// Small universe plus up to three subs per slot makes cross-sub duplicate
// positions frequent; RandomSlot's occasional in-list repeat also feeds
// the within-sub duplicate path.
MergedCase RandomMergedCase(std::mt19937_64& rng) {
  MergedCase c;
  std::uniform_int_distribution<value_t> universe_dist(2, 10);
  const value_t universe = universe_dist(rng);
  for (auto& slot : c.subs) {
    const size_t nsubs = 1 + rng() % 3;
    slot.resize(nsubs);
    for (auto& sub : slot) {
      sub = RandomSlot(rng, universe, /*allow_empty=*/rng() % 8 == 0);
    }
  }
  // weight 1 heavily, sometimes 2/3, occasionally 0 (increment-0 parts)
  const uint32_t roll = rng() % 6;
  c.expected = (roll < 3) ? 1u : (roll == 3 ? 2u : (roll == 4 ? 3u : 0u));
  std::uniform_int_distribution<value_t> slop_dist(0, 6);
  c.slop = slop_dist(rng);
  c.same_group = (rng() % 2) == 0;
  return c;
}

// Hand-picked merged-slot shapes; the semantic reference is the merged
// union under strict uniqueness, so correctness is pinned by CheckMerged
// itself rather than hand freq values.
int RunMergedEdgeCases() {
  int failures = 0;
  auto check = [&](const MergedCase& c, const char* name) {
    if (!CheckMerged(c)) {
      std::printf("  (in merged edge case '%s': %s)\n", name, Show(c).c_str());
      ++failures;
    }
  };

  // Identical subs collapse to one list; freq must not double.
  check({.subs = {{{{1, 3}, {1, 3}}, {{2}}}}, .expected = 1, .slop = 1},
        "identical_subs");
  // Partial overlap across subs at one position.
  check({.subs = {{{{1, 2}, {2, 5}}, {{3}}}}, .expected = 1, .slop = 1},
        "overlap_one_position");
  // Duplicate inside a single sub still emits the position once: the
  // adjacent (2, 3) pair must be counted once, not per copy of 3.
  check({.subs = {{{{2}}, {{3, 3}}}}, .expected = 1, .slop = 0},
        "within_sub_duplicate");
  // Single sub degenerates to a passthrough.
  check({.subs = {{{{1, 4}}, {{2}}}}, .expected = 1, .slop = 1}, "single_sub");
  // Empty sub next to a live one.
  check({.subs = {{{{}, {4}}, {{5}}}}, .expected = 1, .slop = 0}, "empty_sub");
  // All subs of a slot empty: no match.
  check({.subs = {{{{}}, {{5}}}}, .expected = 1, .slop = 5}, "empty_slot");
  // Cross-slot same position: strict uniqueness drops the (1, 1) pair.
  check({.subs = {{{{1}}, {{1}}}}, .expected = 1, .slop = 3},
        "cross_slot_same_position");
  // Same shape, disjoint term sets: the (1, 1) pair is legal at cost 1
  // (ES-verified a2 corner).
  check(
    {.subs = {{{{1}}, {{1}}}}, .expected = 1, .slop = 3, .same_group = false},
    "cross_slot_same_position_disjoint");

  if (failures == 0) {
    std::printf("merged edge cases: OK\n");
  }
  return failures;
}

// Env overrides for iteration count / seed: SLOP_FUZZ_ITERS, SLOP_FUZZ_SEED.
uint64_t EnvU64(const char* name, uint64_t fallback) {
  const char* v = std::getenv(name);
  return v ? std::strtoull(v, nullptr, 10) : fallback;
}

}  // namespace

TEST(SlopMatcherFuzz, EdgeCases) { EXPECT_EQ(0, RunEdgeCases()); }

TEST(SlopMatcherFuzz, RandomCases) {
  // modest default so the debug build stays cheap; crank via SLOP_FUZZ_ITERS
  const uint64_t iterations = EnvU64("SLOP_FUZZ_ITERS", 200000ull);
  const uint64_t seed = EnvU64("SLOP_FUZZ_SEED", 0xC0FFEEull);

  std::mt19937_64 rng{seed};
  for (uint64_t i = 0; i < iterations; ++i) {
    const Case c = RandomCase(rng);
    ASSERT_TRUE(Check(c))
      << "iteration " << i << " seed " << seed
      << " (set SLOP_FUZZ_SEED to this value to reproduce the stream)";
  }
}

TEST(SlopMatcherFuzz, MergedEdgeCases) { EXPECT_EQ(0, RunMergedEdgeCases()); }

TEST(SlopMatcherFuzz, RandomMergedPairCases) {
  // modest default so the debug build stays cheap; crank via SLOP_FUZZ_ITERS
  const uint64_t iterations = EnvU64("SLOP_FUZZ_ITERS", 200000ull);
  const uint64_t seed = EnvU64("SLOP_FUZZ_SEED", 0xC0FFEEull);

  std::mt19937_64 rng{seed};
  for (uint64_t i = 0; i < iterations; ++i) {
    const MergedCase c = RandomMergedCase(rng);
    ASSERT_TRUE(CheckMerged(c))
      << "iteration " << i << " seed " << seed
      << " (set SLOP_FUZZ_SEED to this value to reproduce the stream)";
  }
}

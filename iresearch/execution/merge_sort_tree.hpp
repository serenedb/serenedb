////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/printer.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/vector_operations/aggregate_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/loser_tree.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

namespace duckdb {

// MIT License Text:
//
// Copyright 2022 salesforce.com, inc.
//
// Permission is hereby granted, free of charge, to any person obtaining
// a copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to
// permit persons to whom the Software is furnished to do so, subject to
// the following conditions:
//
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS
// BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN
// ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
// CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

// Implementation of a generic merge-sort-tree
// Rewrite of the original, which was in C++17 and targeted for research,
// instead of deployment.
template<typename T>
struct MergeSortTraits {
  using return_type = T;
  static const return_type SENTINEL() { return NumericLimits<T>::Maximum(); };
};

template<typename... T>
struct MergeSortTraits<std::tuple<T...>> {
  using return_type = std::tuple<T...>;
  static return_type SENTINEL() {
    return std::tuple<T...>{MergeSortTraits<T>::SENTINEL()...};
  };
};

template<typename... T>
struct MergeSortTraits<std::pair<T...>> {
  using return_type = std::pair<T...>;
  static return_type SENTINEL() {
    return std::pair<T...>{MergeSortTraits<T>::SENTINEL()...};
  };
};

template<typename E = idx_t, typename O = idx_t, typename CMP = std::less<E>,
         uint64_t F = 32, uint64_t C = 32>
struct MergeSortTree {
  using ElementType = E;
  using OffsetType = O;
  using Elements = irs::ScratchVector<ElementType>;
  using Offsets = irs::ScratchVector<OffsetType>;
  using Level = std::pair<Elements, Offsets>;
  using Tree = std::vector<Level>;

  using RunElement = std::pair<ElementType, idx_t>;

  static constexpr ElementType INVALID =
    std::numeric_limits<ElementType>::max();

  struct CompareElements {
    explicit CompareElements(const CMP& cmp) : cmp(cmp) {}

    bool operator()(const RunElement& lhs, const RunElement& rhs) const {
      if (cmp(lhs.first, rhs.first)) {
        return true;
      }
      if (cmp(rhs.first, lhs.first)) {
        return false;
      }
      return lhs.second < rhs.second;
    }

    CMP cmp;
  };

  static constexpr bool HAS_WORDS = std::is_unsigned_v<ElementType> &&
                                    std::is_same_v<CMP, std::less<ElementType>>;
  using RunHead =
    std::conditional_t<HAS_WORDS, irs::ordering::InlineWords<2>, RunElement>;

  struct CompareHeads {
    bool operator()(const RunHead& lhs, const RunHead& rhs) const {
      if constexpr (HAS_WORDS) {
        return lhs < rhs;
      } else {
        return cmp(lhs, rhs);
      }
    }

    CompareElements cmp;
  };

  static RunHead HeadOf(const ElementType& element, idx_t run) {
    return {element, run};
  }
  static idx_t RunOf(const RunHead& head) {
    if constexpr (HAS_WORDS) {
      return head.words[1];
    } else {
      return head.second;
    }
  }

  explicit MergeSortTree(const CMP& cmp = CMP()) : cmp(cmp) {}

  inline Elements& LowestLevel() { return tree[0].first; }

  inline const Elements& LowestLevel() const { return tree[0].first; }

  Elements& Allocate(idx_t count, idx_t threads,
                     const Allocator& allocator = BufferAllocator::Get());

  void Build(ClientContext& context);

  // {nth index, remainder}
  std::pair<idx_t, idx_t> SelectNth(std::span<const FrameBounds> frames,
                                    idx_t n) const;

  inline ElementType NthElement(idx_t i) const {
    if (tree.empty() || tree.front().first.empty()) {
      return INVALID;
    }
    return tree.front().first[i];
  }

  template<typename L>
  void AggregateLowerBound(const idx_t lower, const idx_t upper, const E needle,
                           L aggregate) const;

  Tree tree;
  CompareElements cmp;

  static constexpr auto FANOUT = F;
  static constexpr auto CASCADING = C;

 protected:
  static constexpr idx_t SUBTREE_ROWS = F * F * F;
  static constexpr idx_t LEAST_TASK_ROWS = 4 * F * F;
  static constexpr idx_t MOST_TASK_ROWS = 8 * SUBTREE_ROWS;

  using Bounds = std::array<std::pair<OffsetType, OffsetType>, F>;

  void PrepareBuild(const idx_t step_count, const idx_t threads) {
    static_assert(std::has_single_bit(F));
    count = LowestLevel().size();
    share = std::bit_floor(
      std::clamp(count / threads, LEAST_TASK_ROWS, MOST_TASK_ROWS));
    steps = std::make_unique<SharedSteps>(step_count);
  }

  template<bool CUTS_RUNS, typename V>
  void VisitRuns(const idx_t first_level, V&& visit) {
    const auto levels = tree.size();
    const idx_t subtree_levels = share < SUBTREE_ROWS ? 2 : 3;
    const auto subtree_rows = std::min(share, SUBTREE_ROWS);
    steps->Run(
      0, irs::math::DivCeil64(count, subtree_rows), [&](const idx_t subtree) {
        const auto begin = subtree * subtree_rows;
        const auto end = std::min<idx_t>(begin + subtree_rows, count);
        idx_t run_length = first_level ? FANOUT : 1;
        for (auto level = first_level;
             level < std::min<idx_t>(levels, subtree_levels + 1); ++level) {
          visit(level, begin, end, run_length);
          run_length *= FANOUT;
        }
      });
    auto run_length = subtree_levels == 2 ? F * F : SUBTREE_ROWS;
    for (idx_t level = subtree_levels + 1; level < levels; ++level) {
      run_length *= FANOUT;
      const auto rows = CUTS_RUNS ? std::min(run_length, share) : run_length;
      steps->Run(level - subtree_levels, irs::math::DivCeil64(count, rows),
                 [&](const idx_t part) {
                   const auto begin = part * rows;
                   visit(level, begin, std::min<idx_t>(begin + rows, count),
                         run_length);
                 });
    }
  }

  void BuildRuns(const idx_t level_idx, const idx_t begin, const idx_t end,
                 const idx_t run_length) {
    for (auto part_begin = begin; part_begin < end; part_begin += run_length) {
      BuildPart(level_idx, part_begin,
                std::min<idx_t>(part_begin + run_length, end), run_length);
    }
  }
  void BuildPart(idx_t level_idx, idx_t begin, idx_t end, idx_t run_length);
  void SkipFirst(const Elements& elements, Bounds& children,
                 idx_t skipped) const;

  idx_t count = 0;
  idx_t share = 0;
  std::unique_ptr<SharedSteps> steps;

  static idx_t LowestCascadingLevel() {
    idx_t level = 0;
    idx_t level_width = 1;
    while (level_width <= CASCADING) {
      ++level;
      level_width *= FANOUT;
    }
    return level;
  }

 public:
  void Print() const {
    std::string out;
    const char* separator = "    ";
    const char* group_separator = " || ";
    idx_t level_width = 1;
    idx_t number_width = 0;
    for (auto& level : tree) {
      for (auto& e : level.first) {
        if (e) {
          idx_t digits = ceil(log10(fabs(e))) + (e < 0);
          if (digits > number_width) {
            number_width = digits;
          }
        }
      }
    }
    for (auto& level : tree) {
      // Print the elements themself
      {
        out += "d";
        for (size_t i = 0; i < level.first.size(); ++i) {
          const auto digits = absl::StrCat(level.first[i]);
          absl::StrAppend(
            &out, (i && i % level_width == 0) ? group_separator : separator,
            std::string(
              number_width > digits.size() ? number_width - digits.size() : 0,
              ' '),
            digits);
        }
        out += "\n";
      }
      // Print the pointers
      if (!level.second.empty()) {
        idx_t run_cnt = irs::math::DivCeil64(level.first.size(), level_width);
        idx_t cascading_idcs_cnt =
          run_cnt * (2 + level_width / CASCADING) * FANOUT;
        for (idx_t child_nr = 0; child_nr < FANOUT; ++child_nr) {
          out += " ";
          for (idx_t idx = 0; idx < cascading_idcs_cnt; idx += FANOUT) {
            const auto digits = absl::StrCat(level.second[idx + child_nr]);
            absl::StrAppend(
              &out,
              (idx && ((idx / FANOUT) % (level_width / CASCADING + 2) == 0))
                ? group_separator
                : separator,
              std::string(
                number_width > digits.size() ? number_width - digits.size() : 0,
                ' '),
              digits);
          }
          out += "\n";
        }
      }
      level_width *= FANOUT;
    }

    Printer::Print(out);
  }
};

template<typename E, typename O, typename CMP, uint64_t F, uint64_t C>
irs::ScratchVector<E>& MergeSortTree<E, O, CMP, F, C>::Allocate(
  idx_t count, idx_t threads, const Allocator& allocator) {
  const auto fanout = F;
  const auto cascading = C;
  Elements lowest_level(count, allocator);
  tree.emplace_back(Level(std::move(lowest_level), Offsets()));

  for (idx_t child_run_length = 1; child_run_length < count;) {
    const auto run_length = child_run_length * fanout;
    const auto num_runs = irs::math::DivCeil64(count, run_length);

    Elements elements(count, allocator);

    // Allocate cascading pointers only if there is room
    Offsets cascades(allocator);
    if (cascading > 0 && run_length > cascading) {
      const auto num_cascades =
        fanout * num_runs * (run_length / cascading + 2);
      cascades.resize(num_cascades);
    }

    // Insert completed level and move up to the next one
    tree.emplace_back(std::move(elements), std::move(cascades));
    child_run_length = run_length;
  }

  PrepareBuild(tree.size(), threads);

  return LowestLevel();
}

template<typename E, typename O, typename CMP, uint64_t F, uint64_t C>
void MergeSortTree<E, O, CMP, F, C>::Build(ClientContext& context) {
  // Fan in parent levels until we are at the top
  // Note that we don't build the top layer as that would just be all the data.
  SDB_PARK_ONCE_ON_FAILURE("pause_window_tree_build");
  VisitRuns<true>(1, [&](const idx_t level_idx, const idx_t begin,
                         const idx_t end, const idx_t run_length) {
    context.InterruptCheck();
    BuildRuns(level_idx, begin, end, run_length);
  });
}

template<typename E, typename O, typename CMP, uint64_t F, uint64_t C>
void MergeSortTree<E, O, CMP, F, C>::SkipFirst(const Elements& elements,
                                               Bounds& children,
                                               const idx_t skipped) const {
  const auto narrower = [](const auto& lhs, const auto& rhs) {
    return lhs.second - lhs.first < rhs.second - rhs.first;
  };
  auto undecided = children;
  while (true) {
    const idx_t widest =
      absl::c_max_element(undecided, narrower) - undecided.begin();
    const auto [low, high] = undecided[widest];
    if (low == high) {
      break;
    }
    const idx_t middle = low + (high - low) / 2;
    const RunElement pivot(elements[middle], widest);
    std::array<idx_t, F> before;
    idx_t before_pivot = 0;
    for (idx_t child = 0; child < F; ++child) {
      const auto precedes = [&](const idx_t i) {
        return cmp(RunElement(elements[i], child), pivot);
      };
      const auto& [begin, end] = undecided[child];
      before[child] =
        child == widest ? middle : irs::PartitionIndex(begin, end, precedes);
      before_pivot += before[child] - children[child].first;
    }
    const auto is_skipped = before_pivot < skipped;
    for (idx_t child = 0; child < F; ++child) {
      (is_skipped ? undecided[child].first : undecided[child].second) =
        before[child];
    }
    undecided[widest].first += is_skipped;
  }
  for (idx_t child = 0; child < F; ++child) {
    children[child].first = undecided[child].first;
  }
}

template<typename E, typename O, typename CMP, uint64_t F, uint64_t C>
void MergeSortTree<E, O, CMP, F, C>::BuildPart(const idx_t level_idx,
                                               const idx_t begin,
                                               const idx_t end,
                                               const idx_t run_length) {
  const auto fanout = F;
  const auto cascading = C;

  auto& elements = tree[level_idx].first;
  auto& cascades = tree[level_idx].second;
  const auto& child_level = tree[level_idx - 1];

  const auto child_run_length = run_length / fanout;
  const auto child_base = begin / run_length * run_length;
  if constexpr (std::is_trivially_copyable_v<ElementType> && F <= C) {
    if (child_run_length == 1) {
      std::copy_n(child_level.first.data() + begin, end - begin,
                  elements.data() + begin);
      irs::ordering::UnstableSort(
        std::span(elements).subspan(begin, end - begin), cmp.cmp);
      return;
    }
  }

  Bounds bounds;
  const auto ended = HeadOf(MergeSortTraits<ElementType>::SENTINEL(),
                            MergeSortTraits<idx_t>::SENTINEL());
  const auto head_of = [&](const idx_t child_run) {
    const auto& child = bounds[child_run];
    return child.first < child.second
             ? HeadOf(child_level.first[child.first], child_run)
             : ended;
  };
  for (idx_t child_run = 0; child_run < fanout; ++child_run) {
    const auto child_idx = child_base + child_run * child_run_length;
    bounds[child_run] = {
      OffsetType(std::min<idx_t>(child_idx, count)),
      OffsetType(std::min<idx_t>(child_idx + child_run_length, count))};
  }
  if (begin != child_base) {
    SkipFirst(child_level.first, bounds, begin - child_base);
  }

  auto cascade_idx =
    fanout * (child_base / run_length * (run_length / cascading + 2) +
              (begin - child_base) / cascading);
  const CompareHeads before{cmp};
  std::array<RunHead, fanout> heads;
  irs::ordering::BuildLosers(heads.data(), fanout, head_of, before);
  for (auto element_idx = begin; element_idx < end; ++element_idx) {
    // Add fractional cascading pointers
    // if we are on a fraction boundary
    if (!cascades.empty() && element_idx % cascading == 0) {
      for (idx_t i = 0; i < fanout; ++i) {
        cascades[cascade_idx++] = bounds[i].first;
      }
    }

    const auto child_run = RunOf(heads[0]);
    elements[element_idx] = child_level.first[bounds[child_run].first++];
    irs::ordering::ReplayLosers(heads.data(), fanout, child_run,
                                head_of(child_run), before);
  }

  // Add terminal cascade pointers to the end
  if (!cascades.empty() &&
      end == std::min<idx_t>(child_base + run_length, count)) {
    for (idx_t j = 0; j < 2; ++j) {
      for (idx_t i = 0; i < fanout; ++i) {
        cascades[cascade_idx++] = bounds[i].first;
      }
    }
  }
}

template<typename E, typename O, typename CMP, uint64_t F, uint64_t C>
std::pair<idx_t, idx_t> MergeSortTree<E, O, CMP, F, C>::SelectNth(
  std::span<const FrameBounds> frames, idx_t n) const {
  // Find Nth element in a top-down traversal
  idx_t result = 0;

  // Handle special case of a 0/1-element tree
  if (tree.size() < 2) {
    ++n;

    // Zero element tree always fails
    if (tree[0].first.empty()) {
      return {result, n};
    }

    // Either the element is in the frame or it isn't
    const auto* level_data = tree[0].first.data();
    const auto v = level_data[result];
    for (const auto& frame : frames) {
      n -= (v >= frame.start) && (v < frame.end);
    }

    return {result, n};
  }

  // The first level contains a single run,
  // so the only thing we need is any cascading pointers
  auto level_no = tree.size() - 2;
  idx_t level_width = 1;
  for (idx_t i = 0; i < level_no; ++i) {
    level_width *= FANOUT;
  }

  // First, handle levels with cascading pointers
  const auto min_cascaded = LowestCascadingLevel();
  if (level_no > min_cascaded) {
    // Initialise the cascade indices from the previous level
    using CascadeRange = std::pair<idx_t, idx_t>;
    std::array<CascadeRange, 3> cascades;
    const auto& level = tree[level_no + 1].first;
    for (idx_t f = 0; f < frames.size(); ++f) {
      const auto& frame = frames[f];
      auto& cascade_idx = cascades[f];
      const auto lower_idx = UnsafeNumericCast<idx_t>(
        absl::c_lower_bound(level, frame.start) - level.begin());
      cascade_idx.first = lower_idx / CASCADING * FANOUT;
      const auto upper_idx = UnsafeNumericCast<idx_t>(
        absl::c_lower_bound(level, frame.end) - level.begin());
      cascade_idx.second = upper_idx / CASCADING * FANOUT;
    }

    // Walk the cascaded levels
    for (; level_no >= min_cascaded; --level_no) {
      // The cascade indices into this level are in the previous level
      const auto& level_cascades = tree[level_no + 1].second;

      // Go over all children until we found enough in range
      const auto* level_data = tree[level_no].first.data();
      const auto level_size = tree[level_no].first.size();
      while (true) {
        idx_t matched = 0;
        std::array<CascadeRange, 3> matches;
        for (idx_t f = 0; f < frames.size(); ++f) {
          const auto& frame = frames[f];
          auto& cascade_idx = cascades[f];
          auto& match = matches[f];

          const auto lower_begin =
            level_data + level_cascades[cascade_idx.first];
          const auto lower_end =
            level_data + level_cascades[cascade_idx.first + FANOUT];
          match.first = UnsafeNumericCast<idx_t>(
            std::lower_bound(lower_begin, lower_end, frame.start) - level_data);

          const auto upper_begin =
            level_data + level_cascades[cascade_idx.second];
          const auto upper_end =
            level_data + level_cascades[cascade_idx.second + FANOUT];
          match.second = UnsafeNumericCast<idx_t>(
            std::lower_bound(upper_begin, upper_end, frame.end) - level_data);

          matched += idx_t(match.second - match.first);
        }
        if (matched > n || (result + 1) * level_width >= level_size) {
          // Too much in this level, so move down to leftmost child candidate
          // within the cascade range
          for (idx_t f = 0; f < frames.size(); ++f) {
            auto& cascade_idx = cascades[f];
            auto& match = matches[f];
            cascade_idx.first = (match.first / CASCADING + 2 * result) * FANOUT;
            cascade_idx.second =
              (match.second / CASCADING + 2 * result) * FANOUT;
          }
          break;
        }

        // Not enough in this child, so move right
        for (idx_t f = 0; f < frames.size(); ++f) {
          auto& cascade_idx = cascades[f];
          ++cascade_idx.first;
          ++cascade_idx.second;
        }
        ++result;
        n -= matched;
      }
      result *= FANOUT;
      level_width /= FANOUT;
    }
  }

  // Continue with the uncascaded levels (except the first)
  for (; level_no > 0; --level_no) {
    const auto& level = tree[level_no].first;
    auto range_begin =
      level.begin() + UnsafeNumericCast<int64_t>(result * level_width);
    auto range_end = range_begin + UnsafeNumericCast<int64_t>(level_width);
    while (range_end < level.end()) {
      idx_t matched = 0;
      for (idx_t f = 0; f < frames.size(); ++f) {
        const auto& frame = frames[f];
        const auto lower_match =
          std::lower_bound(range_begin, range_end, frame.start);
        const auto upper_match =
          std::lower_bound(lower_match, range_end, frame.end);
        matched += idx_t(upper_match - lower_match);
      }
      if (matched > n) {
        // Too much in this level, so move down to leftmost child candidate
        // Since we have no cascade pointers left, this is just the start of the
        // next level.
        break;
      }
      // Not enough in this child, so move right
      range_begin = range_end;
      range_end += UnsafeNumericCast<int64_t>(level_width);
      ++result;
      n -= matched;
    }
    result *= FANOUT;
    level_width /= FANOUT;
  }

  // The last level
  const auto* level_data = tree[level_no].first.data();
  ++n;

  for (const auto limit = std::min<idx_t>(result + FANOUT, count);
       result < limit; ++result) {
    const auto v = level_data[result];
    for (const auto& frame : frames) {
      n -= (v >= frame.start) && (v < frame.end);
    }
    if (!n) {
      break;
    }
  }

  return {result, n};
}

template<typename E, typename O, typename CMP, uint64_t F, uint64_t C>
template<typename L>
void MergeSortTree<E, O, CMP, F, C>::AggregateLowerBound(const idx_t lower,
                                                         const idx_t upper,
                                                         const E needle,
                                                         L aggregate) const {
  if (lower >= upper) {
    return;
  }

  D_ASSERT(upper <= tree[0].first.size());

  using IdxRange = std::pair<idx_t, idx_t>;

  // Find the entry point into the tree
  IdxRange run_idx(lower, upper - 1);
  idx_t level_width = 1;
  idx_t level = 0;
  IdxRange prev_run_idx;
  IdxRange curr;
  if (run_idx.first == run_idx.second) {
    curr.first = curr.second = run_idx.first;
  } else {
    do {
      prev_run_idx.second = run_idx.second;
      run_idx.first /= FANOUT;
      run_idx.second /= FANOUT;
      level_width *= FANOUT;
      ++level;
    } while (run_idx.first != run_idx.second);
    curr.second = prev_run_idx.second * level_width / FANOUT;
    curr.first = curr.second;
  }

  // Aggregate layers using the cascading indices
  if (level > LowestCascadingLevel()) {
    IdxRange cascading_idx;
    // Find the initial cascading idcs
    {
      IdxRange entry;
      entry.first = run_idx.first * level_width;
      entry.second = std::min(entry.first + level_width,
                              static_cast<idx_t>(tree[0].first.size()));
      auto* level_data = tree[level].first.data();
      auto entry_idx =
        NumericCast<idx_t>(std::lower_bound(level_data + entry.first,
                                            level_data + entry.second, needle) -
                           level_data);
      cascading_idx.first = cascading_idx.second =
        (entry_idx / CASCADING + 2 * (entry.first / level_width)) * FANOUT;

      // We have to slightly shift the initial CASCADING idcs because at the top
      // level we won't be exactly on a boundary
      auto correction = (prev_run_idx.second - run_idx.second * FANOUT);
      cascading_idx.first -= (FANOUT - correction);
      cascading_idx.second += correction;
    }

    // Aggregate all layers until we reach a layer without cascading indices
    // For the first layer, we already checked we have cascading indices
    // available, otherwise we wouldn't have even searched the entry points.
    // Hence, we use a `do-while` instead of `while`
    do {
      --level;
      level_width /= FANOUT;
      auto* level_data = tree[level].first.data();
      auto& cascading_idcs = tree[level + 1].second;
      // Left side of tree
      // Handle all completely contained runs
      cascading_idx.first += FANOUT - 1;
      while (curr.first - lower >= level_width) {
        // Search based on cascading info from previous level
        const auto* search_begin =
          level_data + cascading_idcs[cascading_idx.first];
        const auto* search_end =
          level_data + cascading_idcs[cascading_idx.first + FANOUT];
        const auto run_pos =
          std::lower_bound(search_begin, search_end, needle, cmp.cmp) -
          level_data;
        // Compute runBegin and pass it to our callback
        const auto run_begin = curr.first - level_width;
        aggregate(level, run_begin, NumericCast<idx_t>(run_pos));
        // Update state for next round
        curr.first -= level_width;
        --cascading_idx.first;
      }
      // Handle the partial last run to find the cascading entry point for the
      // next level
      if (curr.first != lower) {
        const auto* search_begin =
          level_data + cascading_idcs[cascading_idx.first];
        const auto* search_end =
          level_data + cascading_idcs[cascading_idx.first + FANOUT];
        auto idx = NumericCast<idx_t>(
          std::lower_bound(search_begin, search_end, needle, cmp.cmp) -
          level_data);
        cascading_idx.first =
          (idx / CASCADING + 2 * (lower / level_width)) * FANOUT;
      }

      // Right side of tree
      // Handle all completely contained runs
      while (upper - curr.second >= level_width) {
        // Search based on cascading info from previous level
        const auto* search_begin =
          level_data + cascading_idcs[cascading_idx.second];
        const auto* search_end =
          level_data + cascading_idcs[cascading_idx.second + FANOUT];
        const auto run_pos =
          std::lower_bound(search_begin, search_end, needle, cmp.cmp) -
          level_data;
        // Compute runBegin and pass it to our callback
        const auto run_begin = curr.second;
        aggregate(level, run_begin, NumericCast<idx_t>(run_pos));
        // Update state for next round
        curr.second += level_width;
        ++cascading_idx.second;
      }
      // Handle the partial last run to find the cascading entry point for the
      // next level
      if (curr.second != upper) {
        const auto* search_begin =
          level_data + cascading_idcs[cascading_idx.second];
        const auto* search_end =
          level_data + cascading_idcs[cascading_idx.second + FANOUT];
        auto idx = NumericCast<idx_t>(
          std::lower_bound(search_begin, search_end, needle, cmp.cmp) -
          level_data);
        cascading_idx.second =
          (idx / CASCADING + 2 * (upper / level_width)) * FANOUT;
      }
    } while (level >= LowestCascadingLevel());
  }

  // Handle lower levels which won't have cascading info
  if (level) {
    while (--level) {
      level_width /= FANOUT;
      auto* level_data = tree[level].first.data();
      // Left side
      while (curr.first - lower >= level_width) {
        const auto* search_end = level_data + curr.first;
        const auto* search_begin = search_end - level_width;
        const auto run_pos = NumericCast<idx_t>(
          std::lower_bound(search_begin, search_end, needle, cmp.cmp) -
          level_data);
        const auto run_begin = NumericCast<idx_t>(search_begin - level_data);
        aggregate(level, run_begin, run_pos);
        curr.first -= level_width;
      }
      // Right side
      while (upper - curr.second >= level_width) {
        const auto* search_begin = level_data + curr.second;
        const auto* search_end = search_begin + level_width;
        const auto run_pos = NumericCast<idx_t>(
          std::lower_bound(search_begin, search_end, needle, cmp.cmp) -
          level_data);
        const auto run_begin = NumericCast<idx_t>(search_begin - level_data);
        aggregate(level, run_begin, run_pos);
        curr.second += level_width;
      }
    }
  }

  // The last layer
  {
    auto* level_data = tree[0].first.data();
    // Left side
    auto lower_it = lower;
    while (lower_it != curr.first) {
      const auto* search_begin = level_data + lower_it;
      const auto run_begin = lower_it;
      const auto run_pos = run_begin + cmp.cmp(*search_begin, needle);
      aggregate(level, run_begin, run_pos);
      ++lower_it;
    }
    // Right side
    while (curr.second != upper) {
      const auto* search_begin = level_data + curr.second;
      const auto run_begin = curr.second;
      const auto run_pos = run_begin + cmp.cmp(*search_begin, needle);
      aggregate(level, run_begin, run_pos);
      ++curr.second;
    }
  }
}

}  // namespace duckdb

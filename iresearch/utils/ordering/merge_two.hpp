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

#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/ordering/moves.hpp"
#include "iresearch/utils/ordering/tuning.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::ordering {

template<typename T>
struct SortedRange {
  const T* next;
  const T* end;

  size_t Size() const { return static_cast<size_t>(end - next); }
};

namespace detail {

template<typename T>
uintptr_t AddressSum(const T* lhs, const T* rhs) {
  return reinterpret_cast<uintptr_t>(lhs) + reinterpret_cast<uintptr_t>(rhs);
}

template<typename T>
const T* OtherAddress(uintptr_t sum, const T* one) {
  return reinterpret_cast<const T*>(sum - reinterpret_cast<uintptr_t>(one));
}

template<typename T>
class ForwardMerge {
 public:
  ForwardMerge(SortedRange<T> left, SortedRange<T> right, T* out)
    : _left{left.next}, _sum{AddressSum(left.next, right.next)}, _out{out} {}

  const T* Left() const { return _left; }
  const T* Right(size_t step) const {
    return OtherAddress(_sum + step * sizeof(T), _left);
  }

  template<typename Less>
  IRS_FORCE_INLINE void Step(size_t step, Less& less) {
    const T* const right = Right(step);
    const bool take_right = less(*right, *_left);
    CopyOne(_out + step, Pick(take_right, right, _left));
    _left += !take_right;
  }

 private:
  const T* _left;
  uintptr_t _sum;
  T* _out;
};

template<typename T>
class BackwardMerge {
 public:
  BackwardMerge(SortedRange<T> left, SortedRange<T> right, T* end)
    : _left{left.end}, _sum{AddressSum(left.end, right.end)}, _end{end} {}

  const T* Left() const { return _left; }
  const T* Right(size_t step) const {
    return OtherAddress(_sum - step * sizeof(T), _left);
  }

  template<typename Less>
  IRS_FORCE_INLINE void Step(size_t step, Less& less) {
    const T* const right = Right(step) - 1;
    const T* const left = _left - 1;
    const bool take_left = less(*right, *left);
    CopyOne(_end - 1 - step, Pick(take_left, left, right));
    _left -= take_left;
  }

 private:
  const T* _left;
  uintptr_t _sum;
  T* _end;
};

template<typename T, typename Less>
void MergeFromBothEnds(SortedRange<T> left, SortedRange<T> right, T* out,
                       Less& less) {
  T* end = out + left.Size() + right.Size();
  while (const size_t steps = std::min(left.Size(), right.Size()) / 2) {
    ForwardMerge<T> first{left, right, out};
    BackwardMerge<T> last{left, right, end};
    for (size_t step = 0; step < steps; ++step) {
      first.Step(step, less);
      last.Step(step, less);
    }
    left = {first.Left(), last.Left()};
    right = {first.Right(steps), last.Right(steps)};
    out += steps;
    end -= steps;
  }
  while (left.Size() != 0 && right.Size() != 0) {
    const bool take_right = less(*right.next, *left.next);
    CopyOne(out++, Pick(take_right, right.next, left.next));
    right.next += take_right;
    left.next += !take_right;
  }
  const SortedRange<T> rest = left.Size() != 0 ? left : right;
  CopyItems(out, rest.next, rest.Size());
}

template<typename T, typename Less>
size_t LeftAmongFirst(const SortedRange<T>& left, const SortedRange<T>& right,
                      size_t first, Less& less) {
  return PartitionIndex(
    first - std::min(first, right.Size()), std::min(first, left.Size()),
    [&](size_t i) { return !less(right.next[first - i - 1], left.next[i]); });
}

template<typename T>
struct MergePart {
  SortedRange<T> left;
  SortedRange<T> right;
  T* out;
};

template<typename T, typename Less, size_t... I>
void MergeTogether(std::array<MergePart<T>, sizeof...(I)>& parts, size_t steps,
                   Less& less, std::index_sequence<I...>) {
  ForwardMerge<T> merges[] = {{parts[I].left, parts[I].right, parts[I].out}...};
  for (size_t step = 0; step < steps; ++step) {
    (merges[I].Step(step, less), ...);
  }
  ((parts[I].left.next = merges[I].Left(),
    parts[I].right.next = merges[I].Right(steps), parts[I].out += steps),
   ...);
}

template<typename T, typename Less>
void MergeInParts(SortedRange<T> left, SortedRange<T> right, T* out,
                  Less& less) {
  constexpr size_t kParts = 4;
  const size_t total = left.Size() + right.Size();
  std::array<MergePart<T>, kParts> parts;
  const T* left_begin = left.next;
  const T* right_begin = right.next;
  for (size_t part = 0; part < kParts; ++part) {
    const size_t end = total * (part + 1) / kParts;
    const size_t from_left = LeftAmongFirst(left, right, end, less);
    const T* const left_end = left.next + from_left;
    const T* const right_end = right.next + (end - from_left);
    parts[part] = {{left_begin, left_end},
                   {right_begin, right_end},
                   out + total * part / kParts};
    left_begin = left_end;
    right_begin = right_end;
  }
  while (true) {
    size_t steps = total;
    for (const MergePart<T>& part : parts) {
      steps = std::min({steps, part.left.Size(), part.right.Size()});
    }
    if (steps == 0) {
      break;
    }
    MergeTogether(parts, steps, less, std::make_index_sequence<kParts>{});
  }
  for (const MergePart<T>& part : parts) {
    MergeFromBothEnds(part.left, part.right, part.out, less);
  }
}

template<typename T, typename GoesBefore>
void MergeFewInto(SortedRange<T> many, SortedRange<T> few, T* out,
                  GoesBefore goes_before) {
  const size_t step = std::max<size_t>(many.Size() / few.Size() / 4, 1);
  for (; few.next != few.end; ++few.next) {
    const size_t before = GallopIndex(
      0, many.Size(),
      [&](size_t i) { return goes_before(many.next[i], *few.next); }, step);
    CopyItems(out, many.next, before);
    out += before;
    many.next += before;
    CopyOne(out++, few.next);
  }
  CopyItems(out, many.next, many.Size());
}

}  // namespace detail

template<typename T, typename Less>
T* MergeTwo(SortedRange<T> left, SortedRange<T> right, T* out, Less less) {
  const size_t total = left.Size() + right.Size();
  if (left.Size() == 0 || right.Size() == 0) {
    detail::CopyItems(out, left.Size() != 0 ? left.next : right.next, total);
  } else if (left.Size() / right.Size() >= tuning::kUneven) {
    detail::MergeFewInto(left, right, out, [&](const T& item, const T& limit) {
      return !less(limit, item);
    });
  } else if (right.Size() / left.Size() >= tuning::kUneven) {
    detail::MergeFewInto(right, left, out, [&](const T& item, const T& limit) {
      return less(item, limit);
    });
  } else if (total >= tuning::kMergedInParts) {
    detail::MergeInParts(left, right, out, less);
  } else {
    detail::MergeFromBothEnds(left, right, out, less);
  }
  return out + total;
}

template<typename T, typename Less>
T* MergePairwise(T* from, T* to, std::span<size_t> ends, Less less) {
  for (size_t ranges = ends.size(); ranges > 1; ranges = (ranges + 1) / 2) {
    size_t begin = 0;
    for (size_t i = 0; i < ranges; i += 2) {
      const size_t middle = ends[i];
      const size_t end = i + 1 < ranges ? ends[i + 1] : middle;
      MergeTwo<T>({from + begin, from + middle}, {from + middle, from + end},
                  to + begin, less);
      ends[i / 2] = end;
      begin = end;
    }
    std::swap(from, to);
  }
  return from;
}

template<typename T, typename Less>
T* MergeAdjacent(T* items, size_t middle, size_t n, T* spare, Less less) {
  T* const split = items + middle;
  T* const begin = std::upper_bound(items, split, *split, less);
  if (begin == split) {
    return items;
  }
  T* const end = std::lower_bound(split, items + n, split[-1], less);
  const auto before = static_cast<size_t>(begin - items);
  const auto mixed = static_cast<size_t>(end - begin);
  if (mixed <= n / 2) {
    MergeTwo<T>({begin, split}, {split, end}, spare, less);
    detail::CopyItems(begin, spare, mixed);
    return items;
  }
  detail::CopyItems(spare, items, before);
  T* const rest =
    MergeTwo<T>({begin, split}, {split, end}, spare + before, less);
  detail::CopyItems(rest, end, n - before - mixed);
  return spare;
}

}  // namespace irs::ordering

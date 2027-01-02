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
#include <cstdint>
#include <memory>
#include <utility>

#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/bitset/of.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/search/docs/root.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::docs {

class BooleanBitset : public Root {
 public:
  explicit BooleanBitset(detail::FoldPtr set) noexcept : _set{std::move(set)} {}

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* IRS_RESTRICT out) final {
    constexpr auto kBits = detail::BitsetStorage::kBits;
    const auto* const words = _set->Words();
    const uint64_t total = uint64_t{_set->WordCount()} * kBits;
    const uint32_t lo = min;
    const uint64_t hi = std::min<uint64_t>(
      doc_limits::eof(max) ? total : static_cast<uint32_t>(max), total);
    if (lo >= hi) {
      return 0;
    }
    const uint32_t first = lo / kBits;
    const uint32_t last = (hi - 1) / kBits;
    if (lo % kBits == 0 && hi % kBits == 0) {
      return MaterializeRange(lo, words + first, last - first + 1, out) - out;
    }
    const auto head = words[first] & HeadMask(lo);
    if (first == last) {
      return MaterializeWord(first * kBits, head & TailMask(hi), out) - out;
    }
    auto* end = MaterializeWord(first * kBits, head, out);
    end = MaterializeRange((first + 1) * kBits, words + first + 1,
                           last - first - 1, end);
    end = MaterializeWord(last * kBits, words[last] & TailMask(hi), end);
    return end - out;
  }

  doc_id_t SkipTo(doc_id_t min, doc_id_t max) final {
    constexpr auto kBits = detail::BitsetStorage::kBits;
    const auto* const words = _set->Words();
    const auto count = _set->WordCount();
    uint32_t at = min / kBits;
    if (at >= count) {
      return doc_limits::kEOF;
    }
    const auto end = std::min((max - 1) / kBits + 1, count);
    auto word = words[at] & HeadMask(min);
    while (word == 0) {
      if (++at >= end) {
        return max;
      }
      word = words[at];
    }
    return at * kBits + std::countr_zero(word);
  }

 private:
  detail::FoldPtr _set;
};

}  // namespace irs::docs
namespace irs::detail {

template<>
inline constexpr uint64_t kFoldPostings<docs::Root::ptr> = 4;
template<>
inline constexpr FoldEmit kFoldEmit<docs::Root::ptr>{0.0, 1.0, true};

template<>
struct BitsetNode<docs::Root::ptr> {
  static docs::Root::ptr Make(FoldPtr set, TableFilter*) {
    return std::make_unique<docs::BooleanBitset>(std::move(set));
  }
};

}  // namespace irs::detail

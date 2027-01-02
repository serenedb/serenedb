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
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/count/root.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/meta/empty.hpp"

namespace irs::count {

template<typename Table>
class BooleanBitset : public Root {
 public:
  BooleanBitset(detail::FoldPtr set, Table table) noexcept
    : _set{std::move(set)}, _table{table} {}

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    constexpr auto kBits = detail::BitsetStorage::kBits;
    const auto* const words = _set->Words();
    const auto bits = uint64_t{_set->WordCount()} * kBits;
    const uint32_t lo = min;
    const uint32_t end = max;
    const auto hi = std::min<uint64_t>(doc_limits::eof(max) ? bits : end, bits);
    if (lo >= hi) {
      return 0;
    }
    if constexpr (kTable) {
      const auto first = static_cast<uint32_t>(lo / kBits);
      const auto end_word = static_cast<uint32_t>((hi - 1) / kBits) + 1;
      uint64_t batch[kBatchWords];
      uint64_t total = 0;
      for (auto at = first; at < end_word;) {
        if (!AnyBitSet(words + at, std::min(kWindowWords, end_word - at))) {
          at += kWindowWords;
          continue;
        }
        const auto n = std::min(kBatchWords, end_word - at);
        std::copy_n(words + at, n, batch);
        if (at == first) {
          batch[0] &= HeadMask(lo);
        }
        if (at + n == end_word) {
          batch[n - 1] &= TailMask(hi);
        }
        total += _table.CountAndClear(at * kBits, batch, n);
        at += n;
      }
      return total + _table.CountWaiting();
    } else {
      return CountBitRange(words, lo, hi);
    }
  }

 private:
  static constexpr bool kTable = !std::is_same_v<Table, utils::Empty>;
  static constexpr uint32_t kWindowWords = detail::kWindowWords;
  static constexpr uint32_t kBatchWords = 8 * kWindowWords;

  detail::FoldPtr _set;
  [[no_unique_address]] detail::Narrowing<Table> _table;
};

}  // namespace irs::count
namespace irs::detail {

template<>
inline constexpr uint64_t kFoldPostings<count::Root::ptr> = 4;
template<>
inline constexpr FoldEmit kFoldEmit<count::Root::ptr>{0.3, 1.0, false};

template<>
struct BitsetNode<count::Root::ptr> {
  static count::Root::ptr Make(FoldPtr set, TableFilter* table) {
    if (table) {
      return std::make_unique<count::BooleanBitset<TableFilter*>>(
        std::move(set), table);
    }
    return std::make_unique<count::BooleanBitset<utils::Empty>>(std::move(set),
                                                                utils::Empty{});
  }
};

}  // namespace irs::detail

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
#include <utility>

#include "iresearch/search/count/root.hpp"
#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/bitset_storage.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/detail/table_filter.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/empty.hpp"

namespace irs::count {

template<typename Table>
class BooleanBitset final : public Root {
 public:
  BooleanBitset(PlanMemory& memory, detail::BitsetBuckets&& buckets,
                const duckdb::InputFile* doc, doc_id_t docs_count, Table table)
    : _memory{memory},
      _buckets{std::move(buckets)},
      _doc{doc},
      _docs_count{docs_count},
      _table{table} {}

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    constexpr auto kMin = detail::BitsetStorage::kMin;
    constexpr auto kBits = detail::BitsetStorage::kBits;
    if (!_built) {
      _set = detail::BuildBitset(_memory, _buckets, _doc, _docs_count);
      _built = true;
    }
    const auto bits = uint64_t{_set.WordCount()} * kBits;
    const auto lo = uint64_t{min} - kMin;
    const auto hi =
      std::min<uint64_t>(doc_limits::eof(max) ? bits : max - kMin, bits);
    if (lo >= hi) {
      return 0;
    }
    if constexpr (kTable) {
      auto* const words = _set.Words();
      const auto first = static_cast<uint32_t>(lo / kBits);
      const auto last = static_cast<uint32_t>((hi - 1) / kBits);
      const auto head = HeadMask(lo);
      const auto tail = TailMask(hi);
      if (first == last) {
        uint64_t edge = words[first] & head & tail;
        return _table.Count(kMin + first * kBits, &edge, 1);
      }
      uint64_t edge = words[first] & head;
      auto total = _table.Count(kMin + first * kBits, &edge, 1);
      if (last - first > 1) {
        total += _table.Count(kMin + (first + 1) * kBits, words + first + 1,
                              last - first - 1);
      }
      edge = words[last] & tail;
      return total + _table.Count(kMin + last * kBits, &edge, 1);
    } else {
      return CountBitRange(_set.Words(), lo, hi);
    }
  }

 private:
  static constexpr bool kTable = !std::is_same_v<Table, utils::Empty>;

  PlanMemory& _memory;
  detail::BitsetBuckets _buckets;
  detail::BitsetStorage _set;
  bool _built = false;
  const duckdb::InputFile* _doc;
  doc_id_t _docs_count;
  [[no_unique_address]] detail::Narrowing<Table> _table;
};

}  // namespace irs::count
namespace irs::detail {

template<>
inline constexpr uint64_t kFoldPostings<count::Root::ptr> = 4;
template<>
inline constexpr FoldEmit kFoldEmit<count::Root::ptr>{0.3, 1.0, false};

template<>
inline constexpr bool kKeepsBuckets<count::Root::ptr> = true;

template<>
struct BitsetNode<count::Root::ptr> {
  template<typename P>
  static count::Root::ptr Make(PlanMemory& memory, BitsetBuckets&& buckets,
                               const duckdb::InputFile* doc,
                               doc_id_t docs_count, TableFilter* table) {
    if (table != nullptr) {
      return MakeArenaUnique<count::BooleanBitset<TableFilter*>>(
        memory, memory, std::move(buckets), doc, docs_count, table);
    }
    return MakeArenaUnique<count::BooleanBitset<utils::Empty>>(
      memory, memory, std::move(buckets), doc, docs_count, utils::Empty{});
  }
};

}  // namespace irs::detail

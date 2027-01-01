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
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/search/bitset/exclude_block.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/boolean/window_base.hpp"
#include "iresearch/search/count/root.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::count {

template<typename Lead, typename Others, typename Optional, typename Excludes,
         typename Table>
class BooleanWindow : public Root,
                      detail::WindowClauses<Lead, Others, Optional, Excludes> {
  using Clauses = detail::WindowClauses<Lead, Others, Optional, Excludes>;
  using Clauses::_excludes;
  using Clauses::_lead;
  using Clauses::_optional;
  using Clauses::_others;
  using Clauses::FillClauses;
  using Clauses::KeepBatch;
  using Clauses::kExcludes;
  using Clauses::kLead;
  using Clauses::kOptional;
  using Clauses::kOthers;

 public:
  static constexpr bool kBatches = kLead && detail::kBatchLead<Lead>;
  static_assert(kLead != kOptional);

  template<typename... Args>
  explicit BooleanWindow(Table table, Args&&... args)
    : Clauses{std::forward<Args>(args)...}, _table{table} {}

  uint64_t Run(doc_id_t begin, doc_id_t end) final {
    const auto total = Walk(begin, end);
    return total + _table.CountWaiting();
  }

 private:
  uint64_t Walk(doc_id_t begin, doc_id_t end) {
    uint64_t total = 0;
    doc_id_t min = begin;

    for (;;) {
      if constexpr (kOptional) {
        if (_optional.Exhausted()) {
          return total;
        }
      }
      if (!_table.Skip(min) || min >= end) {
        return total;
      }
      if constexpr (kBatches) {
        min = _lead.Seek(min);
        if (min >= end) {
          return total;
        }
        if (_lead.Batches()) {
          const auto rest = _lead.Rest(end);
          total += Sift(rest.data(), static_cast<uint32_t>(rest.size()));
          min = rest.back() + 1;
          continue;
        }
      }
      SDB_ASSERT(min <= doc_limits::kEOF - detail::kWindowDocs);
      const auto from = std::max(detail::WindowStart(min), _filled);
      const doc_id_t max = std::min<doc_id_t>(from + detail::kWindowDocs, end);
      _filled = max;

      auto* const words = _mask.data();
      const auto next = FillClauses(from, max, words);
      words[0] &= HeadMask(min - from);

      total +=
        _table.CountAndClear(from, words, detail::WindowWords(from, max));

      if (next >= end) {
        return total;
      }
      min = next;
    }
  }

  uint64_t Sift(const doc_id_t* in, uint32_t n) {
    auto* const out = _found.data();
    if constexpr (detail::Narrowing<Table>::kTable) {
      return _table.Run(out, nullptr, KeepBatch(in, n, out));
    } else {
      if constexpr (kOthers) {
        n = _others.Keep(in, n, out);
        in = out;
      }
      if constexpr (!kExcludes) {
        return n;
      } else if constexpr (requires { _excludes.Drop(in, n, out); }) {
        return _excludes.Drop(in, n, out);
      } else {
        return n - detail::CountExcluded(_excludes, in, n);
      }
    }
  }

  detail::Scratch _mask{};
  doc_id_t _filled = doc_limits::kMin;
  [[no_unique_address]] utils::Need<
    kBatches,
    SlackBuf<doc_id_t, doc_limits::kBlockSize, doc_limits::kDocsSlack>> _found;
  [[no_unique_address]] detail::Narrowing<Table> _table;
};

}  // namespace irs::count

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

#include <array>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

#include "iresearch/search/count/root.hpp"
#include "iresearch/search/detail/table_filter.hpp"
#include "iresearch/search/lead/concept.hpp"
#include "iresearch/utils/empty.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::count {

template<lead::Type Node, typename Table>
class Walk : public Root {
 public:
  static constexpr bool kTable = !std::is_same_v<Table, utils::Empty>;
  static constexpr uint32_t kRun = 2048;
  static constexpr bool kRuns =
    requires(Node& node, doc_id_t& doc) { node.Take(doc, doc, kRun); };

  template<typename... Args>
  Walk(Table table, Args&&... args)
    : _node{std::forward<Args>(args)...}, _table{table} {}

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    if constexpr (!kTable) {
      return lead::Count(_node, min, max);
    } else {
      uint64_t total = 0;
      auto doc = lead::SeekBelow(_node, min, max);
      while (doc < max) {
        const auto live = _table.Live(doc);
        if (live != doc) {
          doc = lead::SeekBelow(_node, live, max);
          continue;
        }
        if constexpr (kRuns) {
          const auto first = doc;
          total += _table.CountRun(
            first, _node.Take(doc, max, std::numeric_limits<uint32_t>::max()));
        } else {
          const auto n = lead::Gather(_node, doc, max, _docs.data(), kRun);
          total += _table.Run(_docs.data(), nullptr, n);
        }
      }
      return total;
    }
  }

 private:
  Node _node;
  [[no_unique_address]] utils::Need<kTable && !kRuns,
                                    std::array<doc_id_t, kRun>> _docs;
  [[no_unique_address]] detail::Narrowing<Table> _table;
};

}  // namespace irs::count

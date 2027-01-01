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
#include <span>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace sdb::connector {

class ColFilterVerify : public irs::detail::TableFilter {
 public:
  void Begin(const irs::SegmentView& seg,
             std::span<const irs::ColFilterSpec> active,
             duckdb::ClientContext& context, irs::ColFilterStateCache& states);

  bool Empty() const noexcept { return _chain.Empty() && !_score_state; }

  bool Foldable() const noexcept final { return !_score_state; }

  irs::doc_id_t Live(irs::doc_id_t doc) final {
    const auto row = static_cast<uint32_t>(doc);
    uint64_t dead = 0;
    for (auto* chain : {&_chain, &_checks}) {
      dead = chain->Empty() ? dead : std::max(dead, chain->DeadUntil(row));
    }
    return dead == 0 ? doc : static_cast<irs::doc_id_t>(dead);
  }

  uint32_t Narrow(irs::doc_id_t* docs, irs::score_t* scores, uint32_t n) final;

  uint32_t Narrow(irs::doc_id_t base, const uint64_t* in, uint64_t* out,
                  irs::score_t* scores, uint32_t words) final;

  uint64_t CountWaiting() final { return Last().CountWaiting(); }

  uint64_t CountAndClear(irs::doc_id_t base, uint64_t* mask,
                         uint32_t words) final;

  void Rewind() final {
    if (_ctx) {
      _chain.Rewind(*_ctx);
      _checks.Rewind(*_ctx);
    }
  }

  irs::detail::PointRead PointReads() const noexcept final {
    using enum irs::detail::PointRead;
    if (_score_state || _chain.Empty()) {
      return None;
    }
    const auto reads = _chain.PointReads();
    if (_checks.Empty() || reads == None) {
      return reads;
    }
    const auto checks = _checks.PointReads();
    return checks == None ? None : std::max(reads, checks);
  }

  bool Admits(irs::doc_id_t doc) final {
    if (PointReads() == irs::detail::PointRead::None) {
      return TableFilter::Admits(doc);
    }
    const auto row = static_cast<uint32_t>(doc);
    return _chain.AdmitRow(row) && (_checks.Empty() || _checks.AdmitRow(row));
  }

  double Share() const final;

  uint64_t CertainRows() const noexcept final {
    return _chain.CertainRows() + _checks.CertainRows();
  }

 private:
  irs::ColFilterChain& Last() noexcept {
    return _checks.Empty() ? _chain : _checks;
  }

  std::unique_ptr<irs::ReadContext> _ctx;
  irs::ColFilterChain _chain;
  irs::ColFilterChain _checks;
  irs::ColFilterSplit _split;
  std::span<const irs::ColFilterSpec> _active;
  duckdb::TableFilterState* _score_state = nullptr;
};

}  // namespace sdb::connector

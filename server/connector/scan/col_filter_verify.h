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

#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/search/detail/table_filter.hpp>
#include <iresearch/search/detail/vector_slots.hpp>
#include <memory>
#include <span>

#include "connector/score_emit.h"

namespace sdb::connector {

struct ScanGlobalState;

class ColFilterVerify : public irs::detail::TableFilter {
 public:
  void Begin(const ScanGlobalState& g, const irs::SegmentView& seg,
             std::span<const irs::ColFilterSpec> active,
             irs::ColFilterStateCache& states);

  void SetRescorer(irs::detail::RawVectorReader* rescorer) noexcept {
    _rescorer = rescorer;
  }

  bool Empty() const noexcept {
    return _chain.Empty() && _score_filter == nullptr;
  }

  bool Foldable() const noexcept final { return !_score_filter; }

  irs::doc_id_t Live(irs::doc_id_t doc) final {
    if (_chain.Empty()) {
      return doc;
    }
    const auto dead = _chain.DeadUntil(doc - irs::doc_limits::min());
    return dead == 0
             ? doc
             : irs::doc_limits::min() + static_cast<irs::doc_id_t>(dead);
  }

  uint32_t Narrow(irs::doc_id_t* docs, irs::score_t* scores, uint32_t n) final;

  uint32_t Narrow(irs::doc_id_t base, const uint64_t* in, uint64_t* out,
                  irs::score_t* scores, uint32_t words) final;

  uint32_t NarrowScores(irs::doc_id_t* docs, irs::score_t* scores,
                        uint32_t n) final;

  bool MayPassBelow(irs::score_t score) final;

  uint64_t CountAndClear(irs::doc_id_t base, uint64_t* mask,
                         uint32_t words) final;

  void Rewind() final {
    if (_ctx) {
      _chain.Rewind(*_ctx);
    }
  }

  irs::detail::PointRead PointReads() const noexcept final {
    if (_score_filter || _chain.Empty()) {
      return irs::detail::PointRead::None;
    }
    return _chain.PointReads();
  }

  bool Admits(irs::doc_id_t doc) final {
    if (PointReads() == irs::detail::PointRead::None) {
      return TableFilter::Admits(doc);
    }
    return _chain.AdmitRow(doc - irs::doc_limits::min());
  }

  double Share() const final;

 private:
  std::unique_ptr<irs::ReadContext> _ctx;
  irs::ColFilterChain _chain;
  std::span<const irs::ColFilterSpec> _active;
  const duckdb::TableFilter* _score_filter = nullptr;
  duckdb::TableFilterState* _score_state = nullptr;
  const VectorScorerOptions* _vector_scorer = nullptr;
  ScoreSource _source = ScoreSource::Exact;
  irs::detail::RawVectorReader* _rescorer = nullptr;
};

}  // namespace sdb::connector

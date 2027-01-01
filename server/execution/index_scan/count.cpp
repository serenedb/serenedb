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

#include <algorithm>
#include <utility>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/count/make.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {
namespace {

constexpr uint64_t kEmitSlice = 64 * STANDARD_VECTOR_SIZE;

void FinishRoot(CountLocalState& l) {
  if (l.root) {
    l.local_count += l.root->Finish();
    l.root.reset();
    l.root_seg = std::numeric_limits<uint32_t>::max();
  }
}

uint64_t ClaimCounted(ScanGlobalState& g) {
  auto counted = g.counted.load(std::memory_order_relaxed);
  uint64_t take = 0;
  do {
    take = std::min(counted, std::max(kEmitSlice, counted / g.workers));
  } while (take != 0 && !g.counted.compare_exchange_weak(
                          counted, counted - take, std::memory_order_relaxed));
  return take;
}

}  // namespace

void RunCountScan(duckdb::TableFunctionInput&, ScanGlobalState& g,
                  CountLocalState& l, duckdb::DataChunk& output) {
  const auto wanted = g.row_limit.IsValid()
                        ? g.row_limit.GetIndex()
                        : std::numeric_limits<uint64_t>::max();
  while (l.to_emit == 0 && l.local_count < wanted && NextLiveUnit(g, l)) {
    const auto& unit = l.unit;
    const auto& sub = g.reader[unit.seg];
    if (unit.whole && l.seg_cls.active.empty() && !g.ClaimedWhere() &&
        !g.vector_scorer) {
      const auto rows = AllRows(l);
      l.local_count +=
        rows.end - rows.begin - DeletedRows(sub, rows.begin, rows.end);
    } else {
      auto row = unit.rows.begin;
      if (l.root_seg != unit.seg || row < l.root_end) {
        FinishRoot(l);
        const auto& seg_query = EnsureSegmentQuery(g, &l, unit.seg);
        auto* table = BeginVerify(l.col_verify, sub, g, l);
        auto plan = irs::count::MakeRoot(
          seg_query,
          {.table = table, .span = g.UnitSpan(unit), .partial = true});
        EnsurePlanned(plan != nullptr);
        l.root = std::move(plan);
        l.root_seg = unit.seg;
      }
      do {
        const irs::doc_id_t begin = row;
        row = l.rows_end;
        const irs::doc_id_t end = row;
        l.local_count +=
          l.root->Run(begin, row == sub.Docs() ? irs::doc_limits::kEOF : end);
      } while (MoreRows(g, l));
      l.local_count += l.root->Finish();
      l.root_end = row;
    }
    FinishUnit(g, l);
  }
  FinishRoot(l);
  if (l.local_count != 0) {
    g.counted.fetch_add(std::exchange(l.local_count, 0),
                        std::memory_order_relaxed);
  }
  if (l.to_emit == 0) {
    l.to_emit = ClaimCounted(g);
  }
  const auto batch = std::min<uint64_t>(l.to_emit, STANDARD_VECTOR_SIZE);
  l.to_emit -= batch;
  if (batch != 0) {
    WriteVirtualColumns(g, batch, nullptr, output);
  }
  output.SetChildCardinality(batch);
}

}  // namespace sdb::connector

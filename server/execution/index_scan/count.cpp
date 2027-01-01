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

uint64_t ClaimCounted(ScanGlobalState& g) {
  auto counted = g.counted.load(std::memory_order_relaxed);
  uint64_t take = 0;
  do {
    take = std::min(counted, std::max(kEmitSlice, counted / g.workers));
  } while (take != 0 && !g.counted.compare_exchange_weak(
                          counted, counted - take, std::memory_order_relaxed));
  return take;
}

uint64_t CountUnit(ScanGlobalState& g, CountLocalState& l) {
  const auto& unit = l.unit;
  const auto& sub = g.reader[unit.seg];
  if (unit.whole && l.seg_cls.active.empty() && !g.ClaimedWhere() &&
      !g.vector_scorer) {
    return sub.LiveDocs();
  }
  const auto range = g.RangeOf(unit);
  if (!l.root || l.root_seg != unit.seg || range.begin < l.root_end) {
    l.root.reset();
    const auto& seg_query = EnsureSegmentQuery(g, &l, unit.seg);
    auto* table = BeginVerify(l.col_verify, sub, g, l);
    l.root = irs::count::MakeRoot(
      seg_query, {.table = table, .span = g.UnitSpan(unit), .partial = true});
    EnsurePlanned(l.root != nullptr);
    l.root_seg = unit.seg;
  }
  l.root_end = range.end;
  const auto counted = l.root->Run(range.begin, range.end);
  return counted + l.root->Finish();
}

}  // namespace

void RunCountScan(duckdb::TableFunctionInput&, ScanGlobalState& g,
                  CountLocalState& l, duckdb::DataChunk& output) {
  while (l.to_emit == 0) {
    if (!NextLiveUnit(g, l)) {
      l.root.reset();
      l.to_emit = ClaimCounted(g);
      break;
    }
    const auto counted = CountUnit(g, l);
    FinishUnit(g, l);
    l.to_emit = std::min(counted, kEmitSlice);
    if (l.to_emit != counted) {
      g.counted.fetch_add(counted - l.to_emit, std::memory_order_relaxed);
    }
  }
  const auto batch = std::min<uint64_t>(l.to_emit, STANDARD_VECTOR_SIZE);
  l.to_emit -= batch;
  if (batch != 0) {
    WriteVirtualColumns(g, batch, nullptr, output);
  }
  output.SetChildCardinality(batch);
}

}  // namespace sdb::connector

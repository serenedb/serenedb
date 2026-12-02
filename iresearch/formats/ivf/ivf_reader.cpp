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

#include "iresearch/formats/ivf/ivf_reader.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/vector/array_vector.hpp>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/search/detail/vector_filter_util.hpp"
#include "iresearch/search/queries/vector_similarity_query.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

uint32_t IvfAutoNprobe(uint64_t rows, uint32_t posting_size, uint32_t top_k,
                       uint64_t leaves) noexcept {
  const uint64_t posting = std::max<uint32_t>(posting_size, 1);
  const uint64_t lists =
    leaves != 0 ? leaves
                : std::max<uint64_t>((rows + posting - 1) / posting, 1);
  const double k = std::max<uint32_t>(top_k, 10);
  const double n =
    std::ceil(1.3 * std::log10(k) * std::sqrt(static_cast<double>(lists)));
  return static_cast<uint32_t>(std::clamp(n, 1.0, static_cast<double>(lists)));
}

uint32_t IvfSearchBeam(uint32_t nprobe, uint32_t min_fanout,
                       uint32_t max_fanout) noexcept {
  const auto beam = std::max(nprobe, min_fanout);
  return max_fanout != 0 ? std::min(beam, max_fanout) : beam;
}

VectorDistanceFn ResolveScoringDistance(VectorMetric metric) {
  VectorDistanceFn fn = nullptr;
  Resolve(metric,
          [&]<VectorMetric Metric>() { fn = &ComputeDistance<Metric>; });
  return fn;
}

bool VectorMetricIsAngular(VectorMetric metric) noexcept {
  return metric == VectorMetric::InnerProduct || metric == VectorMetric::Cosine;
}

score_t RadiusThreshold(VectorMetric metric, float radius) noexcept {
  return VectorMetricIsAngular(metric) ? radius : -radius;
}

IvfVectorReader::IvfVectorReader(const ColumnReader& vector_column,
                                 ReadContext& ctx)
  : _d{static_cast<uint32_t>(vector_column.ArraySize())},
    _reader{&vector_column},
    _ctx{&ctx},
    _scan{vector_column.InitScan(ctx)} {
  SDB_ASSERT(vector_column.Child());
}

void IvfVectorReader::Seek(uint64_t row) {
  if (row < _reader->GatherCursor(_scan)) {
    _scan = _reader->InitScan(*_ctx);
  }
  if (const uint64_t cur = _reader->GatherCursor(_scan); row > cur) {
    _reader->Skip(_scan, static_cast<duckdb::idx_t>(row - cur));
  }
}

const float* IvfVectorReader::ReadDocBatch(doc_id_t first, size_t count) {
  SDB_ASSERT(count >= 1);
  const uint64_t row0 = static_cast<uint64_t>(first) - doc_limits::min();
  if (count > _cap) {
    _cap = count;
    _cache =
      duckdb::VectorCache(duckdb::Allocator::DefaultAllocator(),
                          _reader->Type(), static_cast<duckdb::idx_t>(_cap));
  }
  duckdb::Vector out{_cache};
  Seek(row0);
  _reader->Scan(_scan, out, static_cast<duckdb::idx_t>(count));
  return duckdb::FlatVector::GetData<float>(
    duckdb::ArrayVector::GetChildMutable(out));
}

std::shared_ptr<const QuantizerStats> IvfIndex::QuantStats(
  duckdb::InputFileReader& idx_in, VectorQuantization quant,
  VectorMetric metric) const {
  {
    absl::ReaderMutexLock lock{&_stats_mutex};
    if (_stats && _stats_quant == quant && _stats_metric == metric) {
      return _stats;
    }
  }
  idx_in.Seek(_tree.QuantStatsOffset());
  auto stats = ReadQuantizerStats(idx_in, quant,
                                  static_cast<uint32_t>(_tree.Dim()), metric);
  absl::MutexLock lock{&_stats_mutex};
  _stats = stats;
  _stats_quant = quant;
  _stats_metric = metric;
  return stats;
}

QueryBuilder::ptr IvfIndex::PrepareKnn(const SubReader& segment,
                                       const PrepareContext& ctx,
                                       const VectorFilterOptions& opts,
                                       uint32_t effort,
                                       AnnQueryCache* /*cache*/) const {
  VectorState state{ctx.memory};
  QueryBuilder::ptr inner;
  const auto nprobe =
    effort != 0
      ? effort
      : IvfAutoNprobe(segment.docs_count(), opts.posting_size, opts.top_k,
                      _tree.Levels() == 1 ? _tree.RootSize() : 0);
  if (!PrepareVectorState(*this, segment, ctx, opts, nprobe, state, inner,
                          CodebookUse::Search,
                          IvfSearchBeam(nprobe, opts.min_search_fanout,
                                        opts.max_search_fanout))) {
    return QueryBuilder::Empty();
  }
  state.top_k = opts.top_k;
  state.rescore_width = opts.rescore_width;

  auto query = memory::make_tracked<KnnVectorQuery>(
    ctx.memory, segment, std::move(state), std::span<const float>{opts.query},
    opts.metric, ctx.boost,
    PrefilterOf(std::move(inner), opts.index_part, opts.has_column_part,
                segment, ctx));
  query->SetStats(ctx.Record());
  return query;
}

QueryBuilder::ptr IvfIndex::PrepareRange(const SubReader& segment,
                                         const PrepareContext& ctx,
                                         const VectorFilterOptions& opts,
                                         float radius, bool inclusive,
                                         uint32_t /*effort*/,
                                         AnnQueryCache* /*cache*/) const {
  VectorState state{ctx.memory};
  QueryBuilder::ptr inner;
  if (!PrepareVectorState(*this, segment, ctx, opts,
                          std::numeric_limits<uint32_t>::max(), state, inner,
                          CodebookUse::Range)) {
    return QueryBuilder::Empty();
  }

  auto query = memory::make_tracked<RangeVectorQuery>(
    ctx.memory, segment, std::move(state), std::span<const float>{opts.query},
    opts.metric, radius, inclusive, ctx.boost,
    PrefilterOf(std::move(inner), opts.index_part, opts.has_column_part,
                segment, ctx));
  query->SetStats(ctx.Record());
  return query;
}

}  // namespace irs

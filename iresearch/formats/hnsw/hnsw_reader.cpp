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

#include "iresearch/formats/hnsw/hnsw_reader.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/queries/hnsw_query.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

std::span<const float> NormalizedQuery(TrackedVector<float>& normalized,
                                       std::span<const float> query,
                                       VectorMetric metric, uint32_t d) {
  if (metric != VectorMetric::Cosine) {
    return query;
  }
  normalized.resize(query.size());
  duckdb::L2NormalizeOp::Operation(query.data(), normalized.data(), d);
  return normalized;
}

}  // namespace

const HnswData& HnswIndex::Load(Parallel parallel) const {
  return _data.Get([&] {
    duckdb::InputFileReader in{_file};
    in.Seek(_meta.offset);
    return Decode(in, parallel);
  });
}

HnswData HnswIndex::Decode(duckdb::InputFileReader& in,
                           Parallel parallel) const {
  const auto check_end = [&] {
    if (in.Position() != _meta.offset + _meta.size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INDEX_CORRUPTED),
        ERR_MSG("HNSW index of field ", _field, " ends at offset ",
                in.Position(), " instead of ", _meta.offset + _meta.size));
    }
  };
  const TrackedAllocator<> alloc{_budget};
  HnswData data{alloc};
  data.graph = _meta.graph_compression.Packed()
                 ? HnswGraph::DeserializePacked(in, _meta.graph_compression,
                                                parallel, alloc)
                 : HnswGraph::Deserialize(in, alloc);
  const auto read_floats = [&](auto& out, size_t count) {
    out.resize(count);
    if (count != 0) {
      in.ReadOnce(reinterpret_cast<byte_type*>(out.data()),
                  count * sizeof(float));
    }
  };
  const auto read_rotation = [&] {
    auto box = MakeTrackedShared<BasisBox>(alloc, alloc);
    box->values.resize(size_t{_meta.header.d} * _meta.header.d);
    in.ReadOnce(reinterpret_cast<byte_type*>(box->values.data()),
                box->values.size() * sizeof(float));
    data.rotation = _bases.Share(_field, HnswBases::Basis{box, &box->values});
  };
  if (_meta.header.quant == VectorQuantization::None) {
    read_floats(data.vectors,
                static_cast<size_t>(_meta.header.rows) * _meta.header.d);
    if (_meta.header.rotated) {
      read_rotation();
      read_floats(data.norms, static_cast<size_t>(_meta.header.rows));
    }
  } else {
    data.stats = ReadQuantizerStats(
      alloc, in, _meta.header.quant, _meta.header.d,
      EffectiveQuantMetric(_meta.header.metric), /*row_major=*/true);
    SDB_ASSERT(data.stats);
    if (QuantizerNeedsCentroid(_meta.header.quant)) {
      read_floats(data.centroid, _meta.header.d);
    }
    data.codes.resize(static_cast<size_t>(_meta.header.rows) *
                      _meta.header.record_size);
    if (!data.codes.empty()) {
      in.ReadOnce(data.codes.data(), data.codes.size());
    }
    if (_meta.header.rotated) {
      read_rotation();
      data.byte_rotation = _bases.Bytes(data.rotation);
      read_floats(data.tails, static_cast<size_t>(_meta.header.rows) *
                                HnswCodeTails(_meta.header.d));
    }
  }
  check_end();
  return data;
}

QueryBuilder::ptr HnswIndex::PrepareKnn(const SegmentView& segment,
                                        const PrepareContext& ctx,
                                        const VectorFilterOptions& opts,
                                        uint32_t /*effort*/,
                                        AnnQueryCache* cache) const {
  SDB_ASSERT(opts.ef_search != 0);
  return PrepareSearch(segment, ctx, opts,
                       {.ef = std::max(opts.ef_search, opts.min_ef)}, cache);
}

QueryBuilder::ptr HnswIndex::PrepareRange(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const VectorFilterOptions& opts,
                                          float radius, bool inclusive,
                                          uint32_t /*effort*/,
                                          AnnQueryCache* cache) const {
  return PrepareSearch(segment, ctx, opts,
                       {.threshold = RadiusThreshold(opts.metric, radius),
                        .max_results = static_cast<size_t>(_meta.header.rows),
                        .inclusive = inclusive},
                       cache);
}

QueryBuilder::ptr HnswIndex::PrepareSearch(const SegmentView& segment,
                                           const PrepareContext& ctx,
                                           const VectorFilterOptions& opts,
                                           HnswSearchLimits limits,
                                           AnnQueryCache* cache) const {
  SDB_ASSERT(opts.query.size() == _meta.header.d);
  if (_meta.header.rows == 0) {
    return QueryBuilder::Empty(ctx.memory);
  }
  const auto& data = Load(ctx.parallel);
  if (data.graph.Empty()) {
    return QueryBuilder::Empty(ctx.memory);
  }
  QueryBuilder::ptr inner = nullptr;
  if (!PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return QueryBuilder::Empty(ctx.memory);
  }
  QueryBuilder::ptr index_part = nullptr;
  if (opts.has_column_part) {
    SDB_ASSERT(limits.ef != 0);
    const bool prepared =
      PrepareInnerFilter(opts.index_part, segment, ctx, index_part);
    SDB_ASSERT(prepared);
  }
  auto built = MakeArenaUnique<HnswQuery>(
    ctx.memory, ctx.memory, segment, data, opts, _meta.header.record_size,
    limits, ctx.boost, std::move(inner), std::move(index_part), cache);
  built->SetStats(ctx.Record());
  return built;
}

AnnExactCodes HnswIndex::PrepareExact(const PrepareContext& ctx,
                                      std::span<const float> query,
                                      VectorMetric metric) const {
  if (_meta.header.rows == 0 || query.size() != _meta.header.d ||
      (metric == VectorMetric::Cosine) !=
        (_meta.header.metric == VectorMetric::Cosine)) {
    return {};
  }
  const auto& data = Load(ctx.parallel);
  if (!data.stats || data.codes.empty()) {
    return {};
  }
  const auto account = ctx.memory.Account();
  TrackedVector<float> normalized_query{account};
  const auto normalized =
    NormalizedQuery(normalized_query, query, metric, _meta.header.d);
  const auto panorama = data.rotation
                          ? RotateQuery(account, nullptr, data.rotation,
                                        data.byte_rotation, normalized)
                          : nullptr;
  auto bound = data.stats->MakeCodeBound(
    panorama ? panorama->rotated : normalized, metric, account);
  if (!bound) {
    return {};
  }
  AnnExactCodes codes{.bound = std::move(bound),
                      .codes = data.codes.data(),
                      .levels = data.graph.Levels(),
                      .record_size = _meta.header.record_size};
  return codes;
}

}  // namespace irs

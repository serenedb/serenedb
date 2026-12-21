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
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/queries/hnsw_query.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

std::vector<float> NormalizedQuery(std::span<const float> query,
                                   VectorMetric metric, uint32_t d) {
  std::vector<float> q{query.begin(), query.end()};
  if (metric == VectorMetric::Cosine) {
    ann::NormalizeQuery(query.first(d), q);
  }
  return q;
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
  HnswData data;
  data.graph =
    _meta.graph_compression.Packed()
      ? HnswGraph::DeserializePacked(in, _meta.graph_compression, parallel)
      : HnswGraph::Deserialize(in);
  const auto read_floats = [&](auto& out, size_t count) {
    out.resize(count);
    if (count != 0) {
      in.ReadOnce(reinterpret_cast<byte_type*>(out.data()),
                  count * sizeof(float));
    }
  };
  const auto read_rotation = [&] {
    std::vector<float> rotation;
    read_floats(rotation, size_t{_meta.header.d} * _meta.header.d);
    data.rotation = _bases.Share(_field, std::move(rotation));
  };
  if (_meta.header.quant == VectorQuantization::None) {
    read_floats(data.vectors,
                static_cast<size_t>(_meta.header.rows) * _meta.header.d);
    if (_meta.header.rotated) {
      read_rotation();
      read_floats(data.norms, static_cast<size_t>(_meta.header.rows));
    }
  } else {
    data.stats = ReadQuantizerStats(in, _meta.header.quant, _meta.header.d,
                                    EffectiveQuantMetric(_meta.header.metric),
                                    /*row_major=*/true);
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
  const auto query = NormalizedQuery(opts.query, opts.metric, _meta.header.d);
  return PrepareSearch(segment, ctx, opts, query,
                       {.ef = std::max(opts.ef_search, opts.min_ef)}, cache);
}

QueryBuilder::ptr HnswIndex::PrepareRange(const SegmentView& segment,
                                          const PrepareContext& ctx,
                                          const VectorFilterOptions& opts,
                                          float radius, bool inclusive,
                                          uint32_t /*effort*/,
                                          AnnQueryCache* cache) const {
  const auto query = NormalizedQuery(opts.query, opts.metric, _meta.header.d);
  return PrepareSearch(segment, ctx, opts, query,
                       {.threshold = RadiusThreshold(opts.metric, radius),
                        .max_results = static_cast<size_t>(_meta.header.rows),
                        .inclusive = inclusive},
                       cache);
}

QueryBuilder::ptr HnswIndex::PrepareSearch(const SegmentView& segment,
                                           const PrepareContext& ctx,
                                           const VectorFilterOptions& opts,
                                           std::span<const float> query,
                                           HnswSearchLimits limits,
                                           AnnQueryCache* cache) const {
  SDB_ASSERT(query.size() == _meta.header.d);
  if (_meta.header.rows == 0) {
    return QueryBuilder::Empty();
  }
  const auto& data = Load(ctx.parallel);
  if (data.graph.Empty()) {
    return QueryBuilder::Empty();
  }
  QueryBuilder::ptr inner;
  if (!PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return QueryBuilder::Empty();
  }
  QueryBuilder::ptr index_part;
  if (opts.has_column_part) {
    SDB_ASSERT(limits.ef != 0);
    const bool prepared =
      PrepareInnerFilter(opts.index_part, segment, ctx, index_part);
    SDB_ASSERT(prepared);
  }
  auto built = std::make_unique<HnswQuery>(
    segment, data, opts, query, _meta.header.record_size, limits, ctx.boost,
    std::move(inner), std::move(index_part), cache);
  built->SetStats(ctx.Record());
  return built;
}

void HnswIndex::SearchBatch(const SegmentView& segment,
                            const PrepareContext& ctx,
                            const VectorFilterOptions& opts,
                            const ann::QueryBatch& batch, uint32_t effort,
                            std::span<ann::Collector> collectors) const {
  if (_meta.header.rows == 0) {
    return;
  }
  const auto* entries = ann::Entries(segment, opts.ann_id, opts.column_id);
  if (opts.has_column_part && !entries) {
    ann::SearchEach(
      opts, batch, collectors, [&](const VectorFilterOptions& query_opts) {
        return PrepareKnn(segment, ctx, query_opts, effort, nullptr);
      });
    return;
  }
  if (entries) {
    std::optional<detail::LazyBitset> admitted;
    if (opts.inner || segment.HasDeletes()) {
      QueryBuilder::ptr inner;
      if (!PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
        return;
      }
      admitted.emplace(detail::MakeDocSet(inner.get(), segment.Docs()));
      admitted->Reach(admitted->End());
    }
    HnswSearchBatch(segment, Load(ctx.parallel), opts, _meta.header.record_size,
                    std::max(opts.ef_search, opts.min_ef), batch, ctx.boost,
                    collectors, entries,
                    admitted ? admitted->Words() : nullptr);
    return;
  }
  if (opts.inner || segment.HasDeletes()) {
    QueryBuilder::ptr inner;
    if (!PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
      return;
    }
    auto admitted = detail::MakeDocSet(inner.get(), segment.Docs());
    admitted.Reach(admitted.End());
    const HnswSearchLimits limits{.ef = std::max(opts.ef_search, opts.min_ef)};
    std::vector<score_t> spreads;
    std::vector<score_t> scores;
    std::vector<doc_id_t> docs;
    for (uint32_t q = 0; q < batch.Size(); ++q) {
      const auto prepared =
        PrepareSearch(segment, ctx, opts, batch.Query(q), limits, nullptr);
      if (QueryBuilder::IsEmpty(*prepared)) {
        continue;
      }
      spreads.clear();
      const auto hits = static_cast<const HnswQuery&>(*prepared).RunSearch(
        nullptr, nullptr, &spreads, &admitted);
      spreads.resize(hits.size());
      docs.resize(hits.size());
      scores.resize(hits.size());
      for (size_t h = 0; h < hits.size(); ++h) {
        docs[h] = hits[h].doc;
        scores[h] = hits[h].score * ctx.boost;
        spreads[h] *= ctx.boost;
      }
      if (!hits.empty()) {
        collectors[q].Append(docs.data(), scores.data(), spreads.data(),
                             hits.size());
      }
    }
    return;
  }
  SDB_ASSERT(opts.ef_search != 0);
  HnswSearchBatch(segment, Load(ctx.parallel), opts, _meta.header.record_size,
                  std::max(opts.ef_search, opts.min_ef), batch, ctx.boost,
                  collectors, nullptr, nullptr);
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
  const auto normalized = NormalizedQuery(query, metric, _meta.header.d);
  const auto panorama =
    data.rotation
      ? RotateQuery(nullptr, data.rotation, data.byte_rotation, normalized)
      : nullptr;
  auto bound = data.stats->MakeCodeBound(
    panorama ? panorama->rotated : normalized, metric);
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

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

#include "iresearch/search/ann/batch.hpp"

#include <algorithm>
#include <optional>
#include <utility>

#include "iresearch/formats/hnsw/reader.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/search/ann/ivf_scan.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/queries/hnsw.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs::ann {
namespace {

void HnswSearchEach(const HnswIndex& hnsw, const SegmentView& segment,
                    const PrepareContext& ctx, const VectorFilterOptions& opts,
                    const QueryBatch& batch, QueryBuilder::ptr&& inner,
                    std::span<Collector> collectors) {
  const auto& header = hnsw.Header();
  if (header.rows == 0 || header.d != batch.d) {
    return;
  }
  const auto& data = hnsw.Load(On(ctx.client));
  if (data.graph.Empty()) {
    return;
  }
  auto options = opts;
  options.query.assign_range(batch.Query(0));
  options.top_k = collectors.front().K();
  const auto ef = std::max(opts.ef_search, opts.min_ef);
  SDB_ASSERT(ef != 0);
  HnswQuery search{segment,    data,      options,          header.record_size,
                   {.ef = ef}, ctx.boost, std::move(inner), nullptr,
                   nullptr};
  const auto limit =
    batch.tokens ? batch.tokens->entries.Count() : segment.Docs();
  HnswSearchScratch scratch;
  TrackedVector<score_t> widened{ctx.memory};
  TrackedVector<doc_id_t> docs{ctx.memory};
  TrackedVector<score_t> scores{ctx.memory};
  TrackedVector<score_t> spreads{ctx.memory};
  for (uint32_t i = 0; i < batch.Size(); ++i) {
    if (i != 0) {
      search.SetQuery(batch.Query(i));
    }
    widened.clear();
    search.Search(scratch, &widened);
    docs.clear();
    scores.clear();
    spreads.clear();
    for (size_t j = 0; j < scratch.nearest.size(); ++j) {
      const auto& hit = scratch.nearest[j];
      SDB_ENSURE(hit.node < limit, "an hnsw hit is outside its segment");
      if (batch.tokens && batch.tokens->admitted &&
          !Admitted(batch.tokens->admitted, hit.node)) {
        continue;
      }
      docs.push_back(hit.node);
      scores.push_back(hit.score * ctx.boost);
      spreads.push_back(widened.empty() ? 0.f : widened[j] * ctx.boost);
    }
    collectors[i].Append(docs.data(), scores.data(), spreads.data(),
                         docs.size());
  }
}

}  // namespace

std::span<Collector> BatchCollectors::Reset(uint32_t count, uint32_t k,
                                            score_t seed) {
  if (!floors.empty() && floors.front().K() != k) {
    collectors.clear();
    floors.clear();
  }
  collectors.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    if (i == collectors.size()) {
      collectors.emplace_back(floors.emplace_back(k, seed), k);
    } else {
      floors[i].Reset(seed);
      collectors[i].Clear();
    }
  }
  return std::span{collectors}.first(count);
}

uint32_t BatchRows(uint32_t d) noexcept {
  constexpr size_t kQueryBlockBytes = size_t{512} << 10;
  constexpr size_t kMaxRows = 2048;
  return static_cast<uint32_t>(std::clamp<size_t>(
    kQueryBlockBytes / (size_t{d} * sizeof(float)), 1, kMaxRows));
}

void NormalizeQuery(std::span<const float> query,
                    std::span<float> out) noexcept {
  SDB_ASSERT(out.size() >= query.size());
  duckdb::L2NormalizeOp::Operation(query.data(), out.data(), query.size());
}

void SearchBatch(const SegmentView& segment, const PrepareContext& ctx,
                 const VectorFilterOptions& opts, const QueryBatch& batch,
                 uint32_t effort, std::span<Collector> collectors) {
  SDB_ASSERT(batch.d != 0 && collectors.size() == batch.Size());
  SDB_ASSERT(opts.maxsim == (batch.tokens != nullptr));
  if (collectors.empty() || !segment.LiveDocs()) {
    return;
  }
  QueryBuilder::ptr inner;
  if (!batch.tokens && !PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return;
  }
  if (const auto* hnsw = segment.Hnsw(opts.ann_id)) {
    HnswSearchEach(*hnsw, segment, ctx, opts, batch, std::move(inner),
                   collectors);
  } else if (const auto* tree = segment.Centroids(opts.ann_id)) {
    std::optional<detail::LazyBitset> admitted;
    if (inner) {
      admitted.emplace(detail::MakeDocSet(inner.get(), segment.Docs()));
      admitted->Reach(admitted->End());
    }
    const auto* words = batch.tokens ? batch.tokens->admitted
                        : admitted   ? admitted->Words()
                                     : nullptr;
    IvfSearchBatch(*tree, segment, ctx, opts, batch, effort, collectors, words);
  }
}

}  // namespace irs::ann

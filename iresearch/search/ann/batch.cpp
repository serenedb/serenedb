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
#include <iresearch/core_functions/array_kernels.hpp>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/search/ann/ivf_scan.hpp"
#include "iresearch/search/detail/lazy_bitset.hpp"
#include "iresearch/search/queries/hnsw_query.hpp"

namespace irs::ann {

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

const AnnEntries* Entries(const SegmentView& segment, field_id ann,
                          field_id column) {
  const auto& base = segment.Base();
  const auto* list = base.Column(column);
  return list ? base.Reader().Entries(ann, *list) : nullptr;
}

void SearchBatch(const SegmentView& segment, const PrepareContext& ctx,
                 const VectorFilterOptions& opts, const QueryBatch& batch,
                 uint32_t effort, std::span<Collector> collectors) {
  SDB_ASSERT(batch.d != 0 && collectors.size() == batch.Size());
  if (collectors.empty() || !segment.LiveDocs()) {
    return;
  }
  SDB_ASSERT(opts.maxsim == (batch.tokens != nullptr));
  QueryBuilder::ptr inner;
  if (!batch.tokens && !PrepareInnerFilter(opts.inner, segment, ctx, inner)) {
    return;
  }
  std::optional<detail::LazyBitset> admitted;
  if (inner) {
    admitted.emplace(detail::MakeDocSet(inner.get(), segment.Docs()));
  }
  const auto* hnsw = segment.Hnsw(opts.ann_id);
  if (!hnsw) {
    if (const auto* tree = segment.Centroids(opts.ann_id)) {
      if (admitted) {
        admitted->Reach(admitted->End());
      }
      IvfSearchBatch(*tree, segment, ctx, opts, batch, effort, collectors,
                     admitted ? admitted->Words() : nullptr);
    }
    return;
  }
  const auto& header = hnsw->Header();
  if (header.rows == 0 || header.d != batch.d) {
    return;
  }
  const auto& data = hnsw->Load(ctx.parallel);
  if (data.graph.Empty()) {
    return;
  }
  const auto ef = std::max(opts.ef_search, opts.min_ef);
  SDB_ASSERT(ef != 0);
  const HnswQuery search{segment,          data,       opts,
                         header,           {.ef = ef}, ctx.boost,
                         std::move(inner), nullptr,    nullptr};
  const auto limit =
    batch.tokens ? batch.tokens->entries.Count() : segment.Docs();
  HnswSearchScratch scratch;
  std::vector<score_t> spreads;
  for (uint32_t i = 0; i < batch.Size(); ++i) {
    search.Search(batch.Query(i), scratch, &spreads,
                  admitted ? &*admitted : nullptr);
    collectors[i].Append([&](auto emit) {
      for (size_t j = 0; j < scratch.nearest.size(); ++j) {
        const auto& hit = scratch.nearest[j];
        SDB_ENSURE(hit.node < limit, "an hnsw hit is outside its segment");
        if (!batch.tokens || batch.tokens->Matches(hit.node)) {
          emit(hit.node, hit.score * ctx.boost,
               spreads.empty() ? 0.f : spreads[j] * ctx.boost);
        }
      }
    });
  }
}

}  // namespace irs::ann

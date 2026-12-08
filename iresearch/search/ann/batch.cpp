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
#include <core_functions/array_kernels.hpp>

#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/scorers/vector_similarity_scorer.hpp"

namespace irs::ann {

uint32_t BatchRows(AnnKind /*kind*/, uint32_t d) noexcept {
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

uint32_t Dim(const SegmentView& segment, field_id ann) {
  if (const auto* hnsw = segment.Hnsw(ann)) {
    return hnsw->Header().d;
  }
  if (const auto* tree = segment.Centroids(ann)) {
    return static_cast<uint32_t>(tree->Dim());
  }
  return 0;
}

const AnnEntries* Entries(const SegmentView& segment, field_id ann,
                          field_id column) {
  const auto& base = segment.Base();
  const auto* list = base.Column(column);
  return list ? base.Index().Entries(ann, *list, base.Columns()) : nullptr;
}

void SearchEach(
  const VectorFilterOptions& opts, const QueryBatch& batch,
  std::span<Collector> collectors,
  absl::FunctionRef<QueryBuilder::ptr(const VectorFilterOptions&)> prepare) {
  SDB_ASSERT(collectors.size() == batch.Size());
  const VectorSimilarityScorer scorer;
  ColumnArgsFetcher fetcher;
  auto query_opts = opts;
  for (uint32_t i = 0; i != batch.Size(); ++i) {
    const auto query = batch.Query(i);
    query_opts.query.assign(query.begin(), query.end());
    const auto prepared = prepare(query_opts);
    if (!prepared) {
      continue;
    }
    auto& collector = collectors[i];
    fetcher.Clear();
    auto root = MakeRoot(
      *prepared, {.scorer = scorer, .fetcher = fetcher, .k = collector.K()});
    if (root) {
      root->Run(collector);
    }
  }
}

void SearchBatch(const SegmentView& segment, const PrepareContext& ctx,
                 const VectorFilterOptions& opts, const QueryBatch& batch,
                 uint32_t effort, std::span<Collector> collectors) {
  if (const auto* hnsw = segment.Hnsw(opts.ann_id)) {
    hnsw->SearchBatch(segment, ctx, opts, batch, effort, collectors);
  } else if (const auto* tree = segment.Centroids(opts.ann_id)) {
    IvfSearchBatch(*tree, segment, ctx, opts, batch, effort, collectors);
  }
}

}  // namespace irs::ann

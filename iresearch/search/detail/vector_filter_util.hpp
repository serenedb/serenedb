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

#include <absl/algorithm/container.h>

#include <array>
#include <cstdint>
#include <iresearch/core_functions/array_kernels.hpp>
#include <memory>
#include <span>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/vector_filter_options.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/queries/vector_state.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline bool SeekClusterTerm(auto& terms, uint32_t cluster_id,
                            std::span<byte_type, kCentroidTermWidth> term_buf) {
  EncodeCentroidTerm(cluster_id, term_buf.data());
  return terms.seek(bytes_view{term_buf.data(), term_buf.size()});
}

enum class CodebookUse : uint8_t {
  Search,
  Range,
};

inline std::shared_ptr<const QuantizerCodebook> ReadQuantizerCodebook(
  TrackedAllocator<> alloc, const CentroidsTree& ivf,
  duckdb::InputFileReader& idx_in, VectorQuantization quant, uint32_t d,
  VectorMetric metric, std::span<const float> query, CodebookUse use) {
  idx_in.Seek(ivf.QuantStatsOffset());
  auto quant_stats = ReadQuantizerStats(alloc, idx_in, quant, d, metric);
  if (!quant_stats) {
    return nullptr;
  }
  return use == CodebookUse::Range
           ? quant_stats->MakeRangeCodebook(alloc, query)
           : quant_stats->MakeCodebook(alloc, query);
}

inline bool PrepareVectorState(const CentroidsTree& ivf,
                               const SegmentView& segment,
                               const PrepareContext& ctx,
                               const VectorFilterOptions& opts, uint32_t nprobe,
                               VectorState& state,
                               QueryBuilder::ptr& inner_query, CodebookUse use,
                               uint32_t beam = 0) {
  if (opts.query.empty() || nprobe == 0 || !field_limits::valid(opts.ann_id)) {
    return false;
  }

  const auto* postings = segment.Field(opts.ann_id);
  if (!postings || ivf.Empty() || opts.query.size() != ivf.Dim()) {
    return false;
  }

  duckdb::InputFileReader idx_in{ivf.File()};

  const auto d = static_cast<uint32_t>(ivf.Dim());

  auto local = ArenaAllocator{ctx.memory.Account()};
  std::span<const float> query = opts.query;
  if (opts.metric == VectorMetric::Cosine) {
    auto* normalized = local.Allocate<float>(d);
    duckdb::L2NormalizeOp::Operation(query.data(), normalized, d);
    query = {normalized, d};
  }

  const auto account = ctx.memory.Account();
  auto codebook = ReadQuantizerCodebook(account, ivf, idx_in, opts.quant, d,
                                        opts.metric, query, use);
  if (!codebook) {
    return false;
  }
  const bool needs_centroids = QuantizerNeedsCentroid(opts.quant);

  TrackedVector<uint32_t> fine_ids{account};
  TrackedVector<float> probed_centroids{account};
  ivf.Search(query, idx_in, nprobe, fine_ids,
             needs_centroids ? &probed_centroids : nullptr, beam);
  if (fine_ids.empty()) {
    return false;
  }

  auto terms = postings->iterator(local);

  state.payload = postings->Handles().pay;
  if (!state.payload) {
    return false;
  }

  state.reader = postings;
  state.vector_column = segment.Column(opts.column_id);
  state.col_reader = &segment.Base().Reader();
  state.quant = opts.quant;
  state.d = d;
  state.codebook = std::move(codebook);

  auto& arena = ctx.memory;
  const auto probed = fine_ids.size();
  auto* cookies = arena.Allocate<PostingMeta>(probed);
  auto* pay_starts = arena.Allocate<uint64_t>(probed);
  auto* pay_lanes = arena.Allocate<uint32_t>(probed);
  auto* cluster_counts = arena.Allocate<uint32_t>(probed);
  auto* centroids =
    needs_centroids ? arena.Allocate<float>(probed * d) : nullptr;

  std::array<byte_type, kCentroidTermWidth> term_buf{};
  uint64_t estimation = 0;
  size_t count = 0;
  for (size_t i = 0; i < probed; ++i) {
    if (!SeekClusterTerm(*terms, fine_ids[i], term_buf)) {
      continue;
    }
    const auto& meta = terms->cookie();
    if (meta.docs_count == 0) {
      continue;
    }
    estimation += meta.docs_count;
    pay_starts[count] = meta.pay_start;
    pay_lanes[count] = meta.pos_offset;
    cluster_counts[count] = meta.docs_count;
    if (needs_centroids) {
      absl::c_copy(std::span{probed_centroids}.subspan(i * d, d),
                   centroids + count * d);
    }
    cookies[count] = meta;
    ++count;
  }
  state.estimation = estimation;

  if (count == 0) {
    return false;
  }
  state.cookies = {cookies, count};
  state.pay_starts = {pay_starts, count};
  state.pay_lanes = {pay_lanes, count};
  state.cluster_counts = {cluster_counts, count};
  if (needs_centroids) {
    state.cluster_centroids = {centroids, count * d};
  }

  return PrepareInnerFilter(opts.inner, segment, ctx, inner_query);
}

}  // namespace irs

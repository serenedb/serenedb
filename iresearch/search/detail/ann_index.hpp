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

#include <absl/base/call_once.h>

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/query_profile.hpp"
#include "iresearch/search/queries/docs_mask_query.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct AnnExactCodes {
  std::shared_ptr<const void> owner;
  std::shared_ptr<const QuantizerCodeBound> bound;
  const byte_type* codes = nullptr;
  std::span<const uint8_t> levels;
  uint32_t record_size = 0;
};

struct VectorFilterOptions {
  std::vector<float> query;
  field_id column_id = field_limits::invalid();
  field_id ann_id = field_limits::invalid();
  VectorMetric metric = VectorMetric::L2Sqr;
  VectorQuantization quant = VectorQuantization::None;
  uint32_t min_search_fanout = 0;
  uint32_t max_search_fanout = 0;
  uint32_t ef_search = 0;
  uint32_t min_ef = 0;
  uint32_t top_k = 0;
  uint32_t posting_size = 0;
  float rescore_width = 0.f;
  HnswFilterMode hnsw_filter_mode = HnswFilterMode::Auto;
  HnswColumnFilter hnsw_column_filter = HnswColumnFilter::Auto;
  bool has_column_part = false;
  std::shared_ptr<const Filter> inner;
  std::shared_ptr<const Filter> index_part;
  uint32_t maxsim_depth = 0;
  bool maxsim = false;
  bool exact = false;

  bool operator==(const VectorFilterOptions& rhs) const noexcept = default;
};

class AnnIndex {
 public:
  virtual ~AnnIndex() = default;

  virtual AnnKind Kind() const noexcept = 0;

  virtual uint32_t Dim() const noexcept = 0;

  virtual bool Empty() const noexcept = 0;

  virtual bool SupportsFilter() const noexcept = 0;

  virtual bool SupportsRange() const noexcept = 0;

  virtual QueryBuilder::ptr PrepareKnn(const SubReader& segment,
                                       const PrepareContext& ctx,
                                       const VectorFilterOptions& opts,
                                       uint32_t effort,
                                       AnnQueryCache* cache) const = 0;

  virtual QueryBuilder::ptr PrepareRange(const SubReader& segment,
                                         const PrepareContext& ctx,
                                         const VectorFilterOptions& opts,
                                         float radius, bool inclusive,
                                         uint32_t effort,
                                         AnnQueryCache* cache) const = 0;

  virtual void SearchBatch(const SubReader& segment, const PrepareContext& ctx,
                           const VectorFilterOptions& opts,
                           const ann::QueryBatch& batch, uint32_t effort,
                           std::span<ann::Collector> collectors) const;

  virtual AnnExactCodes PrepareExact(const SubReader& /*segment*/,
                                     const PrepareContext& /*ctx*/,
                                     std::span<const float> /*query*/,
                                     VectorMetric /*metric*/) const {
    return {};
  }

  const AnnEntries* Entries(const SubReader& segment, field_id column) const;

 private:
  mutable absl::once_flag _entries_once;
  mutable std::unique_ptr<const AnnEntries> _entries;
};

inline bool PrepareInnerFilter(const std::shared_ptr<const Filter>& inner,
                               const SubReader& segment,
                               const PrepareContext& ctx,
                               QueryBuilder::ptr& out) {
  auto inner_ctx = ctx;
  inner_ctx.collector = nullptr;
  if (inner) {
    out = PrepareFilter(*inner, segment, inner_ctx);
    if (out == nullptr || QueryBuilder::IsEmpty(*out)) {
      return false;
    }
  } else if (HasRemovals(segment.Meta())) {
    out = MakeAllQuery(segment, {.memory = ctx.memory}, kNoBoost);
  }
  out = WithDocsMask(std::move(out), segment, inner_ctx);
  return true;
}

struct VectorPrefilter {
  QueryBuilder::ptr inner;
  QueryBuilder::ptr index_part;
  bool has_column_part = false;
};

inline VectorPrefilter PrefilterOf(
  QueryBuilder::ptr&& inner, const std::shared_ptr<const Filter>& index_part,
  bool has_column_part, const SubReader& segment, const PrepareContext& ctx) {
  VectorPrefilter prefilter{.inner = std::move(inner)};
  prefilter.has_column_part =
    has_column_part &&
    PrepareInnerFilter(index_part, segment, ctx, prefilter.index_part);
  return prefilter;
}

}  // namespace irs

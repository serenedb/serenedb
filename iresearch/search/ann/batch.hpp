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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <span>

#include "iresearch/formats/ann_entries.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/detail/vector_filter_options.hpp"

namespace irs::ann {

struct QueryBatch {
  std::span<const float> vectors;
  uint32_t d = 0;

  uint32_t Size() const noexcept {
    return static_cast<uint32_t>(vectors.size() / d);
  }

  std::span<const float> Query(uint32_t i) const noexcept {
    return vectors.subspan(size_t{i} * d, d);
  }
};

uint32_t BatchRows(AnnKind kind, uint32_t d) noexcept;

void NormalizeQuery(std::span<const float> query,
                    std::span<float> out) noexcept;

uint32_t Dim(const SegmentView& segment, field_id ann);

const AnnEntries* Entries(const SegmentView& segment, field_id ann,
                          field_id column);

void SearchEach(
  const VectorFilterOptions& opts, const QueryBatch& batch,
  std::span<Collector> collectors,
  absl::FunctionRef<QueryBuilder::ptr(const VectorFilterOptions&)> prepare);

void SearchBatch(const SegmentView& segment, const PrepareContext& ctx,
                 const VectorFilterOptions& opts, const QueryBatch& batch,
                 uint32_t effort, std::span<Collector> collectors);

}  // namespace irs::ann

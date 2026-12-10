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

#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <memory>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/types.hpp"

namespace irs {

struct TermReader;
class SegmentReader;
class ColumnReader;
class QuantizerCodebook;

struct VectorState {
  explicit VectorState(IResourceManager& memory) noexcept
    : cookies{{memory}},
      pay_starts{{memory}},
      pay_lanes{{memory}},
      cluster_counts{{memory}},
      cluster_centroids{{memory}} {}

  const TermReader* reader = nullptr;
  const ColumnReader* vector_column = nullptr;
  const SegmentReader* col_reader = nullptr;
  ManagedVector<PostingMeta> cookies;
  const duckdb::InputFile* payload = nullptr;
  uint64_t estimation = 0;

  VectorQuantization quant = VectorQuantization::None;
  uint32_t d = 0;
  uint32_t top_k = 0;
  uint32_t probe = 0;
  float rescore_width = 0.f;
  VectorFloor beyond = VectorFloor::None;
  score_t beyond_edge = 0;
  ManagedVector<uint64_t> pay_starts;
  ManagedVector<uint32_t> pay_lanes;
  ManagedVector<uint32_t> cluster_counts;

  std::shared_ptr<const QuantizerCodebook> codebook;
  ManagedVector<float> cluster_centroids;
};

}  // namespace irs

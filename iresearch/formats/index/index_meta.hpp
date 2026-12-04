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

#include <cstdint>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/serializer/serialization_traits.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/index/term_dict_index.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/bytes_utils.hpp"  // bstring
#include "iresearch/utils/compression.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/type_limits.hpp"  // field_limits

namespace irs {

struct HnswHeader {
  uint32_t d = 0;
  VectorMetric metric = VectorMetric::L2Sqr;
  VectorQuantization quant = VectorQuantization::None;
  uint32_t ef_construction = 0;
  uint32_t record_size = 0;
  uint64_t rows = 0;
  bool rotated = false;
};

struct HnswGraphFrames {
  compression::Frames levels;
  compression::Frames base;
  compression::Frames upper;

  bool Packed() const noexcept { return !levels.sizes.empty(); }
};

struct HnswMeta {
  uint64_t offset = 0;
  HnswHeader header;
  HnswGraphFrames graph_compression;
};

inline constexpr std::string_view kIdxFormatExt = "idx";

inline constexpr duckdb::field_id_t kIdxFieldHnsw = 2;
inline constexpr duckdb::field_id_t kIdxFieldTerms = 3;
inline constexpr duckdb::field_id_t kIdxFieldNorms = 4;
inline constexpr duckdb::field_id_t kIdxFieldIvf = 5;

inline constexpr duckdb::field_id_t kIvfFieldId = 0;
inline constexpr duckdb::field_id_t kIvfFieldOffset = 1;
inline constexpr duckdb::field_id_t kIvfFieldStats = 2;
inline constexpr duckdb::field_id_t kIvfFieldRoot = 3;

inline constexpr duckdb::field_id_t kHnswMetaGraphCompression = 10;
inline constexpr duckdb::field_id_t kHnswGraphLevels = 0;
inline constexpr duckdb::field_id_t kHnswGraphBase = 1;
inline constexpr duckdb::field_id_t kHnswGraphUpper = 2;

struct HnswEntry {
  field_id id;
  HnswMeta meta;
};

struct IvfEntry {
  field_id id;
  uint64_t offset;
  CentroidsTree tree;
};

struct IndexMeta {
  std::vector<HnswEntry> hnsw;
  term_dict::TermsMeta terms;
  std::vector<NormColumnSpec> norms;
  std::vector<IvfEntry> ivf;
};

struct PostingsInputs {
  duckdb::shared_ptr<duckdb::InputFile> doc;
  duckdb::shared_ptr<duckdb::InputFile> pos;
  duckdb::shared_ptr<duckdb::InputFile> pay;
};

struct IndexInputs {
  duckdb::shared_ptr<duckdb::InputFile> file;
  IndexMeta meta;
  PostingsInputs postings;
  SegmentNorms norms;
};

}  // namespace irs

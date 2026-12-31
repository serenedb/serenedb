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
#include <memory>
#include <string_view>

#include "iresearch/index/column_info.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compression/frames.hpp"
#include "iresearch/utils/serializer/serialization_traits.hpp"

namespace irs {

struct HnswHeader {
  uint32_t d = 0;
  VectorMetric metric = VectorMetric::L2Sqr;
  VectorQuantization quant = VectorQuantization::None;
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
  uint64_t size = 0;
  HnswHeader header;
  HnswGraphFrames graph_compression;
};

struct IvfMeta {
  uint64_t offset = 0;
  uint64_t size = 0;
  uint64_t stats = 0;
  uint32_t d = 0;
  VectorMetric metric = VectorMetric::L2Sqr;
  uint32_t level = 0;
};

inline constexpr std::string_view kIdxFormatExt = "idx";

inline constexpr duckdb::field_id_t kHnswGraphLevels = 0;
inline constexpr duckdb::field_id_t kHnswGraphBase = 1;
inline constexpr duckdb::field_id_t kHnswGraphUpper = 2;

struct HnswEntry {
  field_id id;
  HnswMeta meta;
};

struct IvfEntry {
  field_id id;
  IvfMeta meta;
};

struct PostingsInputs {
  std::shared_ptr<duckdb::InputFile> doc;
  std::shared_ptr<duckdb::InputFile> pos;
  std::shared_ptr<duckdb::InputFile> pay;
};

}  // namespace irs

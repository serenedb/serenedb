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
#include <duckdb/common/serializer/write_stream.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <string_view>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/compression.hpp"

namespace irs {

struct HnswHeader {
  uint32_t d = 0;
  VectorQuantization quant = VectorQuantization::None;
  uint32_t record_size = 0;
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
  VectorMetric metric = VectorMetric::L2Sqr;
  uint64_t rows = 0;
  HnswGraphFrames graph_compression;
};

VectorMetric KnownMetric(uint8_t value, std::string_view index, field_id id);
VectorQuantization KnownQuant(uint8_t value, std::string_view index,
                              field_id id);

void WriteHnswHeader(duckdb::WriteStream& out, const HnswHeader& header);
HnswHeader ReadHnswHeader(duckdb::InputFileReader& in, field_id field);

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
  duckdb::shared_ptr<duckdb::InputFile> doc;
  duckdb::shared_ptr<duckdb::InputFile> pos;
  duckdb::shared_ptr<duckdb::InputFile> pay;
};

}  // namespace irs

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

#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::codecs {

struct EncodedPart {
  static constexpr size_t kAlone = ~size_t{0};

  duckdb::PhysicalType physical;
  Kind kind;
  Compression compression;
  uint64_t rows;
  size_t size;
  size_t front_size;
  encoding::Buffer bytes;
  uint64_t pieces = 0;
  uint64_t least = 1;
  uint64_t most = 0;
  encoding::ValueList list;
  size_t source = kAlone;
  size_t source_size = 0;
};

void SetBounds(EncodedPart& part, const duckdb::BaseStatistics& stats);

void RelateParts(std::span<EncodedPart> parts, encoding::NumberWriter& numbers);

}  // namespace irs::codecs

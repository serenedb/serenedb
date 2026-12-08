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

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb_versions/storage_version.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment.hpp"

namespace irs {

struct SegmentEntry {
  uint64_t Id() const noexcept { return files.id; }

  SegmentFiles files;
  doc_id_t rows = 0;
  duckdb::StorageVersion version = duckdb::StorageVersion::INVALID;
};

void WriteSegmentEntry(duckdb::BinarySerializer& out,
                       const SegmentEntry& segment);

SegmentEntry ReadSegmentEntry(duckdb::BinaryDeserializer& in,
                              duckdb::StorageVersion version,
                              std::string_view source);

duckdb::MemoryStream WriteSegmentList(std::span<const Segment* const> segments);

std::vector<std::shared_ptr<const Segment>> OpenSegmentList(
  const std::shared_ptr<const SegmentDirectory>& directory,
  std::string_view bytes);

}  // namespace irs

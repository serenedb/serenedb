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
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/deserializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/index/field_groups.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"

namespace irs {

inline constexpr std::string_view kSegExt = "seg";

struct SegmentMeta {
  std::vector<ColumnMeta> columns;
  std::vector<uint64_t> row_group_starts;
  term_dict::TermsMeta terms;
  FieldGroupsMeta norms;
  std::vector<HnswEntry> hnsw;
  std::vector<IvfEntry> ivf;
  std::shared_ptr<const duckdb::InputFile> file;
  uint64_t groups = 0;
};

struct IndexInputs {
  std::shared_ptr<duckdb::InputFile> file;
  SegmentMeta meta;
  duckdb::MemoryStream groups{};
  PostingsInputs postings;
  std::shared_ptr<duckdb::InputFile> norms;
};

void WriteSegmentIndex(duckdb::BinarySerializer& out, const SegmentMeta& meta);

std::shared_ptr<duckdb::InputFile> WriteSegment(FileTracker& tracker,
                                                std::string_view groups,
                                                format_utils::MetaWriter parts);

std::shared_ptr<duckdb::InputFile> OpenSegmentFile(duckdb::FileSystem& fs,
                                                   std::string_view root,
                                                   const SegmentFiles& files,
                                                   uint8_t kind);

SegmentMeta ReadSegment(
  const SegmentFiles& files, std::shared_ptr<duckdb::InputFile> file,
  std::optional<duckdb::RenumberType> renumber = std::nullopt);

}  // namespace irs

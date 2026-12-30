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
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/index_meta.hpp"
#include "iresearch/formats/norm/segment_reader.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/formats/term_dict/meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"

namespace irs {

inline constexpr std::string_view kSegExt = "seg";

struct SegmentMeta {
  std::vector<ColumnMeta> columns;
  TrackedVector<uint64_t> row_group_starts;
  term_dict::TermsMeta terms;
  std::vector<NormColumnSpec> norms;
  std::vector<HnswEntry> hnsw;
  std::vector<IvfEntry> ivf;
};

struct IndexInputs {
  std::shared_ptr<duckdb::InputFile> file;
  SegmentMeta meta;
  PostingsInputs postings;
  SegmentNorms norms;
};

void WriteSegmentIndex(duckdb::BinarySerializer& out, const SegmentMeta& meta);

SegmentMeta ParseSegmentBody(
  const SegmentFiles& files, std::string_view body,
  std::optional<duckdb::RenumberType> renumber = std::nullopt);

SegmentMeta ParseSegmentMeta(
  const SegmentFiles& files, std::string_view bytes,
  std::optional<duckdb::RenumberType> renumber = std::nullopt);

duckdb::MemoryStream WriteSegment(
  FileTracker& tracker, format_utils::MetaWriter parts,
  compression::Method method = compression::kLz4);

SegmentMeta ReadSegment(
  duckdb::FileSystem& fs, std::string_view root, const SegmentFiles& files,
  std::optional<duckdb::RenumberType> renumber = std::nullopt);

}  // namespace irs

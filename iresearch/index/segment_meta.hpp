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
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb_versions/storage_version.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"

namespace irs {

inline constexpr std::string_view kSegExt = "seg";

struct ColumnsMeta {
  std::vector<ColumnMeta> columns;
  std::vector<uint64_t> row_group_starts;
};

struct IndexMeta {
  std::vector<HnswEntry> hnsw;
  term_dict::TermsMeta terms;
  std::vector<NormColumnSpec> norms;
  std::vector<IvfEntry> ivf;
};

struct SegmentMeta {
  SegmentFiles files;
  ColumnsMeta columns;
  IndexMeta index;
};

struct IndexInputs {
  duckdb::shared_ptr<duckdb::InputFile> file;
  IndexMeta meta;
  PostingsInputs postings;
  SegmentNorms norms;
};

void WriteSegmentColumns(duckdb::BinarySerializer& out,
                         const ColumnsMeta& meta);
void WriteSegmentIndex(duckdb::BinarySerializer& out, const IndexMeta& meta);

std::string SealSegment(const SegmentFiles& files,
                        format_utils::MetaWriter parts);

SegmentMeta ParseSegmentMeta(duckdb::DatabaseInstance& db, uint64_t id,
                             std::string_view bytes);

std::string WriteSegment(FileTracker& tracker, const SegmentFiles& files,
                         format_utils::MetaWriter parts);

SegmentMeta ReadSegment(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root, uint64_t id,
                        duckdb::StorageVersion version);

[[nodiscard]] std::vector<ReleasedSegment> ListReleased(
  duckdb::DatabaseInstance& db, duckdb::FileSystem& fs, std::string_view root,
  std::vector<ReleasedSegment>& segments);

void RemoveReleased(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                    std::string_view root, ReleasedSegments& released);

}  // namespace irs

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
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <span>
#include <string_view>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline constexpr std::string_view kSegExt = "seg";

struct SegmentMeta {
  explicit SegmentMeta(TrackedAllocator<> alloc)
    : arena{alloc.Budget().Account()},
      terms{TrackedAllocator<>{alloc.Budget().Account()}},
      hnsw{TrackedAllocator<>{alloc.Budget().Account()}},
      ivf{TrackedAllocator<>{alloc.Budget().Account()}} {}
  SegmentMeta(SegmentMeta&&) = default;
  SegmentMeta& operator=(SegmentMeta&&) = delete;

  ArenaAllocator arena;
  containers::Fixed<ColumnMeta> columns;
  std::span<const uint64_t> row_group_starts;
  term_dict::TermsMeta terms;
  std::span<const NormColumnSpec> norms;
  TrackedVector<HnswEntry> hnsw;
  TrackedVector<IvfEntry> ivf;
};

struct IndexInputs {
  duckdb::shared_ptr<duckdb::InputFile> file;
  SegmentMeta meta;
  PostingsInputs postings;
  WrittenNorms norms;
};

void WriteSegmentIndex(duckdb::BinarySerializer& out, const SegmentMeta& meta);

SegmentMeta ParseSegmentBody(duckdb::DatabaseInstance& db,
                             const SegmentFiles& files, std::string_view body,
                             TrackedAllocator<> alloc);

SegmentMeta ParseSegmentMeta(duckdb::DatabaseInstance& db,
                             const SegmentFiles& files, std::string_view bytes,
                             TrackedAllocator<> alloc);

duckdb::MemoryStream WriteSegment(FileTracker& tracker,
                                  format_utils::MetaWriter parts,
                                  TrackedAllocator<> alloc,
                                  duckdb::Allocator& buffers);

SegmentMeta ReadSegment(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root, const SegmentFiles& files,
                        TrackedAllocator<> alloc);

}  // namespace irs

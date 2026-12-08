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
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <memory>
#include <optional>
#include <span>

#include "iresearch/formats/column/norm_column_reader.hpp"
#include "iresearch/formats/column/norm_reader.hpp"
#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

inline constexpr std::string_view kNormExt = "nrm";

NormColumnSpec DeserializeNormColumn(duckdb::BinaryDeserializer& in,
                                     uint64_t file_size, ArenaAllocator& arena);

class SegmentNorms final {
 public:
  SegmentNorms() = default;
  SegmentNorms(TrackedAllocator<> alloc,
               duckdb::shared_ptr<duckdb::InputFile> file,
               std::span<const NormColumnSpec> specs);
  SegmentNorms(SegmentNorms&&) noexcept = default;
  SegmentNorms& operator=(SegmentNorms&&) noexcept = default;

  const NormColumnReader* Column(field_id id) const;
  TrackedUniquePtr<NormReader> Reader(field_id id,
                                      TrackedAllocator<> alloc) const;
  NormReader::ptr Reader(PlanMemory& memory, field_id id) const;

 private:
  struct OpenColumn {
    static constexpr ArenaChunks kChunks{.first = 512};

    OpenColumn(LocalBudget& budget, field_id id, const NormColumnMeta& meta,
               const duckdb::InputFile* file)
      : arena{budget, kChunks}, reader{id, meta, file, arena} {}

    ArenaAllocator arena;
    NormColumnReader reader;
  };

  struct LazyColumn {
    LazyColumn(TrackedAllocator<> alloc, const NormColumnMeta& meta) noexcept
      : meta{meta}, budget{alloc} {}

    NormColumnMeta meta;
    mutable LocalBudget budget;
    Lazy<OpenColumn> reader;
  };

  struct Columns {
    explicit Columns(BudgetRef budget) : arena{budget} {}

    ArenaAllocator arena;
    ArenaNodeHashMap<field_id, LazyColumn> by_id{arena};
  };

  duckdb::shared_ptr<duckdb::InputFile> _file;
  TrackedUniquePtr<Columns> _columns;
};

struct WrittenNorms {
  duckdb::shared_ptr<duckdb::InputFile> file;
  std::span<const NormColumnSpec> specs;
  std::optional<SegmentNorms> readable;
};

}  // namespace irs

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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <duckdb/main/database.hpp>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/arena_allocator.hpp"

namespace irs {

class SegmentView;

class SegmentColumns;
class ColWriter;

struct MergeSource {
  const SegmentView* reader;
  const SegmentColumns* col_reader;
  uint64_t alive_count;
};

bool MergeInto(std::span<const MergeSource> sources, ColWriter& output,
               const IndexFieldOptions* field_options,
               absl::FunctionRef<bool()> progress);

ColumnReader::Children ConcatInMemory(duckdb::DatabaseInstance& db,
                                      std::span<const MergeSource> sources,
                                      const IndexFieldOptions* field_options,
                                      ArenaAllocator& arena);

}  // namespace irs

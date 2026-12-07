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

#include <duckdb/common/serializer/binary_serializer.hpp>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

void SerializeNormColumn(duckdb::BinarySerializer& out,
                         const NormColumnSpec& norm);

class SegmentNormsWriter final {
 public:
  SegmentNormsWriter(FileTracker& tracker, TrackedAllocator<> alloc);
  SegmentNormsWriter(const SegmentNormsWriter&) = delete;
  SegmentNormsWriter& operator=(const SegmentNormsWriter&) = delete;
  ~SegmentNormsWriter();

  NormColumnWriter& Open(field_id id, uint32_t row_group_size);
  NormColumnWriter& Stream(field_id id);
  WrittenNorms Commit(uint64_t rows);

 private:
  NormColumnWriter& Add(field_id id, uint32_t row_group_size);
  void DropWriters() noexcept;

  format_utils::LazyOutput _out{kNrmFile};
  ArenaAllocator _arena;
  containers::TrackedBuffer<NormColumnWriter*> _writers;
  containers::TrackedFlatHashMap<field_id, NormColumnWriter*> _by_id;
  TrackedVector<containers::TrackedBuffer<NormRegionMeta>> _regions;
};

}  // namespace irs

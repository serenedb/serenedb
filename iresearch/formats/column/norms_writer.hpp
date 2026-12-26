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

#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/norm_writer.hpp"
#include "iresearch/formats/column/segment_norms.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/index/field_groups.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/flush_order.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs {

FieldGroupsMeta WriteNormColumns(duckdb::MemoryStream& out,
                                 std::span<const NormColumnSpec> specs);

struct WrittenNorms {
  std::shared_ptr<duckdb::InputFile> file;
  SegmentNorms norms;
  std::vector<NormColumnSpec> specs;
};

class SegmentNormsWriter final {
 public:
  explicit SegmentNormsWriter(FileTracker& tracker);
  SegmentNormsWriter(const SegmentNormsWriter&) = delete;
  SegmentNormsWriter& operator=(const SegmentNormsWriter&) = delete;

  void SetDeferred(bool deferred) noexcept {
    SDB_ASSERT(_writers.empty());
    _deferred = deferred;
  }

  NormColumnWriter& Open(field_id id, uint32_t row_group_size);
  NormColumnWriter& Stream(field_id id);
  void Reorder(uint64_t rows, const DocOrder& order);
  uint64_t StagedBytes() const noexcept;
  WrittenNorms Commit(uint64_t rows);

 private:
  NormColumnWriter& Add(field_id id, uint32_t row_group_size);

  format_utils::LazyOutput _out{kNrmFile};
  std::vector<std::unique_ptr<NormColumnWriter>> _writers;
  containers::FlatHashMap<field_id, NormColumnWriter*> _by_id;
  uint32_t _row_group_size = 0;
  bool _deferred = false;
  bool _reordered = false;
};

}  // namespace irs

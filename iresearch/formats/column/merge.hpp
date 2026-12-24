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
#include <iresearch/main/database.hpp>
#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/column_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merge_order.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/blocking_once.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace irs {

struct MergeSource {
  const SegmentView* reader;
  const SegmentReader* col_reader;
  uint64_t alive_count;
  const DocRemap* remap = nullptr;
  std::span<const SourceField> fields;
};

std::vector<uint64_t> SourceRowGroupStarts(const MergeSource& source,
                                           uint64_t row_group_size);

uint64_t DecodedEstimate(const SegmentView& segment, field_id column);

struct ColumnRange {
  static constexpr size_t kEncode = std::numeric_limits<size_t>::max();

  uint64_t begin = 0;
  uint64_t end = 0;
  size_t input = kEncode;
  uint64_t first = 0;
  uint64_t cost = 0;
};

class ColumnMerger {
 public:
  static constexpr uint64_t kPadRowsPerStep =
    uint64_t{16} * STANDARD_VECTOR_SIZE;

  ColumnMerger(std::span<const MergeSource> sources,
               const IndexFieldOptions* field_options, const MergeOrder* order,
               const duckdb::GlobalObjectCache::Scope& cache);

  ColumnMerger(const ColumnMerger&) = delete;
  ColumnMerger& operator=(const ColumnMerger&) = delete;

  static uint64_t KeptRowsBytes(uint64_t docs, uint64_t live) noexcept;

  std::span<const field_id> Columns() const noexcept { return _ids; }

  uint64_t StoredBytes(field_id column) const;

  uint64_t StoredBytes(field_id column, size_t input) const;

  uint32_t RowGroupSize() const noexcept { return _row_group_size; }

  uint64_t RowBytes(field_id column) const;

  uint64_t ReadRows(field_id column) const;

  uint64_t LargestBlock(field_id column, size_t input) const;

  bool Splittable(field_id column) const;

  bool Copyable(field_id column, size_t input) const;

  void Open(field_id column, ColWriter& output) const;

  std::unique_ptr<MergeItem> MergeColumn(field_id column, ColWriter& output,
                                         const StagingBudget& budget = {});

  std::unique_ptr<MergeItem> MergePart(field_id column, uint32_t part,
                                       std::span<const ColumnRange> ranges,
                                       ColWriter& output,
                                       const StagingBudget& budget = {});

 private:
  struct KeptRows {
    BlockingOnce once;
    ScratchVector<duckdb::sel_t> rows;
    std::vector<uint32_t> starts;
  };

  struct ColumnSlot {
    const ColumnReader* first = nullptr;
  };

  struct OrderedInput;
  struct Batch;
  class Cursor;
  class RowsCursor;
  class OrderedCursor;
  class PermutedCursor;
  class DistinctMerger;
  class Filler;
  class Copier;
  class ColumnItem;
  class PartItem;

  std::span<duckdb::sel_t> KeptFor(size_t si, uint64_t pos);

  auto& Slot(this auto& self, field_id column);

  const ColumnReader& First(field_id column) const;

  ColumnOptions Options(field_id column) const;

  bool ReusesDistinct(field_id column, size_t input) const;

  ColCodecParams CodecParams(const ColumnOptions& opts) const;

  ColumnWriterOptions WriterOptions(field_id column) const;

  ColumnWriter& OpenPart(field_id column, uint32_t part, uint64_t first_row,
                         ColWriter& output) const;

  std::unique_ptr<Cursor> RangeCursor(field_id column, uint64_t begin,
                                      uint64_t end);

  void OpenOrdered(OrderedInput& in, size_t si, field_id column, uint64_t live);

  void LoadOrdered(OrderedInput& in, size_t si);

  std::span<const MergeSource> _sources;
  const IndexFieldOptions* _field_options;
  const MergeOrder* _order;
  const duckdb::GlobalObjectCache::Scope* _cache;
  duckdb::DatabaseInstance* _db = nullptr;
  uint32_t _row_group_size;
  std::vector<field_id> _ids;
  containers::FlatHashMap<field_id, ColumnSlot> _slots;
  std::unique_ptr<KeptRows[]> _kept_rows;
};

std::vector<std::unique_ptr<ColumnReader>> ConcatInMemory(
  duckdb::DatabaseInstance& db, std::span<const MergeSource> sources,
  const IndexFieldOptions* field_options);

}  // namespace irs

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

#include "iresearch/formats/column/hot_reader.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <optional>
#include <utility>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {
namespace {

bool HasOwnBlocks(const duckdb::LogicalType& type) noexcept {
  switch (type.InternalType()) {
    case duckdb::PhysicalType::STRUCT:
    case duckdb::PhysicalType::LIST:
    case duckdb::PhysicalType::ARRAY:
      return false;
    default:
      return type.id() != duckdb::LogicalTypeId::VARIANT;
  }
}

struct ChunkView {
  const duckdb::Vector& data;
  duckdb::idx_t count;
};

template<typename T, typename Writer>
void Collect(Writer& writer, const ChunkView& chunk) {
  const auto values = chunk.data.Values<T>();
  for (duckdb::idx_t i = 0; i < chunk.count; ++i) {
    const auto entry = values[i];
    if (entry.IsValid()) {
      writer.Update(entry.GetValue());
    } else {
      writer.AddNulls();
    }
  }
}

template<typename T>
void CollectNumeric(duckdb::BaseStatistics& stats, const ChunkView& chunk) {
  duckdb::StatsWriter<T> writer;
  Collect<T>(writer, chunk);
  writer.Merge(stats);
}

void SetExactBounds(duckdb::BaseStatistics& stats, const ChunkView& chunk) {
  const auto values = chunk.data.Values<duckdb::string_t>();
  std::optional<duckdb::string_t> min;
  std::optional<duckdb::string_t> max;
  for (duckdb::idx_t i = 0; i < chunk.count; ++i) {
    const auto entry = values[i];
    if (!entry.IsValid()) {
      continue;
    }
    const auto value = entry.GetValue();
    if (!min || duckdb::LessThan::Operation(value, *min)) {
      min = value;
    }
    if (!max || duckdb::GreaterThan::Operation(value, *max)) {
      max = value;
    }
  }
  if (min) {
    duckdb::StringStats::SetMin(stats, *min,
                                duckdb::StringStatsType::EXACT_STATS);
    duckdb::StringStats::SetMax(stats, *max,
                                duckdb::StringStatsType::EXACT_STATS);
  }
}

duckdb::BaseStatistics FlatChunkStatistics(const duckdb::LogicalType& type,
                                           const WriteChunk& chunk) {
  auto stats = ChunkStatistics(type, chunk.data, chunk.count);
  if (stats.GetStatsType() == duckdb::StatisticsType::NUMERIC_STATS &&
      duckdb::BaseStatistics::CanHaveSum(type)) {
    irs::Resolve<duckdb::FixedWidthTypes>(type.InternalType(), [&]<typename T> {
      if constexpr (duckdb::SUMMABLE<T>) {
        stats.SetSum(duckdb::SumOfValues(
          duckdb::FlatVector::GetData<T>(chunk.data),
          duckdb::FlatVector::Validity(chunk.data), 0, chunk.count));
      }
    });
  }
  return stats;
}

// A vector that refers to another one takes over its parts with their types,
// and there the names of an enum can have changed since.
bool CanReference(const duckdb::LogicalType& type,
                  const duckdb::LogicalType& source) {
  return type == source &&
         (!type.IsNested() || type.IsSame(source) ||
          !duckdb::TypeVisitor::Contains(type, duckdb::LogicalTypeId::ENUM));
}

}  // namespace

duckdb::BaseStatistics ChunkStatistics(const duckdb::LogicalType& type,
                                       const duckdb::Vector& data,
                                       duckdb::idx_t count) {
  const ChunkView chunk{data, count};
  auto stats = duckdb::BaseStatistics::CreateEmpty(type);
  if (stats.GetStatsType() == duckdb::StatisticsType::NUMERIC_STATS) {
    irs::Resolve<duckdb::FixedWidthTypes>(type.InternalType(), [&]<typename T> {
      CollectNumeric<T>(stats, chunk);
    });
    return stats;
  }
  if (type.InternalType() == duckdb::PhysicalType::VARCHAR) {
    duckdb::StatsWriter<duckdb::string_t> writer{type};
    Collect<duckdb::string_t>(writer, chunk);
    writer.Merge(stats);
    if (stats.GetStatsType() == duckdb::StatisticsType::STRING_STATS) {
      SetExactBounds(stats, chunk);
    }
    return stats;
  }
  return duckdb::BaseStatistics::CreateUnknown(type);
}

duckdb::BaseStatistics HotChunkStats::Get(const duckdb::LogicalType& type,
                                          const WriteChunk& chunk) {
  if (chunk.count != STANDARD_VECTOR_SIZE) {
    return FlatChunkStatistics(type, chunk);
  }
  auto& full = _full[chunk.data.GetBufferRef().get()];
  if (!full) {
    full = FlatChunkStatistics(type, chunk);
  }
  return full->Copy();
}

void HotChunkStats::Seed(const WriteChunk& chunk,
                         const duckdb::BaseStatistics& stats) {
  SDB_ASSERT(chunk.count == STANDARD_VECTOR_SIZE);
  if (auto& full = _full[chunk.data.GetBufferRef().get()]; !full) {
    full = stats.Copy();
  }
}

void HotChunkStats::MergeDistinct(DistinctStats mode, const WriteChunk& chunk,
                                  duckdb::DistinctStatistics& out) {
  if (chunk.count != STANDARD_VECTOR_SIZE) {
    UpdateDistinct(out, mode, chunk.data, chunk.count, _hashes);
    return;
  }
  const auto [full, added] =
    _full_distinct.try_emplace(chunk.data.GetBufferRef().get());
  if (added) {
    UpdateDistinct(full->second, mode, chunk.data, chunk.count, _hashes);
  }
  out.Merge(full->second);
}

std::unique_ptr<ColumnReader> HotColumnReader::Make(StagedColumn&& column,
                                                    HotChunkStats* stats) {
  std::unique_ptr<duckdb::DistinctStatistics> distinct;
  if (stats && column.distinct != DistinctStats::None) {
    distinct = std::make_unique<duckdb::DistinctStatistics>();
    for (const auto& chunk : column.chunks) {
      stats->MergeDistinct(column.distinct, chunk, *distinct);
    }
  }
  auto reader = Build(std::move(column), stats);
  reader->AdoptDistinct(std::move(distinct));
  return reader;
}

std::unique_ptr<ColumnReader> HotColumnReader::Concat(
  field_id id, const duckdb::LogicalType& type, DistinctStats distinct,
  std::span<const HotColumnPart> parts) {
  uint64_t left = 0;
  for (const auto& part : parts) {
    left += part.rows;
  }
  StagedColumn column{.id = id, .type = type};
  HotChunkStats stats;
  std::optional<WriteChunk> pending;
  duckdb::idx_t capacity = 0;
  const auto flush = [&] {
    if (pending) {
      duckdb::FlatVector::SetSize(pending->data, pending->count);
      CertifyPayloads(pending->data);
      column.chunks.push_back(std::move(*pending));
      pending.reset();
    }
  };
  const auto append = [&](const duckdb::Vector* source, uint64_t rows) {
    duckdb::idx_t from = 0;
    while (rows != 0) {
      if (!pending) {
        capacity = static_cast<duckdb::idx_t>(
          std::min<uint64_t>(left, STANDARD_VECTOR_SIZE));
        pending.emplace(duckdb::Vector{type, capacity}, 0);
      }
      auto& chunk = *pending;
      const auto take = static_cast<duckdb::idx_t>(
        std::min<uint64_t>(rows, capacity - chunk.count));
      if (source) {
        duckdb::VectorOperations::Copy(*source, chunk.data, from + take, from,
                                       chunk.count);
      } else {
        duckdb::FlatVector::SetNulls(chunk.data, chunk.count,
                                     chunk.count + take);
      }
      chunk.count += take;
      from += take;
      rows -= take;
      left -= take;
      if (chunk.count == capacity) {
        flush();
      }
    }
  };
  std::unique_ptr<duckdb::DistinctStatistics> merged;
  duckdb::Vector hashes{duckdb::LogicalType::HASH, nullptr};
  if (distinct != DistinctStats::None) {
    merged = std::make_unique<duckdb::DistinctStatistics>();
  }
  for (const auto& part : parts) {
    if (!part.column) {
      append(nullptr, part.rows);
      continue;
    }
    SDB_ENSURE(part.column->InMemory(), "column ", id,
               " of a piece merge is not held in memory");
    if (part.column->Patched()) {
      const auto rows = part.column->RowCount();
      SDB_ASSERT(part.column->Type() == type && rows <= part.rows);
      ReadContext ctx{};
      auto state = part.column->InitScan(ctx);
      VectorScratch scratch{type};
      for (uint64_t row = 0; row < rows;) {
        const auto take = static_cast<duckdb::idx_t>(
          std::min<uint64_t>(rows - row, STANDARD_VECTOR_SIZE));
        auto& values = scratch.Reset();
        part.column->Scan(state, values, take);
        append(&values, take);
        if (merged) {
          UpdateDistinct(*merged, distinct, values, take, hashes);
        }
        row += take;
      }
      append(nullptr, part.rows - rows);
      continue;
    }
    const auto& hot = utils::downCast<HotColumnReader>(*part.column);
    SDB_ASSERT(hot.Type() == type && hot.RowCount() <= part.rows);
    const auto blocks = hot.DataBlocks();
    for (size_t i = 0; i < hot._chunks.size(); ++i) {
      const auto& chunk = hot._chunks[i];
      if (chunk.count != STANDARD_VECTOR_SIZE) {
        append(&chunk.data, chunk.count);
        continue;
      }
      flush();
      const auto& shared = column.chunks.emplace_back(
        duckdb::Vector::Ref(chunk.data), chunk.count);
      if (!blocks.empty()) {
        stats.Seed(shared, blocks[i].statistics);
      }
      left -= chunk.count;
    }
    append(nullptr, part.rows - hot.RowCount());
    if (!merged) {
      continue;
    }
    if (const auto* stored = hot.Distinct()) {
      merged->Merge(*stored);
      continue;
    }
    for (const auto& chunk : hot._chunks) {
      UpdateDistinct(*merged, distinct, chunk.data, chunk.count, hashes);
    }
  }
  flush();
  SDB_ASSERT(left == 0);
  auto reader = Build(std::move(column), &stats);
  reader->AdoptDistinct(std::move(merged));
  return reader;
}

std::unique_ptr<HotColumnReader> HotColumnReader::Build(StagedColumn&& column,
                                                        HotChunkStats* stats) {
  std::vector<std::unique_ptr<ColumnReader>> children;
  if (column.type.InternalType() == duckdb::PhysicalType::STRUCT &&
      column.type.id() != duckdb::LogicalTypeId::VARIANT) {
    const auto& child_types = duckdb::StructType::GetChildTypes(column.type);
    children.reserve(child_types.size());
    for (size_t i = 0; i < child_types.size(); ++i) {
      StagedColumn child{.id = column.id, .type = child_types[i].second};
      child.chunks.reserve(column.chunks.size());
      for (const auto& chunk : column.chunks) {
        const auto& entries = duckdb::StructVector::GetEntries(chunk.data);
        child.chunks.push_back(
          WriteChunk{duckdb::Vector::Ref(entries[i]), chunk.count});
      }
      children.push_back(Build(std::move(child), stats));
    }
  } else if (column.type.id() == duckdb::LogicalTypeId::ARRAY) {
    const auto size = duckdb::ArrayType::GetSize(column.type);
    StagedColumn child{.id = column.id,
                       .type = duckdb::ArrayType::GetChildType(column.type)};
    child.chunks.reserve(column.chunks.size());
    for (const auto& chunk : column.chunks) {
      child.chunks.push_back(WriteChunk{
        duckdb::Vector::Ref(duckdb::ArrayVector::GetChild(chunk.data)),
        chunk.count * size});
    }
    children.push_back(Build(std::move(child), nullptr));
  }
  TrackedVector<ColumnBlockMeta> blocks;
  if (HasOwnBlocks(column.type)) {
    const auto* codec =
      codecs::GetCodec(duckdb::CompressionType::COMPRESSION_UNCOMPRESSED,
                       column.type.InternalType());
    SDB_ASSERT(codec);
    blocks.reserve(column.chunks.size());
    for (const auto& chunk : column.chunks) {
      blocks.push_back(ColumnBlockMeta{
        .statistics = stats
                        ? stats->Get(column.type, chunk)
                        : duckdb::BaseStatistics::CreateUnknown(column.type),
        .tuple_count = chunk.count,
        .codec = codec,
      });
    }
  }
  return std::make_unique<HotColumnReader>(
    column.id, std::move(column.type), std::move(blocks),
    std::move(column.chunks), std::move(children));
}

HotColumnReader::HotColumnReader(
  field_id id, duckdb::LogicalType type, TrackedVector<ColumnBlockMeta> blocks,
  TrackedVector<WriteChunk> chunks,
  std::vector<std::unique_ptr<ColumnReader>> children)
  : ColumnReader{id, std::move(type), blocks, nullptr, std::move(children)},
    _blocks{std::move(blocks)},
    _chunks{std::move(chunks)} {
  _in_memory = true;
  _starts.reserve(_chunks.size() + 1);
  uint64_t rows = 0;
  _starts.push_back(rows);
  for (const auto& chunk : _chunks) {
    rows += chunk.count;
    _starts.push_back(rows);
  }
  _row_count = rows;
  if (DataBlocks().empty()) {
    _stats = duckdb::BaseStatistics::CreateUnknown(_type).ToUnique();
    if (_stats->GetStatsType() == duckdb::StatisticsType::STRUCT_STATS) {
      for (size_t i = 0; i < _children.size(); ++i) {
        duckdb::StructStats::SetChildStats(*_stats, i,
                                           _children[i]->MergedStatistics());
      }
    }
  }
}

size_t HotColumnReader::Bytes() const noexcept {
  size_t bytes = 0;
  for (const auto& chunk : _chunks) {
    bytes += chunk.data.GetAllocationSize();
  }
  return bytes;
}

size_t HotColumnReader::ChunkOf(uint64_t row) const noexcept {
  return static_cast<size_t>(absl::c_upper_bound(_starts, row) -
                             _starts.begin()) -
         1;
}

void HotColumnReader::CopyRows(uint64_t row, duckdb::idx_t count,
                               duckdb::Vector& out, duckdb::idx_t out_offset,
                               bool share_strings,
                               const ScanColumn& column) const {
  while (count != 0) {
    if (row >= _row_count) {
      duckdb::FlatVector::SetNulls(out, out_offset, out_offset + count);
      return;
    }
    const auto chunk = ChunkOf(row);
    const auto in_chunk = static_cast<duckdb::idx_t>(row - _starts[chunk]);
    const auto take =
      std::min<duckdb::idx_t>(count, _chunks[chunk].count - in_chunk);
    const auto& source = _chunks[chunk].data;
    if (column.Derived()) {
      column.Derive(
        source, take, [&](duckdb::idx_t i) { return in_chunk + i; }, out,
        [&](duckdb::idx_t i) { return out_offset + i; });
    } else if (share_strings &&
               source.GetType().InternalType() ==
                 duckdb::PhysicalType::VARCHAR &&
               source.GetVectorType() == duckdb::VectorType::FLAT_VECTOR) {
      std::copy_n(
        duckdb::FlatVector::GetData<duckdb::string_t>(source) + in_chunk, take,
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(out) + out_offset);
      const auto& valid = duckdb::FlatVector::Validity(source);
      auto& target = duckdb::FlatVector::ValidityMutable(out);
      if (!valid.CannotHaveNull() || !target.CannotHaveNull()) {
        for (duckdb::idx_t i = 0; i < take; ++i) {
          target.Set(out_offset + i, valid.RowIsValid(in_chunk + i));
        }
      }
      if (const auto& heap = source.GetBufferRef()->GetAuxiliaryData()) {
        duckdb::StringVector::AddAuxiliaryData(
          out, duckdb::ImmutableStrings::Reference(heap));
      }
    } else {
      duckdb::VectorOperations::Copy(source, out, in_chunk + take, in_chunk,
                                     out_offset);
    }
    row += take;
    count -= take;
    out_offset += take;
  }
}

bool HotColumnReader::FetchPoint(PointReader& reader, uint64_t row,
                                 duckdb::Vector& out,
                                 duckdb::idx_t out_offset) const {
  if (row >= _row_count) {
    duckdb::FlatVector::SetNull(out, out_offset, true);
    return false;
  }
  CopyRows(row, 1, out, out_offset, true, reader.Column());
  return duckdb::FlatVector::Validity(out).RowIsValid(out_offset);
}

bool HotColumnReader::ValidPoint(PointReader&, uint64_t row,
                                 duckdb::Vector&) const {
  if (row >= _row_count) {
    return false;
  }
  const auto chunk = ChunkOf(row);
  duckdb::UnifiedVectorFormat format;
  _chunks[chunk].data.ToUnifiedFormat(format);
  const auto in_chunk = static_cast<duckdb::idx_t>(row - _starts[chunk]);
  return format.validity.RowIsValid(format.sel->get_index(in_chunk));
}

uint64_t HotColumnReader::RowGroupEnd(uint64_t row) const noexcept {
  if (row >= _row_count) {
    return _row_count;
  }
  return *absl::c_upper_bound(_starts, row);
}

duckdb::idx_t HotColumnReader::Scan(ScanState& s, duckdb::Vector& result,
                                    duckdb::idx_t count) const {
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  return ScanCount(s, result, count, 0);
}

duckdb::idx_t HotColumnReader::ScanCount(ScanState& s, duckdb::Vector& result,
                                         duckdb::idx_t count,
                                         duckdb::idx_t result_offset) const {
  CopyRows(s.st.offset_in_column, count, result, result_offset, true, s.column);
  s.st.offset_in_column += count;
  return count;
}

duckdb::idx_t HotColumnReader::GatherFilter(
  ScanState& s, uint64_t anchor, duckdb::idx_t span,
  duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
  duckdb::TableFilterState& filter_state, NullCheckKind,
  duckdb::Vector& scratch) const {
  SDB_ASSERT(anchor >= s.st.offset_in_column,
             "GatherFilter requires ascending rows");
  SDB_ASSERT(span <= STANDARD_VECTOR_SIZE, "GatherFilter decodes one vector");
  s.st.offset_in_column = anchor + span;
  if (anchor < _row_count && !s.column.Derived()) {
    const auto chunk = ChunkOf(anchor);
    const auto in_chunk = static_cast<duckdb::idx_t>(anchor - _starts[chunk]);
    const auto& source = _chunks[chunk].data;
    if (in_chunk + span <= _chunks[chunk].count &&
        source.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
        CanReference(scratch.GetType(), source.GetType())) {
      scratch.Reference(duckdb::Vector{source, in_chunk, in_chunk + span});
      return codecs::FilterRows(sel, scratch, filter_state, span, sel_count);
    }
  }
  scratch.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  duckdb::FlatVector::ValidityMutable(scratch).SetAllValid(span);
  CopyRows(anchor, span, scratch, 0, false, s.column);
  return codecs::FilterRows(sel, scratch, filter_state, span, sel_count);
}

}  // namespace irs

////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/parquet/writer/enum.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/primitive_dictionary.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "server/formats/parquet/encoding/rle_bp_encoder.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/valid_batches.hpp"

namespace duckdb {

class Vector;

using duckdb_parquet::Encoding;

namespace {

class EnumStatisticsState : public StringStatisticsState {
 public:
  bool MinIsExact() override { return false; }
  bool MaxIsExact() override { return false; }
};

class EnumColumnWriterState : public PrimitiveColumnWriterState {
 public:
  EnumColumnWriterState(ParquetWriter& writer,
                        duckdb_parquet::RowGroup& row_group, idx_t col_idx,
                        idx_t enum_count)
    : PrimitiveColumnWriterState(writer, row_group, col_idx),
      seen(enum_count) {}

  std::vector<uint8_t> seen;
};

}  // namespace

class EnumWriterPageState : public ColumnWriterPageState {
 public:
  EnumWriterPageState(uint32_t bit_width, std::span<uint8_t> seen)
    : encoder(bit_width, true), seen(seen) {}

  RleBpEncoder encoder;
  std::span<uint8_t> seen;
};

EnumColumnWriter::EnumColumnWriter(ParquetWriter& writer,
                                   ParquetColumnSchema&& column_schema,
                                   std::vector<Identifier> schema_path_p)
  : PrimitiveColumnWriter(writer, std::move(column_schema),
                          std::move(schema_path_p)) {
  bit_width =
    RleBpDecoder::ComputeBitWidthFromValueCount(EnumType::GetSize(Type()));
}

std::unique_ptr<ColumnWriterState> EnumColumnWriter::InitializeWriteState(
  duckdb_parquet::RowGroup& row_group) {
  auto result = std::make_unique<EnumColumnWriterState>(
    writer, row_group, row_group.columns.size(), EnumType::GetSize(Type()));
  RegisterToRowGroup(row_group);
  return result;
}

std::unique_ptr<ColumnWriterStatistics>
EnumColumnWriter::InitializeStatsState() {
  return std::make_unique<EnumStatisticsState>();
}

template<typename T>
void EnumColumnWriter::WriteEnumInternal(WriteStream& temp_writer,
                                         Vector& input_column,
                                         idx_t chunk_start, idx_t chunk_end,
                                         EnumWriterPageState& page_state) {
  auto* const seen = page_state.seen.data();
  ForEachValidBatch(FlatVector::Validity(input_column),
                    FlatVector::GetData<T>(input_column), chunk_start,
                    chunk_end, [&](std::span<const T> values) {
                      page_state.encoder.Write(temp_writer, values);
                      for (const auto value : values) {
                        seen[value] = 1;
                      }
                    });
}

void EnumColumnWriter::WriteVector(WriteStream& temp_writer,
                                   ColumnWriterStatistics* stats_p,
                                   ColumnWriterPageState* page_state_p,
                                   Vector& input_column, idx_t chunk_start,
                                   idx_t chunk_end) {
  auto& page_state = downCast<EnumWriterPageState>(*page_state_p);
  irs::Resolve<EnumTypes>(
    Type().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      WriteEnumInternal<T>(temp_writer, input_column, chunk_start, chunk_end,
                           page_state);
    });
}

std::unique_ptr<ColumnWriterPageState> EnumColumnWriter::InitializePageState(
  PrimitiveColumnWriterState& state, idx_t page_idx) {
  return std::make_unique<EnumWriterPageState>(
    bit_width, downCast<EnumColumnWriterState>(state).seen);
}

void EnumColumnWriter::FlushPageState(WriteStream& temp_writer,
                                      ColumnWriterPageState* state_p) {
  downCast<EnumWriterPageState>(*state_p).encoder.Finish(temp_writer);
}

idx_t EnumColumnWriter::DictionarySize(PrimitiveColumnWriterState& state_p) {
  return absl::c_count(downCast<EnumColumnWriterState>(state_p).seen, 1);
}

void EnumColumnWriter::FlushDictionary(PrimitiveColumnWriterState& state,
                                       ColumnWriterStatistics* stats_p) {
  const auto& seen = downCast<EnumColumnWriterState>(state).seen;
  auto& stats = downCast<StringStatisticsState>(*stats_p);
  auto& enum_values = EnumType::GetValuesInsertOrder(Type());
  auto enum_count = EnumType::GetSize(Type());
  auto string_values = FlatVector::GetData<string_t>(enum_values);
  // first write the contents of the dictionary page to a temporary buffer
  PrimitiveDictionaryTargetData target;
  target.size = enum_count * sizeof(uint32_t);
  for (idx_t r = 0; r < enum_count; r++) {
    target.size += seen[r] ? string_values[r].GetSize() : 0;
  }
  target.data = BufferAllocator::Get(writer.GetContext())
                  .Allocate(std::max<idx_t>(target.size, 1));
  auto* out = target.data.get();
  for (idx_t r = 0; r < enum_count; r++) {
    D_ASSERT(!FlatVector::IsNull(enum_values, r));
    const auto size =
      static_cast<uint32_t>(seen[r] ? string_values[r].GetSize() : 0);
    Store<uint32_t>(size, out);
    out += sizeof(uint32_t);
    if (seen[r]) {
      stats.Update(string_values[r]);
      memcpy(out, string_values[r].GetData(), size);
      out += size;
    }
  }
  D_ASSERT(out == target.data.get() + target.size);
  // flush the dictionary page and add it to the to-be-written pages
  WriteDictionary(state, std::move(target), enum_count);
}

}  // namespace duckdb

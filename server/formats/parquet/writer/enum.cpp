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

#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "server/formats/parquet/encoding/rle_bp_encoder.hpp"
#include "server/formats/parquet/writer.hpp"

namespace duckdb {

class Vector;

using duckdb_parquet::Encoding;

namespace {

class EnumStatisticsState : public StringStatisticsState {
 public:
  bool MinIsExact() override { return false; }
  bool MaxIsExact() override { return false; }
};

}  // namespace

class EnumWriterPageState : public ColumnWriterPageState {
 public:
  explicit EnumWriterPageState(uint32_t bit_width)
    : encoder(bit_width), written_value(false) {}

  RleBpEncoder encoder;
  bool written_value;
};

EnumColumnWriter::EnumColumnWriter(ParquetWriter& writer,
                                   ParquetColumnSchema&& column_schema,
                                   std::vector<Identifier> schema_path_p)
  : PrimitiveColumnWriter(writer, std::move(column_schema),
                          std::move(schema_path_p)) {
  bit_width =
    RleBpDecoder::ComputeBitWidthFromValueCount(EnumType::GetSize(Type()));
  seen_enum.resize(EnumType::GetSize(Type()), false);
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
  auto& mask = FlatVector::ValidityMutable(input_column);
  auto* ptr = FlatVector::GetData<T>(input_column);
  for (idx_t r = chunk_start; r < chunk_end; r++) {
    if (mask.RowIsValid(r)) {
      if (!page_state.written_value) {
        // first value: write the bit-width as a one-byte entry and initialize
        // writer
        temp_writer.Write<uint8_t>(bit_width);
        page_state.encoder.BeginWrite();
        page_state.written_value = true;
      }
      page_state.encoder.WriteValue(temp_writer, ptr[r]);
      seen_enum[ptr[r]] = true;
    }
  }
}

void EnumColumnWriter::WriteVector(WriteStream& temp_writer,
                                   ColumnWriterStatistics* stats_p,
                                   ColumnWriterPageState* page_state_p,
                                   Vector& input_column, idx_t chunk_start,
                                   idx_t chunk_end) {
  auto& page_state = downCast<EnumWriterPageState>(*page_state_p);
  switch (Type().InternalType()) {
    case PhysicalType::UINT8:
      WriteEnumInternal<uint8_t>(temp_writer, input_column, chunk_start,
                                 chunk_end, page_state);
      break;
    case PhysicalType::UINT16:
      WriteEnumInternal<uint16_t>(temp_writer, input_column, chunk_start,
                                  chunk_end, page_state);
      break;
    case PhysicalType::UINT32:
      WriteEnumInternal<uint32_t>(temp_writer, input_column, chunk_start,
                                  chunk_end, page_state);
      break;
    default:
      throw InternalException("Unsupported internal enum type");
  }
}

std::unique_ptr<ColumnWriterPageState> EnumColumnWriter::InitializePageState(
  PrimitiveColumnWriterState& state, idx_t page_idx) {
  return std::make_unique<EnumWriterPageState>(bit_width);
}

void EnumColumnWriter::FlushPageState(WriteStream& temp_writer,
                                      ColumnWriterPageState* state_p) {
  auto& page_state = downCast<EnumWriterPageState>(*state_p);
  if (!page_state.written_value) {
    // all values are null
    // just write the bit width
    temp_writer.Write<uint8_t>(bit_width);
    return;
  }
  page_state.encoder.FinishWrite(temp_writer);
}

duckdb_parquet::Encoding::type EnumColumnWriter::GetEncoding(
  PrimitiveColumnWriterState& state) {
  return Encoding::RLE_DICTIONARY;
}

bool EnumColumnWriter::HasDictionary(PrimitiveColumnWriterState& state) {
  return true;
}

idx_t EnumColumnWriter::DictionarySize(PrimitiveColumnWriterState& state_p) {
  return EnumType::GetSize(Type());
}

void EnumColumnWriter::FlushDictionary(PrimitiveColumnWriterState& state,
                                       ColumnWriterStatistics* stats_p) {
  auto& stats = downCast<StringStatisticsState>(*stats_p);
  auto& enum_values = EnumType::GetValuesInsertOrder(Type());
  auto enum_count = EnumType::GetSize(Type());
  auto string_values = FlatVector::GetData<string_t>(enum_values);
  // first write the contents of the dictionary page to a temporary buffer
  auto temp_writer =
    std::make_unique<MemoryStream>(BufferAllocator::Get(writer.GetContext()));
  for (idx_t r = 0; r < enum_count; r++) {
    D_ASSERT(!FlatVector::IsNull(enum_values, r));
    if (seen_enum[r]) {
      stats.Update(string_values[r]);
      temp_writer->Write<uint32_t>(string_values[r].GetSize());
      temp_writer->WriteData(const_data_ptr_cast(string_values[r].GetData()),
                             string_values[r].GetSize());
    } else {
      temp_writer->Write<uint32_t>(0);
    }
  }
  // flush the dictionary page and add it to the to-be-written pages
  WriteDictionary(state, std::move(temp_writer), enum_count);
}

idx_t EnumColumnWriter::GetRowSize(
  const Vector& vector, const idx_t index,
  const PrimitiveColumnWriterState& state) const {
  return (bit_width + 7) / 8;
}

}  // namespace duckdb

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

#pragma once

#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb {

struct BooleanParquetValueConversion;

class BooleanColumnReader
  : public TemplatedColumnReader<bool, BooleanParquetValueConversion> {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::BOOL;

 public:
  BooleanColumnReader(const ParquetReader& reader,
                      const ParquetColumnSchema& schema)
    : TemplatedColumnReader<bool, BooleanParquetValueConversion>(reader,
                                                                 schema),
      byte_pos(0) {}

  uint8_t byte_pos;

  void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows,
                      const ArenaSpan<ColumnChunk>& columns,
                      ThriftFileTransport& transport_p) override {
    byte_pos = 0;
    TemplatedColumnReader<bool, BooleanParquetValueConversion>::InitializeRead(
      row_group_idx_p, row_group_num_rows, columns, transport_p);
  }

  void ResetPage() override { byte_pos = 0; }

  void Plain(ByteBuffer& plain_data, uint8_t* defines, uint64_t num_values,
             idx_t result_offset, Vector& result) override {
    auto* values =
      reinterpret_cast<uint8_t*>(FlatVector::GetDataMutable<bool>(result)) +
      result_offset;
    const bool has_nulls = HasDefines() && defines;
    const idx_t valid = has_nulls
                          ? GetValidCount(defines, num_values, result_offset)
                          : num_values;
    UnpackBits(plain_data, values, valid);
    if (valid == num_values) {
      return;
    }
    auto& validity = FlatVector::ValidityMutable(result);
    for (idx_t i = num_values, next = valid; i-- > 0;) {
      if (defines[result_offset + i] == MaxDefine()) {
        values[i] = values[--next];
      } else {
        validity.SetInvalid(result_offset + i);
      }
    }
  }

 private:
  void UnpackBits(ByteBuffer& plain_data, uint8_t* values, idx_t count) {
    const idx_t bits = byte_pos + count;
    plain_data.available((bits + 7) / 8);
    bitpacking::UnpackValues<uint8_t>(plain_data.ptr, byte_pos, values, count,
                                      1);
    plain_data.unsafe_inc(bits / 8);
    byte_pos = UnsafeNumericCast<uint8_t>(bits % 8);
  }
};

struct BooleanParquetValueConversion {
  template<bool CHECKED>
  static bool PlainRead(ByteBuffer& plain_data, ColumnReader& reader) {
    auto& byte_pos = downCast<BooleanColumnReader>(reader).byte_pos;
    if (CHECKED && byte_pos == 0) {
      plain_data.available(1);
    }
    bool ret = (*plain_data.ptr >> byte_pos) & 1;
    if (++byte_pos == 8) {
      byte_pos = 0;
      plain_data.unsafe_inc(1);
    }
    return ret;
  }

  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    PlainRead<CHECKED>(plain_data, reader);
  }

  static bool PlainAvailable(const ByteBuffer& plain_data, const idx_t count) {
    constexpr idx_t MAX_BYTE_POS = 7;
    return plain_data.check_available((MAX_BYTE_POS + count + 7) / 8);
  }

  static idx_t PlainConstantSize() { return 0; }
};

}  // namespace duckdb

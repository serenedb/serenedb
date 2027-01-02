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

#include <stdint.h>

#include <memory>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class Vector;
struct SelectionVector;
struct ParquetColumnSchema;
class ParquetReader;

// Column reader that writes byte length of each value into a BIGINT vector.
class ByteArrayLengthColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INT64;

  ByteArrayLengthColumnReader(const ParquetReader& reader,
                              const ParquetColumnSchema& schema);

  idx_t fixed_width_string_length{DConstants::INVALID_INDEX};

  bool ReadsByteLengths() const final { return true; }
  std::unique_ptr<BaseStatistics> Stats(
    const duckdb_parquet::RowGroup& row_group, idx_t row_group_idx) final;
  std::unique_ptr<BaseStatistics> PageStats(
    const duckdb_parquet::Statistics& page_stats) const final {
    return LengthStats(page_stats, nullptr);
  }

 private:
  std::unique_ptr<BaseStatistics> LengthStats(
    const duckdb_parquet::Statistics& statistics,
    optional_ptr<const ColumnChunk> column) const;

  void KeepSelected(Vector& result, const SelectionVector& sel, idx_t count,
                    SelCache& cache) const override {
    MoveSelected<int64_t>(result, sel, count, cache);
  }

 protected:
  void Plain(ByteBuffer& plain_data, uint8_t* defines, idx_t num_values,
             idx_t result_offset, Vector& result) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "ByteArrayLengthColumnReader requires shared-buffer Plain overload"));
  }
  void Plain(std::shared_ptr<ResizeableBuffer>& plain_data, uint8_t* defines,
             idx_t num_values, idx_t result_offset, Vector& result) override;
  void PlainSkip(ByteBuffer& plain_data, uint8_t* defines,
                 idx_t num_values) override;
  void PlainSelect(std::shared_ptr<ResizeableBuffer>& plain_data,
                   uint8_t* defines, idx_t num_values, Vector& result,
                   const SelectionVector& sel, idx_t count,
                   idx_t result_offset) override;

  bool SupportsDirectFilter() const override { return true; }
  bool SupportsDirectSelect() const override { return true; }
};

struct ByteArrayLengthValueConversion {
  template<bool CHECKED>
  static int64_t PlainRead(ByteBuffer& plain_data, ColumnReader& reader) {
    auto& r = downCast<ByteArrayLengthColumnReader>(reader);
    const uint32_t len =
      r.fixed_width_string_length == DConstants::INVALID_INDEX
        ? plain_data.read<uint32_t>()
        : r.fixed_width_string_length;
    plain_data.available(len);
    plain_data.inc(len);
    return static_cast<int64_t>(len);
  }
  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    auto& r = downCast<ByteArrayLengthColumnReader>(reader);
    const uint32_t len =
      r.fixed_width_string_length == DConstants::INVALID_INDEX
        ? plain_data.read<uint32_t>()
        : r.fixed_width_string_length;
    plain_data.inc(len);
  }
  static bool PlainAvailable(const ByteBuffer&, const idx_t) { return false; }
  static idx_t PlainConstantSize() { return 0; }
};

}  // namespace duckdb

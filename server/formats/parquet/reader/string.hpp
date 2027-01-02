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
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"
#include "server/formats/raw_predicates.hpp"
#include "server/formats/values/parsers.hpp"

namespace duckdb {

class ParquetReader;
class Vector;
struct ParquetColumnSchema;
struct SelectionVector;

class StringColumnReader : public ColumnReader {
 public:
  enum class StringColumnType : uint8_t {
    VARCHAR,
    JSON,
    OTHER,
  };

  static StringColumnType GetStringColumnType(const LogicalType& type) {
    if (type.IsJSONType()) {
      return StringColumnType::JSON;
    }
    if (type.id() == LogicalTypeId::VARCHAR) {
      return StringColumnType::VARCHAR;
    }
    return StringColumnType::OTHER;
  }

 public:
  static constexpr const PhysicalType TYPE = PhysicalType::VARCHAR;
  void SetCurrentResult(Vector& result) const {
    current_plain_result = &result;
  }

 public:
  StringColumnReader(const ParquetReader& reader,
                     const ParquetColumnSchema& schema);
  idx_t fixed_width_string_length;
  const StringColumnType string_column_type;
  bool ascii_page = false;

 public:
  static bool IsValid(const char* str_data, uint32_t str_len, bool is_varchar);
  string_t VerifyString(const char* str_data, uint32_t str_len,
                        bool is_varchar) const;
  string_t VerifyString(const char* str_data, uint32_t str_len) const;

  static void ReferenceBlock(Vector& result,
                             std::shared_ptr<ResizeableBuffer>& block);

  void KeepSelected(Vector& result, const SelectionVector& sel, idx_t count,
                    SelCache& cache) const override {
    MoveSelected<string_t>(result, sel, count, cache);
  }

 protected:
  void Plain(ByteBuffer& plain_data, uint8_t* defines, idx_t num_values,
             idx_t result_offset, Vector& result) override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "StringColumnReader can only read plain data from a shared buffer"));
  }
  void Plain(std::shared_ptr<ResizeableBuffer>& plain_data, uint8_t* defines,
             idx_t num_values, idx_t result_offset, Vector& result) override;
  void PlainSkip(ByteBuffer& plain_data, uint8_t* defines,
                 idx_t num_values) override;
  void PlainSelect(std::shared_ptr<ResizeableBuffer>& plain_data,
                   uint8_t* defines, idx_t num_values, Vector& result,
                   const SelectionVector& sel, idx_t count,
                   idx_t result_offset) override;
  void PlainPage(const ByteBuffer& values) override;

  bool SupportsDirectFilter() const override { return true; }
  bool SupportsDirectSelect() const override { return true; }
  bool PlainFilters(const TableFilter& filter) override;
  void PlainFilter(std::shared_ptr<ResizeableBuffer>& plain_data,
                   uint8_t* defines, idx_t num_values, Vector& result,
                   SelectionVector& sel, idx_t& approved_tuple_count) override;

 private:
  void PlainFilterContains(ByteBuffer& values, uint8_t* defines,
                           idx_t num_values, Vector& result,
                           SelectionVector& passed, idx_t& count);

  mutable optional_ptr<Vector> current_plain_result;
  optional_ptr<const TableFilter> raw_filter;
  std::vector<RawPredicate> raw_predicates;
  std::shared_ptr<RawContains> raw_contains;
};

struct StringParquetValueConversion {
  template<bool CHECKED>
  static string_t PlainRead(ByteBuffer& plain_data, ColumnReader& reader) {
    auto& scr = downCast<StringColumnReader>(reader);
    uint32_t str_len = scr.fixed_width_string_length == 0
                         ? plain_data.read<uint32_t>()
                         : scr.fixed_width_string_length;
    plain_data.available(str_len);
    auto plain_str = char_ptr_cast(plain_data.ptr);
    string_t ret_str;
    if (scr.ascii_page) {
      MakeString(plain_str, str_len, plain_str + plain_data.len, ret_str);
    } else {
      ret_str = scr.VerifyString(plain_str, str_len);
    }
    plain_data.inc(str_len);
    return ret_str;
  }
  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    auto& scr = downCast<StringColumnReader>(reader);
    uint32_t str_len = scr.fixed_width_string_length == 0
                         ? plain_data.read<uint32_t>()
                         : scr.fixed_width_string_length;
    plain_data.inc(str_len);
  }
  static bool PlainAvailable(const ByteBuffer& plain_data, const idx_t count) {
    return false;
  }

  static idx_t PlainConstantSize() { return 0; }
};

}  // namespace duckdb

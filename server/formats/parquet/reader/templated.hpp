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

#include "iresearch/utils/helper.hpp"
#include "server/formats/parquet/column_reader.hpp"

namespace duckdb {

template<typename VALUE_TYPE>
struct TemplatedParquetValueConversion {
  template<bool CHECKED>
  static VALUE_TYPE PlainRead(ByteBuffer& plain_data, ColumnReader& reader) {
    if (CHECKED) {
      return plain_data.read<VALUE_TYPE>();
    } else {
      return plain_data.unsafe_read<VALUE_TYPE>();
    }
  }

  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    if (CHECKED) {
      plain_data.inc(sizeof(VALUE_TYPE));
    } else {
      plain_data.unsafe_inc(sizeof(VALUE_TYPE));
    }
  }

  static bool PlainAvailable(const ByteBuffer& plain_data, const idx_t count) {
    return plain_data.check_available(count * sizeof(VALUE_TYPE));
  }

  static idx_t PlainConstantSize() { return sizeof(VALUE_TYPE); }
};

template<typename VALUE_TYPE, typename VALUE_CONVERSION>
class TemplatedColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INVALID;

 public:
  TemplatedColumnReader(const ParquetReader& reader,
                        const ParquetColumnSchema& schema)
    : ColumnReader(reader, schema) {}

  std::shared_ptr<ResizeableBuffer> dict;

 public:
  void AllocateDict(idx_t size) {
    if (!dict) {
      dict = std::make_shared<ResizeableBuffer>(GetAllocator(), size);
    } else {
      dict->resize(GetAllocator(), size);
    }
  }

  void Plain(ByteBuffer& plain_data, uint8_t* defines, uint64_t num_values,
             idx_t result_offset, Vector& result) override {
    PlainTemplated<VALUE_TYPE, VALUE_CONVERSION>(
      plain_data, defines, num_values, result_offset, result);
  }

  void PlainSkip(ByteBuffer& plain_data, uint8_t* defines,
                 idx_t num_values) override {
    PlainSkipTemplated<VALUE_CONVERSION>(plain_data, defines, num_values);
  }

  bool SupportsDirectFilter() const override { return true; }
};

template<typename PARQUET_PHYSICAL_TYPE, typename DUCKDB_PHYSICAL_TYPE,
         DUCKDB_PHYSICAL_TYPE (*FUNC)(const PARQUET_PHYSICAL_TYPE& input)>
struct CallbackParquetValueConversion {
  template<bool CHECKED>
  static DUCKDB_PHYSICAL_TYPE PlainRead(ByteBuffer& plain_data,
                                        ColumnReader& reader) {
    if (CHECKED) {
      return FUNC(plain_data.read<PARQUET_PHYSICAL_TYPE>());
    } else {
      return FUNC(plain_data.unsafe_read<PARQUET_PHYSICAL_TYPE>());
    }
  }

  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    if (CHECKED) {
      plain_data.inc(sizeof(PARQUET_PHYSICAL_TYPE));
    } else {
      plain_data.unsafe_inc(sizeof(PARQUET_PHYSICAL_TYPE));
    }
  }

  static bool PlainAvailable(const ByteBuffer& plain_data, const idx_t count) {
    return plain_data.check_available(count * sizeof(PARQUET_PHYSICAL_TYPE));
  }

  static idx_t PlainConstantSize() { return 0; }
};

}  // namespace duckdb

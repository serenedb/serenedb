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

#include "server/formats/parquet/reader/struct.hpp"

#include <stdint.h>

#include <algorithm>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/column_reader.hpp"

namespace duckdb_parquet {

struct ColumnChunk;

}  // namespace duckdb_parquet
namespace duckdb {

class ParquetReader;
class ThriftFileTransport;
struct ParquetColumnSchema;

//===--------------------------------------------------------------------===//
// Struct Column Reader
//===--------------------------------------------------------------------===//
StructColumnReader::StructColumnReader(
  const ParquetReader& reader, const ParquetColumnSchema& schema,
  std::vector<std::unique_ptr<ColumnReader>> child_readers_p)
  : ColumnReader(reader, schema), child_readers(std::move(child_readers_p)) {
  D_ASSERT(Type().InternalType() == PhysicalType::STRUCT);
  for (auto& child : child_readers) {
    if (child) {
      child->SetParent(*this);
    }
  }
}

void StructColumnReader::InitializeRead(idx_t row_group_idx_p,
                                        idx_t row_group_num_rows,
                                        const ArenaSpan<ColumnChunk>& columns,
                                        ThriftFileTransport& transport_p) {
  for (auto& child : child_readers) {
    if (!child) {
      continue;
    }
    child->InitializeRead(row_group_idx_p, row_group_num_rows, columns,
                          transport_p);
  }
}

idx_t StructColumnReader::Read(ColumnReaderInput& input, Vector& result) {
  auto& struct_entries = StructVector::GetEntries(result);
  D_ASSERT(StructType::GetChildTypes(Type()).size() == struct_entries.size());

  if (pending_skips > 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("StructColumnReader cannot have pending skips"));
  }
  auto& num_values = input.num_values;
  auto& define_out = input.define_out;
  auto& repeat_out = input.repeat_out;

  // If the child reader values are all valid, "define_out" may not be
  // initialized at all So, we just initialize them to all be valid beforehand
  std::fill_n(define_out, num_values, MaxDefine());

  optional_idx read_count;
  for (idx_t i = 0; i < child_readers.size(); i++) {
    auto& child = child_readers[i];
    auto& target_vector = struct_entries[i];
    if (!child) {
      // if we are not scanning this vector - set it to NULL
      ConstantVector::SetNull(target_vector, count_t(num_values));
      continue;
    }
    ColumnReaderInput child_input(num_values, define_out, repeat_out);
    auto child_num_values = child->Read(child_input, target_vector);
    if (!read_count.IsValid()) {
      read_count = child_num_values;
    } else if (read_count.GetIndex() != child_num_values) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Struct child row count mismatch"));
    }
  }
  if (!read_count.IsValid()) {
    read_count = num_values;
  }
  // set the validity mask for this level
  auto& validity = FlatVector::ValidityMutable(result);
  for (idx_t i = 0; i < read_count.GetIndex(); i++) {
    if (define_out[i] < MaxDefine()) {
      validity.SetInvalid(i);
    }
  }
  // set the parent struct's size so it matches its children (each child reader
  // sets its own size)
  FlatVector::SetSize(result, count_t(read_count.GetIndex()));

  return read_count.GetIndex();
}

void StructColumnReader::Skip(idx_t num_values) {
  for (auto& child : child_readers) {
    if (!child) {
      continue;
    }
    child->Skip(num_values);
  }
}

void StructColumnReader::RegisterPrefetch(ThriftFileTransport& transport,
                                          bool allow_merge) {
  for (auto& child : child_readers) {
    if (!child) {
      continue;
    }
    child->RegisterPrefetch(transport, allow_merge);
  }
}

void StructColumnReader::GatherColumnChunks(
  irs::containers::FlatHashSet<idx_t>& column_chunks) const {
  for (const auto& child : child_readers) {
    if (child) {
      child->GatherColumnChunks(column_chunks);
    }
  }
}

static bool TypeHasExactRowCount(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::MAP:
      return false;
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      for (auto& kv : StructType::GetChildTypes(type)) {
        if (TypeHasExactRowCount(kv.second)) {
          return true;
        }
      }
      return false;
    default:
      return true;
  }
}

idx_t StructColumnReader::GroupRowsAvailable() {
  for (auto& child : child_readers) {
    if (!child) {
      continue;
    }
    if (TypeHasExactRowCount(child->Type())) {
      return child->GroupRowsAvailable();
    }
  }
  for (auto& child : child_readers) {
    if (!child) {
      continue;
    }
    return child->GroupRowsAvailable();
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("No projected columns in struct?"));
}

}  // namespace duckdb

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

#include "server/formats/parquet/reader/group.hpp"

#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

GroupColumnReader::GroupColumnReader(
  const ParquetReader& reader, const ParquetColumnSchema& schema,
  std::vector<std::unique_ptr<ColumnReader>>&& child_readers_p)
  : ColumnReader(reader, schema), child_readers(std::move(child_readers_p)) {
  for (auto& child : child_readers) {
    if (child) {
      child->SetParent(*this);
    }
  }
}

void GroupColumnReader::InitializeRead(idx_t row_group_idx_p,
                                       idx_t row_group_num_rows,
                                       const ArenaSpan<ColumnChunk>& columns,
                                       ThriftFileTransport& transport_p) {
  for (auto& child : child_readers) {
    if (child) {
      child->InitializeRead(row_group_idx_p, row_group_num_rows, columns,
                            transport_p);
    }
  }
}

void GroupColumnReader::Skip(idx_t num_values) {
  for (auto& child : child_readers) {
    if (child) {
      child->Skip(num_values);
    }
  }
}

void GroupColumnReader::RegisterPrefetch(ThriftFileTransport& transport,
                                         bool allow_merge) {
  for (auto& child : child_readers) {
    if (child) {
      child->RegisterPrefetch(transport, allow_merge);
    }
  }
}

void GroupColumnReader::GatherColumnChunks(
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

idx_t GroupColumnReader::GroupRowsAvailable() {
  optional_ptr<ColumnReader> any;
  for (auto& child : child_readers) {
    if (!child) {
      continue;
    }
    if (TypeHasExactRowCount(child->Type())) {
      return child->GroupRowsAvailable();
    }
    if (!any) {
      any = child.get();
    }
  }
  if (!any) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("No projected columns in a Parquet group"));
  }
  return any->GroupRowsAvailable();
}

}  // namespace duckdb

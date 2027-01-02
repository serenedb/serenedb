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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/arrow/storage.hpp"

namespace duckdb {

//! Arrow holds a VARIANT as `arrow.parquet.variant`, a
//! struct<metadata: binary, value: binary> with the encoding of Parquet. Values
//! are converted without the binder, since that can happen without a valid
//! transaction.
struct ArrowVariant {
  static child_list_t<LogicalType> StorageFields();
  static LogicalType StorageType() {
    return LogicalType::STRUCT(StorageFields());
  }
  //! Checks the struct that a field has, whose parts can be in any order
  static ArrowStorage StorageOf(const LogicalType& fields);

  static void ToStorage(const Vector& source, idx_t count, Vector& storage);
  static void FromStorage(Vector& storage, ArrowStorage order, idx_t count,
                          Vector& result);
};

}  // namespace duckdb

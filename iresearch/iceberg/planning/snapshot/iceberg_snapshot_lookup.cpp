////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_lookup.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {

IcebergSnapshotLookup IcebergSnapshotLookup::FromTimestamp(
  timestamp_ms_t snapshot_timestamp) {
  //! Throw if the timestamp is in the future.
  auto now = Value::TIMESTAMP(Timestamp::GetCurrentTimestamp())
               .DefaultCastAs(LogicalType::TIMESTAMP_MS)
               .GetValue<timestamp_ms_t>();
  if (snapshot_timestamp > now) {
    throw InvalidInputException(
      "Can not time travel to '%s', it lies in the future (the current "
      "timestamp is '%s')",
      Value::TIMESTAMPMS(snapshot_timestamp).ToString(),
      Value::TIMESTAMPMS(now).ToString());
  }
  return IcebergSnapshotLookup(SnapshotFromTimestamp(snapshot_timestamp));
}

IcebergSnapshotLookup IcebergSnapshotLookup::FromAtClause(
  const BoundAtClause* at) {
  if (!at) {
    return FromLatest();
  }

  auto& unit = at->Unit();
  auto& value = at->GetValue();

  if (value.IsNull()) {
    throw InvalidInputException(
      "NULL values can not be used as the 'unit' of a time travel clause");
  }
  if (unit == "VERSION") {
    return FromSnapshotId(
      value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>());
  } else if (unit == "TIMESTAMP") {
    return FromTimestamp(value.DefaultCastAs(LogicalType::TIMESTAMP_MS)
                           .GetValue<timestamp_ms_t>());
  } else {
    throw InvalidInputException(
      "Unit '%s' for time travel is not valid, supported options are 'VERSION' "
      "and 'TIMESTAMP'",
      unit.GetIdentifierName());
  }
}

}  // namespace duckdb

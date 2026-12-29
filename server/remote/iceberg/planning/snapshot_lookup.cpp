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

#include "server/remote/iceberg/planning/snapshot_lookup.hpp"

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

IcebergSnapshotLookup IcebergSnapshotLookup::FromTimestamp(
  timestamp_ms_t snapshot_timestamp) {
  //! Throw if the timestamp is in the future.
  auto now = Value::TIMESTAMP(Timestamp::GetCurrentTimestamp())
               .DefaultCastAs(LogicalType::TIMESTAMP_MS)
               .GetValue<timestamp_ms_t>();
  if (snapshot_timestamp > now) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Can not time travel to '",
              Value::TIMESTAMPMS(snapshot_timestamp).ToString(),
              "', it lies in the future (the current timestamp is '",
              Value::TIMESTAMPMS(now).ToString(), "')"));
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "NULL values can not be used as the 'unit' of a time travel clause"));
  }
  if (unit == "VERSION") {
    return FromSnapshotId(
      value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>());
  } else if (unit == "TIMESTAMP") {
    return FromTimestamp(value.DefaultCastAs(LogicalType::TIMESTAMP_MS)
                           .GetValue<timestamp_ms_t>());
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Unit '", unit.GetIdentifierName(),
                            "' for time travel is not valid, supported options "
                            "are 'VERSION' and 'TIMESTAMP'"));
  }
}

}  // namespace duckdb

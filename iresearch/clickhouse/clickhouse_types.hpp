//===----------------------------------------------------------------------===//
//                         DuckDB
//
// clickhouse_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"

#include <clickhouse/columns/column.h>
#include <clickhouse/types/types.h>

#include <string>
#include <string_view>

namespace duckdb {
LogicalType ClickHouseTypeStringToLogicalType(const string &type_str);

struct ClickHouseColumnType {
	LogicalType type;
	bool stringified;
};

ClickHouseColumnType ClickHouseColumnTypeToLogicalType(const string &type_str, bool binary_as_blob);

void ClickHouseColumnToVector(const clickhouse::Column &col, Vector &out, idx_t src_offset, idx_t count,
                              idx_t dst_offset = 0);

//! Quote a ClickHouse identifier with backticks, backslash-escaping any embedded backtick or
//! backslash (the shared renderer's BACKSLASH style). Behaviour is identical to raw `name`
//! wrapping for normal names. Used wherever a column/table/PK name is interpolated into SQL.
string ClickHouseQuoteIdentifier(std::string_view name);

//! A fully-quoted ClickHouse string literal: single quotes, backslash-escaped
//! (delegates to the shared dbconnector QueryWriter). For value literals.
string ClickHouseStringLiteral(std::string_view value);

//! Render a scalar DuckDB Value as an EXACT ClickHouse SQL literal: NULL -> NULL;
//! HUGEINT/UHUGEINT/DECIMAL via to*() casts (ClickHouse parses their bare literals as
//! Float64, losing precision); other scalar types as a quoted string ClickHouse casts
//! to the target type. Shared by filter pushdown, UPDATE assignments and DEFAULT
//! rendering so their exactness rules cannot drift apart. Throws
//! NotImplementedException for nested types.
string ClickHouseValueLiteral(const Value &value);

//! Reverse type map: a DuckDB LogicalType rendered as a ClickHouse column type for DDL
//! (CREATE TABLE / CREATE TABLE AS). When `nullable` is set the result is wrapped in
//! Nullable(...). Throws NotImplementedException for types with no ClickHouse equivalent.
string LogicalTypeToClickHouseType(const LogicalType &type, bool nullable);

//! Build a ClickHouse column of the given (server-declared) type string and append the
//! first `count` rows of `vec` (which must already be flattened and carry the matching
//! DuckDB type). Used by the INSERT sink to turn a DataChunk into a clickhouse::Block.
clickhouse::ColumnRef ClickHouseColumnFromVector(const string &ch_type, Vector &vec, idx_t count);

//! True when pushing a COMPARISON on a column of this type to ClickHouse can return a
//! different row set than DuckDB's own evaluation, so the filter must stay local:
//! FLOAT/DOUBLE (NaN semantics + Float32 literal round-trip), DATE (Date32 saturation /
//! ±infinity abort), TIMESTAMP*/TIME* (server-timezone literal parsing), UUID (internal
//! vs canonical order), and -- via `ch_type` -- Enum (ordinal vs label, unknown-label
//! abort) and IPv4/IPv6 (address vs text). `ch_type` is the server-declared type string.
bool ClickHouseComparisonUnsafe(const LogicalType &duckdb_type, std::string_view ch_type);

} // namespace duckdb

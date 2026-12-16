#pragma once

#include "iresearch/common/constants.hpp"
#include <string>
#include "iresearch/iceberg/core/metadata/schema/iceberg_column_definition.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct DuckLakeUtils {
	static irs::containers::NodeHashMap<LogicalTypeId, std::string> &GetDuckLakeTypeMap() {
		static irs::containers::NodeHashMap<LogicalTypeId, std::string> type_map {{LogicalTypeId::BOOLEAN, "boolean"},
		                                                      {LogicalTypeId::TINYINT, "int8"},
		                                                      {LogicalTypeId::SMALLINT, "int16"},
		                                                      {LogicalTypeId::INTEGER, "int32"},
		                                                      {LogicalTypeId::BIGINT, "int64"},
		                                                      {LogicalTypeId::HUGEINT, "int128"},
		                                                      {LogicalTypeId::UTINYINT, "uint8"},
		                                                      {LogicalTypeId::USMALLINT, "uint16"},
		                                                      {LogicalTypeId::UINTEGER, "uint32"},
		                                                      {LogicalTypeId::UBIGINT, "uint64"},
		                                                      {LogicalTypeId::UHUGEINT, "uint128"},
		                                                      {LogicalTypeId::FLOAT, "float32"},
		                                                      {LogicalTypeId::DOUBLE, "float64"},
		                                                      {LogicalTypeId::DECIMAL, "decimal"},
		                                                      {LogicalTypeId::TIME, "time"},
		                                                      {LogicalTypeId::DATE, "date"},
		                                                      {LogicalTypeId::TIMESTAMP, "timestamp"},
		                                                      {LogicalTypeId::TIMESTAMP, "timestamp_us"},
		                                                      {LogicalTypeId::TIMESTAMP_MS, "timestamp_ms"},
		                                                      {LogicalTypeId::TIMESTAMP_NS, "timestamp_ns"},
		                                                      {LogicalTypeId::TIMESTAMP_SEC, "timestamp_s"},
		                                                      {LogicalTypeId::TIMESTAMP_TZ, "timestamptz"},
		                                                      {LogicalTypeId::TIME_TZ, "timetz"},
		                                                      {LogicalTypeId::INTERVAL, "interval"},
		                                                      {LogicalTypeId::VARCHAR, "varchar"},
		                                                      {LogicalTypeId::BLOB, "blob"},
		                                                      {LogicalTypeId::UUID, "uuid"}};
		return type_map;
	}

	static std::pair<int64_t, std::string> GetSnapshots(timestamp_t begin, bool has_end, timestamp_t end,
	                                          const std::map<timestamp_t, DuckLakeSnapshot> &snapshots) {
		auto &begin_snapshot = snapshots.at(begin);

		std::string end_snapshot;
		if (has_end) {
			auto &snapshot = snapshots.at(end);
			end_snapshot = absl::StrCat(snapshot.snapshot_id.GetIndex());
		} else {
			end_snapshot = "NULL";
		}
		return std::make_pair<int64_t, std::string>(begin_snapshot.snapshot_id.GetIndex(), std::move(end_snapshot));
	}

	static LogicalType FromStringBaseType(const std::string &type_string) {
		auto &type_map = GetDuckLakeTypeMap();

		if (absl::StartsWith(type_string, "decimal")) {
			return IcebergColumnDefinition::ParseDecimalType(type_string);
		}

		for (auto it : type_map) {
			if (it.second == type_string) {
				return it.first;
			}
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't convert type string (", type_string, ") to DuckLake type"));
	}

	static std::string ToStringBaseType(const LogicalType &type) {
		auto &type_map = GetDuckLakeTypeMap();

		auto it = type_map.find(type.id());
		if (it == type_map.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Failed to convert SereneDB type to DuckLake - unsupported type ", type.ToString()));
		}
		return it->second;
	}

	static std::string ToDuckLakeColumnType(const LogicalType &type) {
		if (type.HasAlias()) {
			if (type.IsJSONType()) {
				return "json";
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Unsupported user-defined type"));
		}
		switch (type.id()) {
		case LogicalTypeId::STRUCT:
			return "struct";
		case LogicalTypeId::LIST:
			return "list";
		case LogicalTypeId::MAP:
			return "map";
		case LogicalTypeId::DECIMAL:
			return absl::StrCat("decimal(", DecimalType::GetWidth(type), ",", DecimalType::GetScale(type), ")");
		case LogicalTypeId::VARCHAR:
			if (!StringType::GetCollation(type).empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("Collations are not supported in DuckLake storage"));
			}
			return ToStringBaseType(type);
		default:
			return ToStringBaseType(type);
		}
	}
};

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb

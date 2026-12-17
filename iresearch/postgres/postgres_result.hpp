//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_result.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <fast_float/fast_float.h>

#include <string_view>

#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {

class PostgresResult {
public:
	irs::pg::Result result;

public:
	std::string GetString(idx_t row, idx_t col) {
		return std::string(GetValueInternal(row, col));
	}
	string_t GetStringRef(idx_t row, idx_t col) {
		auto value = GetValueInternal(row, col);
		return string_t(value.data(), static_cast<uint32_t>(value.size()));
	}

	int64_t GetInt64(idx_t row, idx_t col) {
		return ParseInt64(GetValueInternal(row, col));
	}
	bool GetBool(idx_t row, idx_t col) {
		return GetValueInternal(row, col) == "t";
	}
	bool IsNull(idx_t row, idx_t col) {
		return result.IsNull(row, col);
	}
	idx_t Count() {
		return result.Rows();
	}
	idx_t ColumnCount() {
		return result.Columns();
	}
	int64_t AffectedRows() {
		return result.AffectedRows();
	}

private:
	static int64_t ParseInt64(std::string_view text) {
		int64_t value = 0;
		fast_float::from_chars(text.data(), text.data() + text.size(), value);
		return value;
	}

	std::string_view GetValueInternal(idx_t row, idx_t col) {
		if (row >= result.Rows() || col >= result.Columns()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Postgres scanner - failed to fetch value for row ", row, " col ", col));
		}
		return result.Value(row, col);
	}
};

} // namespace duckdb

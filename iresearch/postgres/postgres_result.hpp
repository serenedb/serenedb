//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_result.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/postgres_utils.hpp"

#include <absl/strings/numbers.h>

namespace duckdb {

class PostgresResult {
public:
	irs::pg::Result result;

public:
	string GetString(idx_t row, idx_t col) {
		return string(GetValueInternal(row, col));
	}
	string_t GetStringRef(idx_t row, idx_t col) {
		auto value = GetValueInternal(row, col);
		return string_t(value.data(), static_cast<uint32_t>(value.size()));
	}

	int32_t GetInt32(idx_t row, idx_t col) {
		return ParseInteger<int32_t>(GetValueInternal(row, col));
	}
	int64_t GetInt64(idx_t row, idx_t col) {
		return ParseInteger<int64_t>(GetValueInternal(row, col));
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
	template <typename T>
	static T ParseInteger(std::string_view text) {
		T value = 0;
		return absl::SimpleAtoi(text, &value) ? value : 0;
	}

	std::string_view GetValueInternal(idx_t row, idx_t col) {
		if (row >= result.Rows() || col >= result.Columns()) {
			throw InternalException("Postgres scanner - failed to fetch value for row %llu col %llu", row, col);
		}
		return result.Value(row, col);
	}
};

} // namespace duckdb

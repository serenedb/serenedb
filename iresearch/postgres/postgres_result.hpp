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
	PostgresResult(PGresult *res_p) : res(res_p) {
	}
	~PostgresResult() {
		if (res) {
			PQclear(res);
		}
	}
	PGresult *res = nullptr;

public:
	string GetString(idx_t row, idx_t col) {
		D_ASSERT(res);
		return string(GetValueInternal(row, col));
	}
	string_t GetStringRef(idx_t row, idx_t col) {
		return string_t(GetValueInternal(row, col), PQgetlength(res, row, col));
	}

	int32_t GetInt32(idx_t row, idx_t col) {
		return ParseInteger<int32_t>(GetValueInternal(row, col));
	}
	int64_t GetInt64(idx_t row, idx_t col) {
		return ParseInteger<int64_t>(GetValueInternal(row, col));
	}
	bool GetBool(idx_t row, idx_t col) {
		return strcmp(GetValueInternal(row, col), "t") == 0;
	}
	bool IsNull(idx_t row, idx_t col) {
		return PQgetisnull(res, row, col);
	}
	idx_t Count() {
		D_ASSERT(res);
		return PQntuples(res);
	}
	idx_t ColumnCount() {
		D_ASSERT(res);
		return PQnfields(res);
	}
	int64_t AffectedRows() {
		char *affected = PQcmdTuples(res);
		if (!affected || strlen(affected) == 0) {
			return -1;
		}
		return ParseInteger<int64_t>(affected);
	}

private:
	template <typename T>
	static T ParseInteger(std::string_view text) {
		T result = 0;
		fast_float::from_chars(text.data(), text.data() + text.size(), result);
		return result;
	}

	char *GetValueInternal(idx_t row, idx_t col) {
		auto val = PQgetvalue(res, row, col);
		if (!val) {
			throw InternalException("Postgres scanner - failed to fetch value for row %llu col %llu", row, col);
		}
		return val;
	}
};

} // namespace duckdb

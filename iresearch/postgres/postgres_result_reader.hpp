//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_result_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/postgres/postgres_conversion.hpp"
#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {
class PostgresConnection;
struct PostgresBindData;

enum class PostgresReadResult { FINISHED, HAVE_MORE_TUPLES };

struct PostgresResultReader {
	explicit PostgresResultReader(PostgresConnection &con_p, const std::vector<column_t> &column_ids,
	                              const PostgresBindData &bind_data)
	    : con(con_p), column_ids(column_ids), bind_data(bind_data) {
	}
	virtual ~PostgresResultReader() = default;

	PostgresConnection &GetConn() {
		return con;
	}

public:
	virtual void BeginCopy(ClientContext &context, const std::string &sql) = 0;
	virtual PostgresReadResult Read(DataChunk &result) = 0;

protected:
	PostgresConnection &con;
	const std::vector<column_t> &column_ids;
	const PostgresBindData &bind_data;
};

} // namespace duckdb

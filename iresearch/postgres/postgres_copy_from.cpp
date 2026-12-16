#include "iresearch/postgres/postgres_connection.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/postgres_binary_reader.hpp"

namespace duckdb {

void PostgresConnection::BeginCopyFrom(ClientContext &context, const std::string &query, ExecStatusType expected_result) {
	PostgresResult pg_res(PQExecute(context, query.c_str()));
	auto result = pg_res.res;
	if (!result || PQresultStatus(result) != expected_result) {
		auto error = result ? PQresultErrorMessage(result) : PQerrorMessage(GetConn());
		THROW_SQL_ERROR(ERR_CODE(PostgresUtils::RemoteSqlState(result)),
		                ERR_MSG("Failed to prepare COPY \"", query, "\": ", error));
	}
}

} // namespace duckdb

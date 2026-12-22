#include "server/remote/postgres/connection.hpp"

#include <absl/strings/str_cat.h>

#include "server/session/client_context.hpp"
#include "server/remote/postgres/binary_reader.hpp"

namespace duckdb {

void PostgresConnection::BeginCopyFrom(ClientContext &context, const std::string &query) {
	auto start = std::chrono::steady_clock::now();
	const bool ok = GetConn().StartCopyOut(query);
	LogQuery(context, query, start);
	if (!ok) {
		throw std::runtime_error(absl::StrCat("Failed to prepare COPY \"", query, "\": ", GetConn().ErrorText()));
	}
}

} // namespace duckdb

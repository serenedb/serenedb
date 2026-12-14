#include "iresearch/postgres/postgres_connection.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/postgres/postgres_binary_reader.hpp"

namespace duckdb {

void PostgresConnection::BeginCopyFrom(ClientContext &context, const std::string &query) {
	TaskScheduler::BlockingScope blocking;
	auto start = std::chrono::steady_clock::now();
	const bool ok = GetConn().StartCopyOut(query);
	LogQuery(context, query, start);
	if (!ok) {
		throw std::runtime_error(absl::StrCat("Failed to prepare COPY \"", query, "\": ", GetConn().ErrorText()));
	}
}

} // namespace duckdb

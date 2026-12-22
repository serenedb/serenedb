#include "server/database/attached_database.hpp"
#include "iresearch/io/files/logger.hpp"
#include "server/database/logging/log_type.hpp"
#include "iresearch/io/files/opener.hpp"
#include "server/session/client_context.hpp"
#include "server/database/database.hpp"
#include "server/execution/operator.hpp"
#include "server/remote/postgres/logging.hpp"

namespace duckdb {

constexpr LogLevel PostgresQueryLogType::LEVEL;

//===--------------------------------------------------------------------===//
// PostgresQueryLogType
//===--------------------------------------------------------------------===//
std::string PostgresQueryLogType::ConstructLogMessage(const std::string &str, int64_t duration) {
	child_list_t<Value> child_list = {
	    {"query", str},
	    {"duration_ms", duration},
	};

	return Value::STRUCT(std::move(child_list)).ToString();
}

LogicalType PostgresQueryLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"query", LogicalType::VARCHAR},
	    {"duration_ms", LogicalType::BIGINT},
	};
	return LogicalType::STRUCT(child_list);
}

} // namespace duckdb

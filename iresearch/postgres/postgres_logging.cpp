#include "iresearch/main/attached_database.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/common/http_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/postgres/postgres_logging.hpp"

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

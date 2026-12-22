
#pragma once

#include "iresearch/utils/log/logging.hpp"
#include "server/database/logging/log_type.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

class PostgresQueryLogType : public LogType {
public:
	static constexpr const char *NAME = "PostgresQueryLog";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	PostgresQueryLogType() : LogType(NAME, LEVEL, GetLogType()) {};

	static std::string ConstructLogMessage(const std::string &str, int64_t duration);
	static LogicalType GetLogType();
};

} // namespace duckdb

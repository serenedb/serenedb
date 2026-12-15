#pragma once

#include "iresearch/logging/logging.hpp"
#include "iresearch/logging/log_type.hpp"

namespace duckdb {

class ClickHouseQueryLogType : public LogType {
public:
	static constexpr const char *NAME = "ClickHouseQueryLog";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	ClickHouseQueryLogType() : LogType(NAME, LEVEL, GetLogType()) {};

	static std::string ConstructLogMessage(const std::string &query, int64_t duration);
	static LogicalType GetLogType();
};

} // namespace duckdb

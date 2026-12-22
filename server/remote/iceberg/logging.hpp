#pragma once

#include "iresearch/utils/log/logging.hpp"
#include "server/database/logging/log_type.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

struct IcebergLogType : public LogType {
	static constexpr const char *NAME = "Iceberg";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	//! Construct the log type
	IcebergLogType();

	static LogicalType GetLogType() {
		return LogicalType::VARCHAR;
	}

	template <typename... ARGS>
	static std::string ConstructLogMessage(std::string_view str, const ARGS &...params) {
		return StringUtil::Format(str, params...);
	}
};

} // namespace duckdb

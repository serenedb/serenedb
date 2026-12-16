#include "iresearch/common/open_file_info.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

template <>
bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, bool &result) const {
	auto entry = options.find(name);
	if (entry == options.end()) {
		return false;
	}
	auto &value = entry->second;
	std::string error_message;
	auto bool_value = value.DefaultTryCastAs(LogicalType::BOOLEAN, &error_message);
	if (!bool_value || bool_value->IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Invalid value for file option \"", name, "\" - expected a BOOLEAN, but \"",
		                        value.ToString(), "\" was provided"));
	}
	result = BooleanValue::Get(*bool_value);
	return true;
}

template <>
bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, std::string &result) const {
	auto entry = options.find(name);
	if (entry == options.end()) {
		return false;
	}
	auto &value = entry->second;
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Invalid value for file option \"", name, "\" - expected a VARCHAR, but \"",
		                        value.ToString(), "\" was provided"));
	}
	// VARCHAR and BLOB are read back as-is - casting a BLOB to VARCHAR would escape the bytes it holds
	if (value.type().InternalType() == PhysicalType::VARCHAR) {
		result = StringValue::Get(value);
		return true;
	}
	result = value.ToString();
	return true;
}

template <>
bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, idx_t &result) const {
	auto entry = options.find(name);
	if (entry == options.end()) {
		return false;
	}
	auto &value = entry->second;
	std::string error_message;
	auto ubigint_value = value.DefaultTryCastAs(LogicalType::UBIGINT, &error_message);
	if (!ubigint_value || ubigint_value->IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Invalid value for file option \"", name, "\" - expected a UBIGINT, but \"",
		                        value.ToString(), "\" was provided"));
	}
	result = UBigIntValue::Get(*ubigint_value);
	return true;
}

template <>
bool ExtendedOpenFileInfo::TryGetOption(const std::string &name, timestamp_t &result) const {
	auto entry = options.find(name);
	if (entry == options.end()) {
		return false;
	}
	auto &value = entry->second;
	std::string error_message;
	auto timestamp_value = value.DefaultTryCastAs(LogicalType::TIMESTAMP, &error_message);
	if (!timestamp_value || timestamp_value->IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Invalid value for file option \"", name, "\" - expected a TIMESTAMP, but \"",
		                        value.ToString(), "\" was provided"));
	}
	result = TimestampValue::Get(*timestamp_value);
	return true;
}

} // namespace duckdb

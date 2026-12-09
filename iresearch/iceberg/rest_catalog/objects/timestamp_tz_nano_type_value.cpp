
#include "iresearch/iceberg/rest_catalog/objects/timestamp_tz_nano_type_value.hpp"

#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/json_utils.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"

namespace duckdb {
namespace rest_api_objects {

TimestampTzNanoTypeValue::TimestampTzNanoTypeValue() {
}

TimestampTzNanoTypeValue TimestampTzNanoTypeValue::FromJSON(JSONValue obj) {
	TimestampTzNanoTypeValue res;
	auto error = res.TryFromJSON(obj);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return res;
}

TimestampTzNanoTypeValue TimestampTzNanoTypeValue::Copy() const {
	TimestampTzNanoTypeValue res;
	res.value = value;
	return res;
}

string TimestampTzNanoTypeValue::TryFromJSON(JSONValue obj) {
	string error;
	if (json_utils::IsString(obj)) {
		value = json_utils::GetString(obj);
	} else {
		return StringUtil::Format("TimestampTzNanoTypeValue property 'value' is not of type 'string', found %s instead",
		                          json_utils::GetTypeDescription(obj).c_str());
	}
	return "";
}

JSONMutableValue TimestampTzNanoTypeValue::ToJSON(JSONWriter &writer) const {
	auto result = writer.CreateString(value);
	return result;
}

} // namespace rest_api_objects
} // namespace duckdb

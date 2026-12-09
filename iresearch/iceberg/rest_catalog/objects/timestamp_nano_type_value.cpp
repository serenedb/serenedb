
#include "iresearch/iceberg/rest_catalog/objects/timestamp_nano_type_value.hpp"

#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/json_utils.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"

namespace duckdb {
namespace rest_api_objects {

TimestampNanoTypeValue::TimestampNanoTypeValue() {
}

TimestampNanoTypeValue TimestampNanoTypeValue::FromJSON(JSONValue obj) {
	TimestampNanoTypeValue res;
	auto error = res.TryFromJSON(obj);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return res;
}

TimestampNanoTypeValue TimestampNanoTypeValue::Copy() const {
	TimestampNanoTypeValue res;
	res.value = value;
	return res;
}

string TimestampNanoTypeValue::TryFromJSON(JSONValue obj) {
	string error;
	if (json_utils::IsString(obj)) {
		value = json_utils::GetString(obj);
	} else {
		return StringUtil::Format("TimestampNanoTypeValue property 'value' is not of type 'string', found %s instead",
		                          json_utils::GetTypeDescription(obj).c_str());
	}
	return "";
}

JSONMutableValue TimestampNanoTypeValue::ToJSON(JSONWriter &writer) const {
	auto result = writer.CreateString(value);
	return result;
}

} // namespace rest_api_objects
} // namespace duckdb

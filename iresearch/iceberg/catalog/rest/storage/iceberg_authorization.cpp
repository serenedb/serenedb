
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

#include "iresearch/common/types/value.hpp"

#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"
#include "iresearch/iceberg/catalog/rest/storage/authorization/oauth2.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

IcebergAuthorizationType IcebergAuthorization::TypeFromString(const std::string &type) {
	static const case_insensitive_map_t<IcebergAuthorizationType> mapping {{"oauth2", IcebergAuthorizationType::OAUTH2},
	                                                                       {"sigv4", IcebergAuthorizationType::SIGV4},
	                                                                       {"none", IcebergAuthorizationType::NONE}};

	if (const auto it = mapping.find(type); it != mapping.end()) {
		return it->second;
	}

	std::set<std::string_view> accepted_options;
	for (const auto &it : mapping) {
		accepted_options.insert(it.first);
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("'authorization_type' '", type,
	                        "' is not supported, valid options are: ", absl::StrJoin(accepted_options, ", ")));
}

void IcebergAuthorization::ParseExtraHttpHeaders(const Value &headers_value,
                                                 irs::containers::NodeHashMap<std::string, std::string> &out_headers) {
	if (headers_value.IsNull() || headers_value.type().id() != LogicalTypeId::MAP) {
		return;
	}

	// MAP is internally a LIST<STRUCT(key, value)>
	// Each entry in the list is a STRUCT with exactly two fields: key and value
	auto &map_entries = MapValue::GetChildren(headers_value);

	for (const auto &entry : map_entries) {
		if (entry.type().id() != LogicalTypeId::STRUCT) {
			continue;
		}

		auto &struct_children = StructValue::GetChildren(entry);
		if (struct_children.size() != 2) {
			continue;
		}

		// struct_children[0] = key, struct_children[1] = value
		out_headers[struct_children[0].ToString()] = struct_children[1].ToString();
	}
}

} // namespace duckdb

#include "iresearch/parser/parsed_data/external_resource_options.hpp"

#include "iresearch/parser/parsed_data/parse_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

std::unique_ptr<ExternalResourceOptions> ExternalResourceOptions::Copy() const {
	auto result = std::make_unique<ExternalResourceOptions>();
	for (auto &entry : parsed_params) {
		result->parsed_params[entry.first] = entry.second->Copy();
	}
	result->provider = provider;
	result->params = params;
	result->reference_name = reference_name;
	return result;
}

std::string ExternalResourceOptions::ToString() const {
	// Reference form: a bare identifier naming an already-registered resource.
	if (!reference_name.empty()) {
		return absl::StrCat("EXTERNAL RESOURCE ", SQLIdentifier::ToString(reference_name));
	}
	// Create form: NEW TEMPORARY EXTERNAL RESOURCE '<type>' [(create opts)].
	return absl::StrCat("NEW TEMPORARY EXTERNAL RESOURCE ", SQLString::ToString(provider),
	                    RenderOptionList(parsed_params, params));
}

void ExternalResourceOptions::Serialize(Serializer &serializer) const {
	serializer.WritePropertyWithDefault<std::string>(101, "provider", provider);
	serializer.WritePropertyWithDefault<irs::containers::NodeHashMap<std::string, Value>>(102, "params", params);
	serializer.WritePropertyWithDefault<std::string>(103, "reference_name", reference_name);
}

std::unique_ptr<ExternalResourceOptions> ExternalResourceOptions::Deserialize(Deserializer &deserializer) {
	auto result = std::make_unique<ExternalResourceOptions>();
	deserializer.ReadPropertyWithDefault<std::string>(101, "provider", result->provider);
	deserializer.ReadPropertyWithDefault<irs::containers::NodeHashMap<std::string, Value>>(102, "params", result->params);
	deserializer.ReadPropertyWithDefault<std::string>(103, "reference_name", result->reference_name);
	return result;
}

} // namespace duckdb

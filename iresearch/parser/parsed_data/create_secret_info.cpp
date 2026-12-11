#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

CreateSecretInfo::CreateSecretInfo(OnCreateConflict on_conflict_p, SecretPersistType persist_type)
    : CreateInfo(CatalogType::SECRET_ENTRY), persist_type(persist_type), options() {
	on_conflict = on_conflict_p;
}

CreateSecretInfo::~CreateSecretInfo() {
}

unique_ptr<CreateInfo> CreateSecretInfo::Copy() const {
	auto result = make_uniq<CreateSecretInfo>(on_conflict, persist_type);

	result->storage_type = storage_type;
	result->SetSecretName(GetSecretName());

	if (type) {
		result->type = type->Copy();
	}
	if (provider) {
		result->provider = provider->Copy();
	}
	if (scope) {
		result->scope = scope->Copy();
	}

	for (const auto &option : options) {
		result->options.insert(make_pair(option.first, option.second->Copy()));
	}

	return std::move(result);
}

string CreateSecretInfo::ToString() const {
	auto result = GetCreatePrefix(persist_type == SecretPersistType::PERSISTENT ? "PERSISTENT SECRET" : "SECRET");
	if (!GetSecretName().empty()) {
		absl::StrAppend(&result, " ", SQLIdentifier::ToString(GetSecretName()));
	}
	if (!storage_type.empty()) {
		absl::StrAppend(&result, " IN", SQLIdentifier::ToString(storage_type));
	}
	result += "(";
	std::string_view separator;
	if (provider) {
		absl::StrAppend(&result, "PROVIDER ", provider->ToString());
		separator = ", ";
	}
	if (type) {
		absl::StrAppend(&result, separator, "TYPE ", type->ToString());
		separator = ", ";
	}
	if (scope) {
		absl::StrAppend(&result, separator, "SCOPE ", scope->ToString());
		separator = ", ";
	}
	for (auto &opt : options) {
		absl::StrAppend(&result, separator, opt.first, " ", opt.second->ToString());
		separator = ", ";
	}
	result += ")";
	return result;
}

} // namespace duckdb

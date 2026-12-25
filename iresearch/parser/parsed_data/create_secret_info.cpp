#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

CreateSecretInfo::CreateSecretInfo(OnCreateConflict on_conflict_p, SecretPersistType persist_type)
    : CreateInfo(CatalogType::SECRET_ENTRY), persist_type(persist_type), options() {
	on_conflict = on_conflict_p;
}

CreateSecretInfo::~CreateSecretInfo() = default;

std::unique_ptr<CreateInfo> CreateSecretInfo::Copy() const {
	auto result = std::make_unique<CreateSecretInfo>(on_conflict, persist_type);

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
		result->options.insert(std::make_pair(option.first, option.second->Copy()));
	}

	return std::move(result);
}

std::string CreateSecretInfo::ToString() const {
	auto options_sql = absl::StrJoin(options, ", ", [](std::string *out, const auto &opt) {
		absl::StrAppend(out, opt.first, " ", opt.second->ToString());
	});
	auto &name = GetSecretName();
	auto result = GetCreatePrefix(persist_type == SecretPersistType::PERSISTENT ? "PERSISTENT SECRET" : "SECRET");
	absl::StrAppend(&result, name.empty() ? "" : " ", name.empty() ? std::string() : SQLIdentifier::ToString(name),
	                storage_type.empty() ? "" : " IN",
	                storage_type.empty() ? std::string() : SQLIdentifier::ToString(storage_type), "(",
	                provider ? "PROVIDER " : "", provider ? provider->ToString() : std::string(),
	                type && provider ? ", " : "", type ? "TYPE " : "", type ? type->ToString() : std::string(),
	                scope && (provider || type) ? ", " : "", scope ? "SCOPE " : "",
	                scope ? scope->ToString() : std::string(), !options.empty() && (provider || type || scope) ? ", " : "",
	                options_sql, ")");
	return result;
}

} // namespace duckdb

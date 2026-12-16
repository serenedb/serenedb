#include "iresearch/main/external_resource_type_registry.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

ExternalResourceTypeRegistry &ExternalResourceTypeRegistry::Get(DatabaseInstance &db) {
	return db.GetExternalResourceTypeRegistry();
}

ExternalResourceTypeRegistry &ExternalResourceTypeRegistry::Get(ClientContext &context) {
	return ExternalResourceTypeRegistry::Get(*context.db);
}

//! The callbacks are stored as names and only resolved when the resource type is invoked, so reject an unusable
//! name here - the registry is append-only, and a bad entry would squat its name until restart.
static void ValidateFunctionName(const ExternalResourceType &type, const std::string &key, const std::string &value) {
	QualifiedName qname;
	try {
		qname = QualifiedName::Parse(value);
	} catch (const irs::SqlException &ex) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
		                ERR_MSG("external resource type \"", type.name, "\": '", key,
		                        "' is not a valid function name: ", ex.Message()));
	}
	if (qname.Name().empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
		                ERR_MSG("external resource type \"", type.name, "\": '", key,
		                        "' is not a valid function name: \"", value, "\""));
	}
	for (auto &component : qname.Path()) {
		if (component.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
			                ERR_MSG("external resource type \"", type.name, "\": '", key,
			                        "' has an empty catalog or schema component: \"", value, "\""));
		}
	}
}

//! Invariants of a registry entry, enforced for every caller (SQL and extensions alike).
static void ValidateType(const ExternalResourceType &type) {
	if (type.name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("an external resource type must have a name"));
	}
	if (type.kind.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("external resource type \"", type.name, "\": 'kind' is required"));
	}
	if (type.create_function.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("external resource type \"", type.name, "\": 'create_function' is required"));
	}
	// The optional callbacks are only validated when set - leaving one out is how a type opts out of it.
	ValidateFunctionName(type, "create_function", type.create_function);
	if (!type.status_function.empty()) {
		ValidateFunctionName(type, "status_function", type.status_function);
	}
	if (!type.destroy_function.empty()) {
		ValidateFunctionName(type, "destroy_function", type.destroy_function);
	}
	if (!type.resolve_function.empty()) {
		ValidateFunctionName(type, "resolve_function", type.resolve_function);
	}
	if (!type.list_function.empty()) {
		ValidateFunctionName(type, "list_function", type.list_function);
	}
}

void ExternalResourceTypeRegistry::Add(ExternalResourceType type) {
	ValidateType(type);
	absl::MutexLock guard(lock);
	// First-wins: a name is claimed by its first registration and cannot be redefined.
	for (auto &existing : types) {
		if (existing.name == type.name) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
			                ERR_MSG("external resource type \"", type.name, "\" is already registered"));
		}
	}
	types.push_back(std::move(type));
}

std::vector<ExternalResourceType> ExternalResourceTypeRegistry::List() const {
	absl::MutexLock guard(lock);
	return types;
}

std::unique_ptr<ExternalResourceType> ExternalResourceTypeRegistry::Lookup(const std::string &name) const {
	absl::MutexLock guard(lock);
	// Names are unique (see Add), so there is at most one match.
	for (auto &type : types) {
		if (type.name == name) {
			return std::make_unique<ExternalResourceType>(type);
		}
	}
	return nullptr;
}

} // namespace duckdb

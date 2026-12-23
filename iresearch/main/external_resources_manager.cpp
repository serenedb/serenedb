#include "iresearch/main/external_resources_manager.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/caller_scope.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/utils/log.hpp"

#include <absl/strings/str_cat.h>
#include <optional>

namespace duckdb {

ResourceDeleter::ResourceDeleter(DatabaseInstance &db, std::string deleter_function_p, Value deleter_payload_p,
                                 std::string resource_type_p, std::string resource_name_p)
    : db(db), deleter_function(std::move(deleter_function_p)), deleter_payload(std::move(deleter_payload_p)),
      resource_type(std::move(resource_type_p)), resource_name(std::move(resource_name_p)) {
}

std::string ResourceDeleter::DeleteSQL() const {
	if (deleter_function.empty()) {
		return std::string();
	}
	// Render the (possibly schema-qualified) function name with each component properly quoted, so a
	// name needing quoting is valid SQL and a registry-supplied string cannot inject SQL.
	return absl::StrCat("SELECT * FROM ", QualifiedName::Parse(deleter_function).ToString(), "(",
	                    deleter_payload.ToSQLString(), ")");
}

void ResourceDeleter::Delete(optional_ptr<const ClientContext> caller) {
	auto sql = DeleteSQL();
	if (sql.empty()) {
		return;
	}
	// On a separate internal connection, since the current connection's context lock is held.
	Connection con(db);
	std::optional<CallerScope> caller_scope;
	if (caller) {
		caller_scope.emplace(*con.context, *caller);
	}
	TaskScheduler::InterruptScope interrupts(caller ? caller->GetSchedulerAccount() : nullptr);
	auto result = con.Query(sql);
	DUCKDB_LOG(db, ExternalResourceLogType, resource_type, resource_name, "destroy",
	           result->HasError() ? result->GetError() : std::string_view {},
	           Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::vector<Value>(), std::vector<Value>()));
	if (result->HasError()) {
		if (caller) {
			caller->InterruptCheck();
		}
		// A failed teardown is a leak, so fail loudly and say how to retry it manually.
		throw IOException("external resource teardown failed: %s. The resource was NOT torn down; run `%s;` "
		                  "to retry the teardown",
		                  result->GetError(), sql);
	}
}

void ResourceDeleter::TryDelete() noexcept {
	try {
		Delete();
	} catch (std::exception &ex) {
		SDB_WARN(GENERAL, ErrorData(ex).Message());
	}
}

std::string QualifyTableCallback(ClientContext &context, const std::string &name) {
	EntryLookupInfo table_fn(CatalogType::TABLE_FUNCTION_ENTRY, QualifiedName::Parse(name));
	auto entry = Catalog::GetEntry(context, table_fn, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		EntryLookupInfo table_macro(CatalogType::TABLE_MACRO_ENTRY, QualifiedName::Parse(name));
		entry = Catalog::GetEntry(context, table_macro, OnEntryNotFound::RETURN_NULL);
	}
	if (!entry) {
		return std::string();
	}
	return QualifiedName(entry->ParentCatalog().GetName(), entry->ParentSchemaName(), entry->name).ToString();
}

ExternalResourcesManager &ExternalResourcesManager::Get(DatabaseInstance &db) {
	return db.GetExternalResourcesManager();
}

ExternalResourcesManager &ExternalResourcesManager::Get(ClientContext &context) {
	return ExternalResourcesManager::Get(*context.db);
}

void ExternalResourcesManager::Add(ExternalResource instance) {
	if (instance.name.empty()) {
		throw InvalidInputException("an external resource instance must have a name");
	}
	if (instance.type.empty()) {
		throw InvalidInputException("external resource \"%s\": a type is required", instance.name);
	}
	absl::MutexLock guard(lock);
	for (auto &existing : instances) {
		if (existing.name == instance.name) {
			throw InvalidInputException("external resource \"%s\" is already registered", instance.name);
		}
	}
	instances.push_back(std::move(instance));
}

std::unique_ptr<ExternalResource> ExternalResourcesManager::Remove(const std::string &name) {
	absl::MutexLock guard(lock);
	for (idx_t i = 0; i < instances.size(); i++) {
		if (instances[i].name == name) {
			auto result = std::make_unique<ExternalResource>(std::move(instances[i]));
			instances.erase(instances.begin() + static_cast<int64_t>(i));
			return result;
		}
	}
	return nullptr;
}

std::unique_ptr<ExternalResource> ExternalResourcesManager::Lookup(const std::string &name) const {
	absl::MutexLock guard(lock);
	for (auto &instance : instances) {
		if (instance.name == name) {
			return std::make_unique<ExternalResource>(instance);
		}
	}
	return nullptr;
}

std::vector<ExternalResource> ExternalResourcesManager::List() const {
	absl::MutexLock guard(lock);
	return instances;
}

} // namespace duckdb

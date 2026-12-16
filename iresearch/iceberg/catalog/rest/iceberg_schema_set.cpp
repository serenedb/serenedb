#include "iresearch/iceberg/catalog/rest/iceberg_schema_set.hpp"

#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_request_executor.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

IcebergSchemaSet::IcebergSchemaSet(Catalog &catalog) : catalog(catalog) {
}

optional_ptr<CatalogEntry> IcebergSchemaSet::GetEntry(ClientContext &context, const string &name,
                                                      OnEntryNotFound if_not_found) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);

	if (name.empty()) {
		return nullptr;
	}

	// If the schema was deleted in this transaction, treat it as non-existent
	if (iceberg_transaction.deleted_schemas.count(name)) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA), ERR_MSG("Schema '", name, "' does not exist"));
	}

	// Transaction-local creations take precedence over catalog entries with the same name.
	auto created_schema = iceberg_transaction.created_schemas.find(name);
	if (created_schema != iceberg_transaction.created_schemas.end()) {
		return created_schema->second.get();
	}

	// Return an entry already referenced by this transaction directly.
	auto transaction_entry = iceberg_transaction.schemas.find(name);
	if (transaction_entry != iceberg_transaction.schemas.end()) {
		if (transaction_entry->second->DoesExist()) {
			return transaction_entry->second.get();
		}
		return nullptr;
	}

	bool verify_existence;
	{
		lock_guard<mutex> guard(iceberg_transaction.lock);
		verify_existence = iceberg_transaction.looked_up_entries.insert(name).second;
	}
	auto entry = entries.find(name);
	if (entry != entries.end()) {
		iceberg_transaction.schemas.emplace(name, entry->second);
		if (entry->second->DoesExist()) {
			return entry->second.get();
		}
		return nullptr;
	}
	if (!verify_existence) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
		                ERR_MSG("Iceberg namespace by the name of '", name, "' does not exist"));
	}
	if (entry == entries.end()) {
		CreateSchemaInfo info;
		auto default_schema = ic_catalog.GetDefaultSchema();
		auto lookup_name = Identifier(name);
		if (lookup_name == default_schema) {
			// Verify the default schema does exist
			if (!IRCAPI::VerifySchemaExistence(context, ic_catalog, name)) {
				if (if_not_found == OnEntryNotFound::RETURN_NULL) {
					return nullptr;
				}
				if (lookup_name == default_schema) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
					                ERR_MSG("default namespace '", name,
					                        "' does not exist in this Iceberg catalog - create it, or attach with "
					                        "DEFAULT_SCHEMA '<namespace>'"));
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
				                ERR_MSG("Iceberg namespace by the name of '", name, "' does not exist"));
			}
		}
		info.SetQualifiedName(
		    QualifiedName(info.GetQualifiedName().Catalog(), Identifier(name), info.GetQualifiedName().Name()));
		info.internal = false;
		// assume schema exists to avoid extra roundtrip
		auto schema_entry = make_shared_ptr<IcebergSchemaEntry>(catalog, info);
		auto inserted_entry = CreateEntryInternal(std::move(schema_entry));
		iceberg_transaction.schemas.emplace(name, inserted_entry);
		return inserted_entry.get();
	}
	iceberg_transaction.schemas.emplace(name, entry->second);
	return entry->second.get();
}

void IcebergSchemaSet::Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback) {
	auto schema_entries = GetEntries(context);
	for (auto &entry : schema_entries) {
		callback(*entry);
	}
}

vector<shared_ptr<IcebergSchemaEntry>> IcebergSchemaSet::GetEntries(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	LoadEntriesInternal(context);
	vector<shared_ptr<IcebergSchemaEntry>> result;
	result.reserve(entries.size() + iceberg_transaction.created_schemas.size());
	for (auto &entry : entries) {
		if (iceberg_transaction.deleted_schemas.count(entry.first) ||
		    iceberg_transaction.created_schemas.count(entry.first)) {
			continue;
		}
		auto transaction_entry = iceberg_transaction.schemas.find(entry.first);
		if (transaction_entry == iceberg_transaction.schemas.end()) {
			transaction_entry = iceberg_transaction.schemas.emplace(entry.first, entry.second).first;
		}
		if (transaction_entry->second->DoesExist()) {
			result.push_back(transaction_entry->second);
		}
	}
	for (auto &created_schema : iceberg_transaction.created_schemas) {
		result.push_back(created_schema.second);
	}
	return result;
}

void IcebergSchemaSet::AddEntry(const string &name, shared_ptr<IcebergSchemaEntry> entry) {
	D_ASSERT(entry);
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	entries[name] = std::move(entry);
}

void IcebergSchemaSet::RemoveEntry(const string &name) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	entries.erase(name);
}

void IcebergSchemaSet::LoadEntries(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	LoadEntriesInternal(context);
}

void IcebergSchemaSet::LoadEntriesInternal(ClientContext &context) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	bool schema_listed = iceberg_transaction.called_list_schemas;
	if (schema_listed) {
		return;
	}
	// The local executor drains on scope exit; the task retains its result storage until it finishes.
	IcebergRequestExecutor executor(context, ic_catalog);
	auto result = executor.Schedule(IcebergListSchemasRequest({}));
	auto schemas = executor.WaitAndTakeResult(*result);
	if (context.IsInterrupted()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED), ERR_MSG("canceling statement due to user request"));
	}
	ApplyListResult(std::move(schemas));
	iceberg_transaction.called_list_schemas = true;
}

void IcebergSchemaSet::ApplyListResult(IcebergListSchemasResult schemas) {
	unordered_set<string> listed;
	for (auto &schema : schemas.schemas) {
		CreateSchemaInfo info;
		info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), Identifier(absl::StrJoin(schema.items, ".")),
		                                    info.GetQualifiedName().Name()));
		info.internal = false;
		auto schema_entry = make_shared_ptr<IcebergSchemaEntry>(catalog, info);
		schema_entry->namespace_items = std::move(schema.items);
		listed.insert(CreateEntryInternal(std::move(schema_entry))->name.GetIdentifierName());
	}
	if (!schemas.complete) {
		return;
	}
	for (auto it = entries.begin(); it != entries.end();) {
		if (listed.find(it->first) == listed.end()) {
			entries.erase(it++);
		} else {
			++it;
		}
	}
}

shared_ptr<IcebergSchemaEntry> IcebergSchemaSet::CreateEntryInternal(shared_ptr<IcebergSchemaEntry> entry) {
	auto &name = entry->name.GetIdentifierName();
	if (name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("IcebergSchemaSet::CreateEntry called with empty name"));
	}
	auto existing_entry = entries.find(name);
	if (existing_entry == entries.end()) {
		return entries.emplace(name, std::move(entry)).first->second;
	}
	if (!existing_entry->second->DoesExist()) {
		existing_entry->second = std::move(entry);
	}
	return existing_entry->second;
}

} // namespace duckdb

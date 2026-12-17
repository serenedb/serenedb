#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"

#include "iresearch/parser/column_list.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/comment_on_column_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/execution/expression_executor.hpp"

#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/api/iceberg_type.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "iresearch/iceberg/common/iceberg_default.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/common/exception/http_exception.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

IcebergSchemaEntry::IcebergSchemaEntry(Catalog &catalog, CreateSchemaInfo &info)
    : SchemaCatalogEntry(catalog, info),
      namespace_items(IRCAPI::ParseSchemaName(info.SchemaName().GetIdentifierName())), exists(true), tables(*this) {
}

IcebergSchemaEntry::~IcebergSchemaEntry() {
}

IcebergTransaction &GetICTransaction(CatalogTransaction transaction) {
	if (!transaction.transaction) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No transaction!?"));
	}
	return transaction.transaction->Cast<IcebergTransaction>();
}

bool IcebergSchemaEntry::HandleCreateConflict(CatalogTransaction &transaction, CatalogType catalog_type,
                                              const std::string &entry_name, OnCreateConflict on_conflict) {
	auto existing_entry = GetEntry(transaction, catalog_type, Identifier(entry_name));
	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE OR REPLACE is not supported in Iceberg catalogs. Please use separate Drop and "
		                        "Create Statements"));
	}
	if (!existing_entry) {
		// If there is no existing entry, make sure the entry has not been deleted in this transaction.
		// We cannot create (or stage create) a table replace within a transaction yet.
		// FIXME: With Snapshot operation type overwrite, you can handle create or replace for tables.
		auto &iceberg_transaction = GetICTransaction(transaction);
		auto &ic_catalog = catalog.Cast<IcebergCatalog>();
		auto table_key = IcebergTable::GetTableKey(ic_catalog, namespace_items, entry_name);
		auto latest_state = iceberg_transaction.GetLatestTableState(table_key);
		if (latest_state && latest_state->IsDroppedOrRenamed()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Cannot create table deleted within a transaction: ",
			                        ic_catalog.GetName().GetIdentifierName(), ".", absl::StrJoin(namespace_items, "."),
			                        namespace_items.empty() ? "" : ".", entry_name));
		}
		// no conflict
		return true;
	}
	switch (on_conflict) {
	case OnCreateConflict::ERROR_ON_CONFLICT:
		THROW_SQL_ERROR(ERR_CODE(CatalogTypeDuplicateCode(existing_entry->type)),
		                ERR_MSG(CatalogTypeToString(existing_entry->type), " with name \"", entry_name,
		                        "\" already exists!"));
	case OnCreateConflict::IGNORE_ON_CONFLICT: {
		// ignore - skip without throwing an error
		return false;
	}
	default:
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("Unsupported conflict type in an Iceberg catalog: ", magic_enum::enum_name(on_conflict)));
	}
	return true;
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTable(CatalogTransaction &transaction, ClientContext &context,
                                                           BoundCreateTableInfo &info) {
	auto &base_info = info.Base();
	for (auto &constraint : base_info.constraints) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Only NOT NULL constraints are supported for Iceberg tables"));
		}
	}
	for (auto &column : base_info.columns.Logical()) {
		if (column.Generated()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Generated columns are not supported for Iceberg tables"));
		}
		if (column.CompressionType() != CompressionType::COMPRESSION_AUTO) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Column compression is not supported for Iceberg tables"));
		}
		if (TypeVisitor::Contains(column.Type(), [](const LogicalType &type) {
			    return type.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(type).empty();
		    })) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Column collations are not supported for Iceberg tables"));
		}
	}

	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	if (!exists.load(std::memory_order_relaxed) && iceberg_transaction.created_schemas.find(name.GetIdentifierName()) ==
	                                                   iceberg_transaction.created_schemas.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
		                ERR_MSG("Schema with name \"", name.GetIdentifierName(), "\" does not exist"));
	}
	auto &ir_catalog = catalog.Cast<IcebergCatalog>();
	// check if we have an existing entry with this name
	if (!HandleCreateConflict(transaction, CatalogType::TABLE_ENTRY, base_info.GetTableName().GetIdentifierName(),
	                          base_info.on_conflict)) {
		return nullptr;
	}

	auto &table_info = IcebergTableSet::CreateNewEntry(context, ir_catalog, *this, base_info);
	return table_info.schema_versions[0].get();
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
	auto &context = transaction.context;
	// directly create the table with stage_create = true;
	return CreateTable(transaction, *context, info);
}

void IcebergSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	DropEntry(context, info, false);
}

void IcebergSchemaEntry::DropEntry(ClientContext &context, DropInfo &info, bool delete_entry) {
	auto entry_name = info.GetQualifiedName().Name().GetIdentifierName();

	// CASCADE is not part of the Iceberg REST spec — reject before any type-specific handling.
	if (info.cascade) {
		switch (info.type) {
		case CatalogType::VIEW_ENTRY:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("DROP VIEW <view_name> CASCADE is not supported for Iceberg views currently"));
		case CatalogType::TABLE_ENTRY:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("DROP TABLE <table_name> CASCADE is not supported for Iceberg tables currently"));
		default:
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			    ERR_MSG("DROP ", CatalogTypeToString(info.type), " CASCADE is not supported for Iceberg currently"));
		}
	}

	switch (info.type) {
	case CatalogType::VIEW_ENTRY: {
		auto &transaction = IcebergTransaction::Get(context, catalog).Cast<IcebergTransaction>();
		auto view_key = IcebergTable::GetTableKey(catalog.Cast<IcebergCatalog>(), namespace_items, entry_name);

		// Check if view was created in this transaction — just remove from created_views
		if (transaction.created_views.erase(view_key) > 0) {
			transaction.InvalidateViewEntry(view_key);
			return;
		}

		// Dropping a known view does not require permission to list the namespace.
		if (!tables.GetViewEntry(context, entry_name)) {
			EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(entry_name)));
			if (tables.GetEntry(context, lookup)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
				                ERR_MSG("Existing object \"", entry_name, "\" is of type Table, trying to drop type View"));
			}
			if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
				return;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE), ERR_MSG("View ", entry_name, " does not exist"));
		}

		if (delete_entry) {
			transaction.InvalidateViewEntry(view_key);
		} else {
			IcebergTransaction::DeletedViewInfo info;
			info.namespace_items = namespace_items;
			info.view_name = entry_name;
			transaction.deleted_views.emplace(view_key, std::move(info));
		}
		return;
	}
	case CatalogType::TABLE_ENTRY: {
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(entry_name)));
		if (!tables.GetEntry(context, lookup) && tables.GetViewEntry(context, entry_name)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("Existing object \"", entry_name, "\" is of type View, trying to drop type Table"));
		}
		tables.DropEntry(context, info, delete_entry);
		return;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("DropEntry not implemented for CatalogType '", CatalogTypeToString(info.type), "'"));
	}
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateFunction(CatalogTransaction transaction,
                                                              CreateFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Iceberg databases do not support creating functions"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                           TableCatalogEntry &table) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Create Index"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	if (info.security_type != ViewSecurityType::REGULAR_VIEW) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Secure views are not supported in Iceberg catalogs"));
	}
	if (info.sql.empty() && !info.query) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Cannot create view in Iceberg without a query"));
	}
	auto &context = transaction.GetContext();

	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE OR REPLACE is not supported in Iceberg catalogs. Please use separate Drop and "
		                        "Create Statements"));
	}

	auto existing_entry = GetEntry(transaction, CatalogType::TABLE_ENTRY, info.GetViewName());
	if (existing_entry) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// CREATE VIEW IF NOT EXISTS also ignores a table with the same name.
			return existing_entry;
		}
		// ERROR_ON_CONFLICT
		THROW_SQL_ERROR(ERR_CODE(CatalogTypeDuplicateCode(existing_entry->type)),
		                ERR_MSG(CatalogTypeToString(existing_entry->type), " with name \"",
		                        info.GetViewName().GetIdentifierName(), "\" already exists!"));
	}

	// The view is only sent at commit, so reject catalogs without a create view endpoint here.
	const auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	if (!ic_catalog.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/views")) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("This Iceberg REST catalog server does not support creating views"));
	}

	// IF NOT EXISTS also skips binding when the view exists, so handle conflicts first.
	if (info.binding_mode == CreateViewBindingMode::SKIP_BINDING) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("DEFER_BINDING is not supported for Iceberg views: an output schema is required"));
	}

	// Generate default column names if the caller gave us types but no names.
	if (info.names.empty() && !info.types.empty()) {
		for (idx_t i = 0; i < info.types.size(); i++) {
			if (i < info.aliases.size() && !info.aliases[i].GetIdentifierName().empty()) {
				info.names.push_back(info.aliases[i]);
			} else {
				info.names.emplace_back(absl::StrCat("col", i));
			}
		}
	}

	// Track the view in the transaction
	auto &iceberg_transaction = GetICTransaction(transaction);
	auto view_key = IcebergTable::GetTableKey(catalog.Cast<IcebergCatalog>(), namespace_items,
	                                          info.GetViewName().GetIdentifierName());

	auto view_info = irs::utils::downCast<CreateViewInfo>(info.Copy());
	// Preserve the SELECT SQL — ViewCatalogEntry::Initialize() will move the query out,
	// so we need the SQL string available at commit time for the REST API request.
	if (view_info->query) {
		view_info->sql = view_info->query->ToString();
	}

	iceberg_transaction.created_views.erase(view_key);
	iceberg_transaction.created_views.emplace(view_key, std::move(view_info));

	// A DROP followed by CREATE can replace an entry already bound in this transaction.
	iceberg_transaction.InvalidateViewEntry(view_key);

	// Return a pointer to an owned entry (avoid dangling pointer)
	return tables.GetViewEntry(transaction.GetContext(), info.GetViewName().GetIdentifierName());
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Iceberg databases do not support creating types"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateSequence(CatalogTransaction transaction,
                                                              CreateSequenceInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Iceberg databases do not support creating sequences"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                   CreateTableFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Iceberg databases do not support creating table functions"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                                  CreateCopyFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Iceberg databases do not support creating copy functions"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                    CreatePragmaFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Iceberg databases do not support creating pragma functions"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateCollation(CatalogTransaction transaction,
                                                               CreateCollationInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Iceberg databases do not support creating collations"));
}

static optional_ptr<const IcebergSortOrderField>
FindCurrentSortOrderFieldBySourceId(const IcebergTableMetadata &table_metadata, idx_t column_id,
                                    int32_t &sort_order_id);

static void VerifySchemaEvolution(const IcebergTableMetadata &table_metadata, const IcebergColumnDefinition &column,
                                  const LogicalType &target_type) {
	auto &original_type = column.type;

	std::string extra_info;
	int32_t sort_order_id;
	auto sort_order_field = FindCurrentSortOrderFieldBySourceId(table_metadata, column.id, sort_order_id);
	if (sort_order_field) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		    ERR_MSG("Column '", column.name, "' of type '", original_type.ToString(), "' can't be altered to type '",
		            target_type.ToString(), "' (there is a sort order that refers to the column (sort_order_id: ",
		            sort_order_id, ", transform: ", sort_order_field->transform.RawType(),
		            ", direction: ", sort_order_field->direction, ", null_order: ", sort_order_field->null_order, "))"));
	}
	switch (original_type.id()) {
	case LogicalTypeId::SQLNULL: {
		//! UNKNOWN can be upgraded to anything
		return;
	}
	case LogicalTypeId::DECIMAL: {
		if (target_type.id() != LogicalTypeId::DECIMAL) {
			break;
		}
		uint8_t width;
		uint8_t scale;
		original_type.GetDecimalProperties(width, scale);

		uint8_t other_width;
		uint8_t other_scale;
		target_type.GetDecimalProperties(other_width, other_scale);

		if (scale != other_scale) {
			extra_info = "(DECIMAL evolution has to preserve the original scale, for reference: DECIMAL(width, scale))";
			break;
		}
		if (other_width < width) {
			extra_info =
			    "(DECIMAL evolution can only increase the width, not lower it, for reference: DECIMAL(width, scale))";
			break;
		}
		return;
	}
	case LogicalTypeId::INTEGER: {
		if (target_type.id() != LogicalTypeId::BIGINT) {
			break;
		}
		return;
	}
	case LogicalTypeId::FLOAT: {
		if (target_type.id() != LogicalTypeId::DOUBLE) {
			break;
		}
		return;
	}
	case LogicalTypeId::DATE: {
		if (target_type.id() == LogicalTypeId::TIMESTAMP || target_type.id() == LogicalTypeId::TIMESTAMP_NS) {
			auto &partition_spec = table_metadata.GetLatestPartitionSpec();
			auto partition_field = partition_spec.TryGetFieldBySourceId(column.id);
			if (partition_field) {
				extra_info = absl::StrCat(" (there is a partition field that refers to the column (name: ",
				                          partition_field->GetPartitionSpecFieldName(),
				                          ", partition_field_id: ", partition_field->partition_field_id, "))");
				break;
			}
			// Promotion of `date` to `timestamp` or `timestamp_ns` is only valid for
			// format version 3 and later (see the Iceberg spec's type promotion table).
			if (table_metadata.iceberg_version >= 3) {
				return;
			}
			extra_info =
			    absl::StrCat(" (DATE to ", target_type.id() == LogicalTypeId::TIMESTAMP_NS ? "TIMESTAMP_NS" : "TIMESTAMP",
			                 " is an Iceberg V3 feature)");
			break;
		}
		break;
	}
	default:
		break;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("Column '", column.name, "' of type '", original_type.ToString(),
	                        "' can't be altered to type '", target_type.ToString(), "'", extra_info));
}

static optional_ptr<const IcebergSortOrderField>
FindCurrentSortOrderFieldBySourceId(const IcebergTableMetadata &table_metadata, idx_t column_id,
                                    int32_t &sort_order_id) {
	if (!table_metadata.HasSortOrder()) {
		return nullptr;
	}
	auto &sort_order = table_metadata.GetLatestSortOrder();
	if (sort_order.fields.empty()) {
		return nullptr;
	}
	for (auto &sort_field : sort_order.fields) {
		if (sort_field.source_id != column_id) {
			continue;
		}
		sort_order_id = sort_order.sort_order_id;
		return sort_field;
	}
	return nullptr;
}

static void ThrowIfColumnReferencedBySortOrder(const IcebergTableMetadata &table_metadata, idx_t column_id,
                                               const std::string &column_name, const std::string &action) {
	int32_t sort_order_id;
	auto sort_order_field = FindCurrentSortOrderFieldBySourceId(table_metadata, column_id, sort_order_id);
	if (!sort_order_field) {
		return;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
	                ERR_MSG("Can't ", action, " column '", column_name, "' as it is referenced by sort order ",
	                        sort_order_id, " (transform: ", sort_order_field->transform.RawType(),
	                        ", direction: ", sort_order_field->direction, ", null_order: ", sort_order_field->null_order,
	                        ")"));
}

void IntroduceNewSchema(IcebergTable &updated_table, IcebergTransactionData &transaction_data,
                        std::shared_ptr<IcebergTableSchema> new_schema) {
	auto &schemas = updated_table.table_metadata.GetSchemasMutable();
	auto new_schema_id = static_cast<int32_t>(updated_table.GetMaxSchemaId() + 1);
	new_schema->schema_id = new_schema_id;
	auto &result_schema = schemas.AddSchemaOrGetExisting(std::move(new_schema));
	if (result_schema.schema_id == new_schema_id) {
		// Update the Table Metadata to have our new schema
		updated_table.CreateSchemaVersion(result_schema);
		transaction_data.TableAddSchema(new_schema_id);
	} else {
		transaction_data.TableSetCurrentSchema(result_schema.schema_id);
	}
	updated_table.table_metadata.SetCurrentSchemaId(result_schema.schema_id);
}

template <typename T>
IcebergColumnDefinition &ResolveColumn(T &alter_table_info, const std::shared_ptr<IcebergTableSchema> &new_schema) {
	auto &column_name = alter_table_info.column_path[0];

	auto column_p = new_schema->GetMutableFromPath({column_name}, nullptr);
	if (!column_p) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
		                ERR_MSG("Table \"", alter_table_info.GetAlterEntryData().GetQualifiedName().ToString(),
		                        "\" does not have a column with name \"", column_name.GetIdentifierName(), "\""));
	}
	auto &column = *column_p;
	return column;
}

void IcebergSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type == AlterType::ALTER_VIEW) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("ALTER VIEW is not supported in Iceberg catalogs"));
	}
	auto &irc_transaction = GetICTransaction(transaction);
	auto &context = transaction.GetContext();

	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(info.GetQualifiedName().Name()));
	auto catalog_entry = tables.GetEntry(context, lookup);
	if (!catalog_entry) {
		if (tables.GetViewEntry(context, info.GetQualifiedName().Name().GetIdentifierName())) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ALTER VIEW is not supported in Iceberg catalogs"));
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
		                ERR_MSG("Table with name ", SQLQuotedIdentifier::ToString(info.GetQualifiedName().Name()),
		                        " does not exist!"));
	}
	auto &table_entry = catalog_entry->Cast<IcebergTableSchemaVersion>();
	auto &catalog_table_info = table_entry.table_info;

	if (info.type == AlterType::ALTER_TABLE) {
		auto &alter_table_info = info.Cast<AlterTableInfo>();
		if (alter_table_info.alter_table_type == AlterTableType::RENAME_TABLE) {
			auto &rename_table_info = alter_table_info.Cast<RenameTableInfo>();
			auto &new_name = rename_table_info.new_table_name;

			EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(new_name));
			auto other_catalog_entry = tables.GetEntry(context, lookup);
			if (other_catalog_entry) {
				//! The table exists at this point, check if it was deleted/renamed in the transaction
				auto &other_table_entry = other_catalog_entry->Cast<IcebergTableSchemaVersion>();
				auto &other_table_info = other_table_entry.table_info;
				auto other_table_key = other_table_info.GetTableKey();
				auto state = irc_transaction.GetLatestTableState(other_table_key);
				if (!state || state->IsAlive()) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
					                ERR_MSG("Table with name \"", new_name.GetIdentifierName(), "\" already exists!"));
				}
				D_ASSERT(state && state->IsDroppedOrRenamed());
			}
			irc_transaction.RenameTable(catalog_table_info, new_name.GetIdentifierName());
			return;
		}
	}

	auto &alter = irc_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(catalog_table_info);
	auto &transaction_data = updated_table.GetOrCreateTransactionData(irc_transaction);
	auto &current_schema = updated_table.table_metadata.GetLatestSchema();

	if (info.type == AlterType::SET_COLUMN_COMMENT) {
		auto &comment_info = info.Cast<SetColumnCommentInfo>();

		auto new_schema = current_schema.Copy();

		auto column_p = new_schema->GetMutableFromPath({comment_info.column_name}, nullptr);
		if (!column_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column with name '", comment_info.column_name.GetIdentifierName(),
			                        "' does not exist on the table '", table_entry.name.GetIdentifierName(),
			                        "', COMMENT ON COLUMN failed"));
		}

		auto &column = *column_p;
		column.doc = std::nullopt;
		if (!comment_info.comment_value.IsNull()) {
			column.doc = comment_info.comment_value.GetValue<std::string>();
		}

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}

	if (info.type != AlterType::ALTER_TABLE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Only ALTER TABLE is supported for Iceberg"));
	}
	auto &alter_table_info = info.Cast<AlterTableInfo>();

	switch (alter_table_info.alter_table_type) {
	case AlterTableType::SET_PARTITIONED_BY: {
		auto &partition_info = alter_table_info.Cast<SetPartitionedByInfo>();
		if (updated_table.table_metadata.iceberg_version < 2) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Partition evolution on Iceberg V", updated_table.table_metadata.iceberg_version,
			                        " tables"));
		}

		// Ensure schema is the same as current
		transaction_data.TableAddAssertCurrentSchemaId();
		// Ensure last assigned partition field id is up to date
		transaction_data.TableAddAssertLastAssignedPartitionId();

		updated_table.SetPartitionedBy(irc_transaction, partition_info.partition_keys, current_schema);
		return;
	}
	case AlterTableType::SET_SORTED_BY: {
		auto &sort_info = alter_table_info.Cast<SetSortedByInfo>();

		// Ensure schema is the same as current
		transaction_data.TableAddAssertCurrentSchemaId();
		// Ensure last assigned partition field id is up to date
		transaction_data.TableAddAssertLastAssignedPartitionId();

		updated_table.SetSortedBy(irc_transaction, sort_info.orders, current_schema);
		return;
	}
	case AlterTableType::ADD_COLUMN: {
		auto &add_column_info = alter_table_info.Cast<AddColumnInfo>();
		auto &column_definition = add_column_info.new_column;
		if (column_definition.GetType().IsNested()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ADD COLUMN for Nested Types not supported for Iceberg tables"));
		}

		if (add_column_info.if_column_not_exists) {
			for (auto &col : current_schema.columns) {
				if (col->name == column_definition.GetName()) {
					return;
				}
			}
		}

		auto &last_column_id = updated_table.table_metadata.last_column_id;
		if (!last_column_id.IsValid()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("No last_column_id when trying to ADD COLUMN ",
			                        SQLQuotedIdentifier::ToString(add_column_info.GetQualifiedName().Name())));
		}
		auto field_id = last_column_id.GetIndex() + 1;
		auto next_field_id = [&field_id]() -> idx_t {
			return field_id++;
		};

		IcebergDefaultBinder binder(context);
		auto new_iceberg_column = IcebergCreateTableRequest::CreateIcebergColumn(
		    column_definition, binder, false, next_field_id, updated_table.table_metadata.iceberg_version);
		last_column_id = field_id - 1;

		auto new_schema = current_schema.Copy();
		new_schema->columns.push_back(std::move(new_iceberg_column));

		IntroduceNewSchema(updated_table, transaction_data, new_schema);

		return;
	}
	case AlterTableType::REMOVE_COLUMN: {
		auto &remove_column_info = alter_table_info.Cast<RemoveColumnInfo>();
		auto &to_remove_column = remove_column_info.removed_column;

		if (remove_column_info.cascade) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("CASCADE is not implemented for Iceberg table DROP COLUMN"));
		}

		optional_idx column_id;
		auto new_schema = current_schema.RemoveColumn(to_remove_column.GetIdentifierName(), column_id);
		const bool column_exists = column_id.IsValid();
		if (!column_exists) {
			if (!remove_column_info.if_column_exists) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
				                ERR_MSG("Attempted to drop column '", to_remove_column.GetIdentifierName(),
				                        "' from table '", table_entry.name.GetIdentifierName(),
				                        "', but no column by this name exists in the current schema (id: ",
				                        current_schema.schema_id, ")"));
			}
			//! Column doesn't exist, just return
			return;
		}

		auto &partition_spec = updated_table.table_metadata.GetLatestPartitionSpec();
		auto partition_field = partition_spec.TryGetFieldBySourceId(column_id.GetIndex());
		if (partition_field) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
			                ERR_MSG("Can't drop column '", to_remove_column.GetIdentifierName(),
			                        "' as it is referenced by the current partition spec's field: '",
			                        partition_field->GetPartitionSpecFieldName(),
			                        "' (field id: ", partition_field->partition_field_id, ")"));
		}
		ThrowIfColumnReferencedBySortOrder(updated_table.table_metadata, column_id.GetIndex(),
		                                   to_remove_column.GetIdentifierName(), "drop");

		if (new_schema->columns.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Cannot drop column: table '", table_entry.name.GetIdentifierName(),
			                        "' only has one column remaining!"));
		}

		IntroduceNewSchema(updated_table, transaction_data, new_schema);

		return;
	}
	case AlterTableType::ALTER_COLUMN_TYPE: {
		auto &change_type_info = alter_table_info.Cast<ChangeColumnTypeInfo>();

		auto new_schema = current_schema.Copy();

		if (change_type_info.expression->GetExpressionType() != ExpressionType::OPERATOR_CAST) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ALTER TYPE with a USING expression is not supported for Iceberg tables"));
		}
		auto &cast = change_type_info.expression->Cast<CastExpression>();
		if (cast.Child().GetExpressionType() != ExpressionType::COLUMN_REF || cast.IsTryCast()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ALTER TYPE with a USING expression is not supported for Iceberg tables"));
		}
		auto &column_path = cast.Child().Cast<ColumnRefExpression>().ColumnNames();
		if (column_path != change_type_info.column_path) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ALTER TYPE with a USING expression is not supported for Iceberg tables"));
		}
		auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
		if (!column_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Table \"", table_entry.name.GetIdentifierName(),
			                        "\" does not have a column with name \"",
			                        absl::StrJoin(column_path, ".", IdentifierNameFormatter()), "\""));
		}
		auto &column = *column_p;
		VerifySchemaEvolution(updated_table.table_metadata, column, change_type_info.target_type);
		if (column.type.id() == LogicalTypeId::SQLNULL) {
			// Preserve the existing field ID, but allocate fresh IDs for any new nested fields.
			auto &last_column_id = updated_table.table_metadata.last_column_id;
			if (!last_column_id.IsValid()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
				                ERR_MSG("No last_column_id when evolving UNKNOWN column ", column.name));
			}
			auto field_id = last_column_id.GetIndex() + 1;
			bool root = true;
			auto next_field_id = [&]() -> idx_t {
				if (root) {
					root = false;
					return column.id;
				}
				return field_id++;
			};
			auto rest_field = IcebergTypeHelper::CreateIcebergRestType(column.name, change_type_info.target_type,
			                                                           column.required, "", Value(), next_field_id,
			                                                           updated_table.table_metadata.iceberg_version);
			auto new_column = IcebergColumnDefinition::ParseStructField(rest_field);
			column.type = new_column->type;
			for (auto &child : new_column->GetChildren()) {
				column.AddChild(child->Copy());
			}
			last_column_id = field_id - 1;
			if (column.initial_default) {
				column.initial_default = std::make_unique<Value>(column.type);
			}
			if (column.write_default) {
				column.write_default = std::make_unique<Value>(column.type);
			}
		}
		column.type = change_type_info.target_type;
		column.RewriteType();

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::SET_NOT_NULL: {
		// Column integrity is not transactionally guaranteed by Iceberg catalogs during SET NOT NULL
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Cannot change nullable column to non-nullable"));
	}
	case AlterTableType::DROP_NOT_NULL: {
		auto &drop_not_null_info = alter_table_info.Cast<DropNotNullInfo>();
		if (drop_not_null_info.column_path.size() > 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Dropping a NOT NULL constraint on a nested field is not yet supported"));
		}

		auto new_schema = current_schema.Copy();

		auto &column = ResolveColumn<DropNotNullInfo>(drop_not_null_info, new_schema);

		column.required = false;

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::RENAME_COLUMN: {
		auto &rename_info = alter_table_info.Cast<RenameColumnInfo>();
		auto &column_name = rename_info.old_name;
		auto &new_name = rename_info.new_name;

		auto new_schema = current_schema.Copy();

		auto column_p = new_schema->GetMutableFromPath({column_name}, nullptr);
		if (!column_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column with name '", column_name.GetIdentifierName(),
			                        "' does not exist on the table '", table_entry.name.GetIdentifierName(),
			                        "', RENAME COLUMN failed"));
		}
		auto collision_column_p = new_schema->GetMutableFromPath({new_name}, nullptr);
		if (collision_column_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("Column with name '", new_name.GetIdentifierName(), "' already exists on the table '",
			                        table_entry.name.GetIdentifierName(), "', RENAME COLUMN failed"));
		}
		auto &column = *column_p;
		column.name = new_name.GetIdentifierName();
		column.RewriteType();

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::SET_TABLE_OPTIONS: {
		auto &set_options_info = alter_table_info.Cast<SetTableOptionsInfo>();

		auto binder_ptr = Binder::CreateBinder(context);
		TableFunctionBinder property_binder(*binder_ptr, context, "SET TABLE OPTIONS");

		optional_idx new_format_version;
		case_insensitive_map_t<std::string> new_properties;

		for (auto &option : set_options_info.table_options) {
			auto &key = option.first;
			auto expr_copy = option.second->Copy();
			auto bound_expr = property_binder.Bind(expr_copy);
			if (bound_expr->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
			}
			auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
			if (val.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("NULL is not supported as a valid option for '", key, "'"));
			}

			if (absl::EqualsIgnoreCase(key, "format-version")) {
				auto casted_val = val.DefaultTryCastAs(LogicalType::INTEGER, nullptr, true);
				if (!casted_val) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
					                ERR_MSG("Can't cast 'format-version' property (", val.ToString(), ") to INTEGER"));
				}
				new_format_version = casted_val->GetValue<int32_t>();
			} else {
				auto casted_val = val.DefaultTryCastAs(LogicalType::VARCHAR, nullptr, true);
				if (!casted_val) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
					                ERR_MSG("Can't cast '", key, "' property (", val.ToString(), ") to VARCHAR"));
				}
				new_properties[key] = casted_val->GetValue<std::string>();
			}
		}

		if (new_format_version.IsValid()) {
			auto current_version = updated_table.table_metadata.iceberg_version;
			if ((int32_t)new_format_version.GetIndex() < current_version) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Cannot downgrade format-version from ", current_version, " to ",
				                        new_format_version.GetIndex()));
			}
			if ((int32_t)new_format_version.GetIndex() > MAX_ICEBERG_FORMAT_VERSION) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Cannot upgrade format-version to ", new_format_version.GetIndex(),
				                        ", the highest supported version is ", MAX_ICEBERG_FORMAT_VERSION));
			}
			updated_table.table_metadata.iceberg_version = (int32_t)new_format_version.GetIndex();
			transaction_data.TableAddUpradeFormatVersion();
		}

		if (!new_properties.empty()) {
			transaction_data.TableSetProperties(new_properties);
			for (auto &prop : new_properties) {
				updated_table.table_metadata.table_properties[prop.first] = prop.second;
			}
		}

		return;
	}
	case AlterTableType::RESET_TABLE_OPTIONS: {
		auto &reset_options_info = alter_table_info.Cast<ResetTableOptionsInfo>();

		std::vector<std::string> properties_to_remove(reset_options_info.table_options.begin(),
		                                    reset_options_info.table_options.end());
		if (!properties_to_remove.empty()) {
			transaction_data.TableRemoveProperties(properties_to_remove);
			for (auto &key : properties_to_remove) {
				updated_table.table_metadata.table_properties.erase(key);
			}
		}
		return;
	}
	case AlterTableType::SET_DEFAULT: {
		auto &set_default_info = alter_table_info.Cast<SetDefaultInfo>();
		if (set_default_info.column_path.size() > 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Setting a default value on a nested field is not yet supported"));
		}
		auto &column_name = set_default_info.column_path[0];
		auto &expression = set_default_info.expression;

		auto new_schema = current_schema.Copy();

		auto column_p = new_schema->GetMutableFromPath({column_name}, nullptr);
		if (!column_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Table \"", table_entry.name.GetIdentifierName(),
			                        "\" does not have a column with name \"", column_name.GetIdentifierName(), "\""));
		}
		auto &column = *column_p;

		IcebergDefaultBinder binder(context);
		auto default_constant_value = binder.Evaluate(expression.get(), column.type);
		column.SetWriteDefault(default_constant_value, updated_table.table_metadata.iceberg_version);

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::ADD_FIELD: {
		auto &add_field_info = alter_table_info.Cast<AddFieldInfo>();
		auto &column_path = add_field_info.column_path;
		auto &new_field = add_field_info.new_field;
		auto &if_field_not_exists = add_field_info.if_field_not_exists;

		auto new_schema = current_schema.Copy();

		auto parent_path = column_path;
		column_path.emplace_back(new_field.GetName());

		auto parent_p = new_schema->GetMutableFromPath(parent_path, nullptr);
		if (!parent_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("The parent column ('", absl::StrJoin(parent_path, ".", IdentifierNameFormatter()),
			                        "') does not exist on the table '", table_entry.name.GetIdentifierName(),
			                        "', ADD COLUMN failed to add a new field"));
		}
		auto &parent = *parent_p;

		auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
		if (column_p) {
			if (if_field_not_exists) {
				return;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("The column ('", absl::StrJoin(column_path, ".", IdentifierNameFormatter()),
			                        "') already exists on the table '", table_entry.name.GetIdentifierName(),
			                        "', ADD COLUMN failed to add a new field"));
		}

		if (parent.type.id() != LogicalTypeId::STRUCT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("Can't add field '", new_field.GetName().GetIdentifierName(), "' to column '",
			                        absl::StrJoin(parent_path, ".", IdentifierNameFormatter()),
			                        "', because the parent is not a struct (type: ", parent.type.ToString(), ")"));
		}

		auto &last_column_id = updated_table.table_metadata.last_column_id;
		if (!last_column_id.IsValid()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
			                ERR_MSG("No last_column_id when trying to ADD COLUMN ",
			                        absl::StrJoin(column_path, ".", IdentifierNameFormatter())));
		}
		auto field_id = last_column_id.GetIndex() + 1;
		auto next_field_id = [&field_id]() -> idx_t {
			return field_id++;
		};

		IcebergDefaultBinder binder(context);
		auto new_iceberg_column = IcebergCreateTableRequest::CreateIcebergColumn(
		    new_field, binder, false, next_field_id, updated_table.table_metadata.iceberg_version);
		last_column_id = field_id - 1;

		parent.AddChild(std::move(new_iceberg_column));
		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::RENAME_FIELD: {
		auto &rename_field_info = alter_table_info.Cast<RenameFieldInfo>();
		auto &column_path = rename_field_info.column_path;
		auto &new_name = rename_field_info.new_name;

		auto new_schema = current_schema.Copy();

		auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
		if (!column_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("The column ('", absl::StrJoin(column_path, ".", IdentifierNameFormatter()),
			                        "') doesn't exist on the table '", table_entry.name.GetIdentifierName(),
			                        "', RENAME COLUMN failed"));
		}

		auto parent_path = column_path;
		parent_path.pop_back();
		auto parent = new_schema->GetMutableFromPath(parent_path, nullptr);
		if (parent->type.id() != LogicalTypeId::STRUCT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("Cannot rename field ", SQLQuotedIdentifier::ToString(column_path.back()),
			                        " from column ", SQLQuotedIdentifier::ToString(column_path.front()),
			                        " - can only rename fields inside a struct"));
		}

		auto new_path = column_path;
		new_path.pop_back();
		new_path.emplace_back(new_name.GetIdentifierName());

		auto existing_column = new_schema->GetMutableFromPath(new_path, nullptr);
		if (existing_column) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("The column ('", absl::StrJoin(new_path, ".", IdentifierNameFormatter()),
			                        "') already exists on the table '", table_entry.name.GetIdentifierName(),
			                        "', RENAME COLUMN failed to rename the field"));
		}
		column_p->name = new_name.GetIdentifierName();
		column_p->RewriteType();
		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::REMOVE_FIELD: {
		auto &remove_field_info = alter_table_info.Cast<RemoveFieldInfo>();
		auto &column_path = remove_field_info.column_path;
		auto &cascade = remove_field_info.cascade;
		auto &if_column_exists = remove_field_info.if_column_exists;

		auto new_schema = current_schema.Copy();

		D_ASSERT(column_path.size() > 1);
		auto parent_path = column_path;
		parent_path.pop_back();

		if (cascade) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("DROP COLUMN with CASCADE is not implemented for Iceberg tables"));
		}

		auto parent_p = new_schema->GetMutableFromPath(parent_path, nullptr);
		if (!parent_p) {
			if (if_column_exists) {
				return;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("The column ('", absl::StrJoin(column_path, ".", IdentifierNameFormatter()),
			                        "') doesnt exist on the table '", table_entry.name.GetIdentifierName(),
			                        "', DROP COLUMN failed to remove the field"));
		}
		auto &parent = *parent_p;
		auto child = parent.GetChild(column_path.back().GetIdentifierName());
		if (!child) {
			if (if_column_exists) {
				return;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("The column ('", absl::StrJoin(column_path, ".", IdentifierNameFormatter()),
			                        "') doesnt exist on the table '", table_entry.name.GetIdentifierName(),
			                        "', DROP COLUMN failed to remove the field"));
		}
		if (parent.type.id() != LogicalTypeId::STRUCT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("Cannot drop field ", SQLQuotedIdentifier::ToString(column_path.back()),
			                        " from column ", SQLQuotedIdentifier::ToString(column_path.front()),
			                        " - it's not a struct"));
		}

		if (parent.GetChildCount() == 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Can't drop field '", absl::StrJoin(column_path, ".", IdentifierNameFormatter()),
			                        "' because it's the last field of the STRUCT!"));
		}
		parent.RemoveChild(child->name);
		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	default: {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Alter table type not supported: ",
		                        magic_enum::enum_name(alter_table_info.alter_table_type)));
	}
	}
}

static bool CatalogTypeIsSupported(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return true;
	default:
		return false;
	}
}

void IcebergSchemaEntry::Scan(ClientContext &context, CatalogType type,
                              const std::function<void(CatalogEntry &)> &callback) {
	if (!CatalogTypeIsSupported(type)) {
		return;
	}
	if (type == CatalogType::VIEW_ENTRY) {
		GetCatalogSet(type).ScanViews(context, callback);
		return;
	}
	GetCatalogSet(type).Scan(context, callback);
}
void IcebergSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Scan without context not supported"));
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                           const EntryLookupInfo &lookup_info) {
	auto type = lookup_info.GetCatalogType();
	if (!CatalogTypeIsSupported(type)) {
		return nullptr;
	}
	auto &context = transaction.GetContext();
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();

	// For VIEW_ENTRY, try the view path
	if (type == CatalogType::VIEW_ENTRY) {
		auto view_entry = GetCatalogSet(type).GetViewEntry(context, lookup_info.GetEntryName());
		if (view_entry) {
			return view_entry;
		}
		// Tables and views share a namespace; DROP must distinguish a wrong type
		// from a missing entry, including when IF EXISTS was specified.
		return GetCatalogSet(type).GetEntry(context, lookup_info);
	}

	// For TABLE_ENTRY, use the existing table lookup
	auto table_entry = GetCatalogSet(type).GetEntry(context, lookup_info);
	if (!table_entry) {
		// Try looking up as a view — DuckDB sometimes looks up views as TABLE_ENTRY
		auto view_entry = GetCatalogSet(type).GetViewEntry(context, lookup_info.GetEntryName());
		if (view_entry) {
			return view_entry;
		}
		// verify the schema exists
		if (!IRCAPI::VerifySchemaExistence(context, ic_catalog, name.GetIdentifierName())) {
			// set exists to false here
			// we would like to throw an error, but this code is also called when listing schemas,
			// and throwing an error will abort the listing process.
			exists.store(false, std::memory_order_relaxed);
			return nullptr;
		}
	}
	return table_entry;
}

IcebergTableSet &IcebergSchemaEntry::GetCatalogSet(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return tables;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Type not supported for GetCatalogSet"));
	}
}

void IcebergSchemaEntry::LoadProperties(ClientContext &context) {
	if (schema_info.properties_loaded) {
		// not needed
		return;
	}
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();

	auto get_namespace_result = IRCAPI::GetNamespace(context, ic_catalog, *this);
	if (get_namespace_result.error_) {
		THROW_SQL_ERROR(ERR_CODE(irs::pg::ErrcodeForHttpStatus(get_namespace_result.status_)),
		                ERR_MSG("GetNamespace endpoint returned response code ",
		                        magic_enum::enum_name(ToHTTPStatusCode(get_namespace_result.status_)), " with message \"",
		                        get_namespace_result.error_->_error.message, "\""));
	}

	if (auto &properties = get_namespace_result.result_->properties) {
		schema_info.properties = *properties;
	}
	schema_info.properties_loaded = true;
	// TODO: eventually set up caching for this response?
};

} // namespace duckdb

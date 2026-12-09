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

namespace duckdb {

IcebergSchemaEntry::IcebergSchemaEntry(Catalog &catalog, CreateSchemaInfo &info)
    : SchemaCatalogEntry(catalog, info),
      namespace_items(IRCAPI::ParseSchemaName(info.SchemaName().GetIdentifierName())), exists(true), tables(*this) {
}

IcebergSchemaEntry::~IcebergSchemaEntry() {
}

IcebergTransaction &GetICTransaction(CatalogTransaction transaction) {
	if (!transaction.transaction) {
		throw InternalException("No transaction!?");
	}
	return transaction.transaction->Cast<IcebergTransaction>();
}

bool IcebergSchemaEntry::HandleCreateConflict(CatalogTransaction &transaction, CatalogType catalog_type,
                                              const string &entry_name, OnCreateConflict on_conflict) {
	auto existing_entry = GetEntry(transaction, catalog_type, Identifier(entry_name));
	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException(
		    "CREATE OR REPLACE is not supported in Iceberg catalogs. Please use separate Drop and Create Statements");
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
			vector<string> qualified_name = {ic_catalog.GetName().GetIdentifierName()};
			qualified_name.insert(qualified_name.end(), namespace_items.begin(), namespace_items.end());
			qualified_name.push_back(entry_name);
			auto qualified_table_name = StringUtil::Join(qualified_name, ".");
			throw NotImplementedException("Cannot create table deleted within a transaction: %s", qualified_table_name);
		}
		// no conflict
		return true;
	}
	switch (on_conflict) {
	case OnCreateConflict::ERROR_ON_CONFLICT:
		throw CatalogException("%s with name \"%s\" already exists!", CatalogTypeToString(existing_entry->type),
		                       entry_name);
	case OnCreateConflict::IGNORE_ON_CONFLICT: {
		// ignore - skip without throwing an error
		return false;
	}
	default:
		throw NotImplementedException("Unsupported conflict type in an Iceberg catalog: %s",
		                              EnumUtil::ToString(on_conflict));
	}
	return true;
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTable(CatalogTransaction &transaction, ClientContext &context,
                                                           BoundCreateTableInfo &info) {
	auto &base_info = info.Base();
	for (auto &constraint : base_info.constraints) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			throw NotImplementedException("Only NOT NULL constraints are supported for Iceberg tables");
		}
	}
	for (auto &column : base_info.columns.Logical()) {
		if (column.Generated()) {
			throw NotImplementedException("Generated columns are not supported for Iceberg tables");
		}
		if (column.CompressionType() != CompressionType::COMPRESSION_AUTO) {
			throw NotImplementedException("Column compression is not supported for Iceberg tables");
		}
		if (TypeVisitor::Contains(column.Type(), [](const LogicalType &type) {
			    return type.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(type).empty();
		    })) {
			throw NotImplementedException("Column collations are not supported for Iceberg tables");
		}
	}

	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	if (!exists.load(std::memory_order_relaxed) && iceberg_transaction.created_schemas.find(name.GetIdentifierName()) ==
	                                                   iceberg_transaction.created_schemas.end()) {
		throw InvalidInputException("Schema with name \"%s\" does not exist", name.GetIdentifierName());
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
			throw NotImplementedException("DROP VIEW <view_name> CASCADE is not supported for Iceberg views currently");
		case CatalogType::TABLE_ENTRY:
			throw NotImplementedException(
			    "DROP TABLE <table_name> CASCADE is not supported for Iceberg tables currently");
		default:
			throw NotImplementedException("DROP %s CASCADE is not supported for Iceberg currently",
			                              CatalogTypeToString(info.type));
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
				throw CatalogException("Existing object \"%s\" is of type Table, trying to drop type View", entry_name);
			}
			if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
				return;
			}
			throw CatalogException("View %s does not exist", entry_name);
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
			throw CatalogException("Existing object \"%s\" is of type View, trying to drop type Table", entry_name);
		}
		tables.DropEntry(context, info, delete_entry);
		return;
	}
	default:
		throw NotImplementedException("DropEntry not implemented for CatalogType '%s'", CatalogTypeToString(info.type));
	}
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateFunction(CatalogTransaction transaction,
                                                              CreateFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating functions");
}

void ICUnqualifyColumnRef(ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		auto name = std::move(colref.ColumnNamesMutable().back());
		colref.ColumnNamesMutable() = {std::move(name)};
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, ICUnqualifyColumnRef);
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                           TableCatalogEntry &table) {
	throw NotImplementedException("Create Index");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	if (info.security_type != ViewSecurityType::REGULAR_VIEW) {
		throw NotImplementedException("Secure views are not supported in Iceberg catalogs");
	}
	if (info.sql.empty() && !info.query) {
		throw BinderException("Cannot create view in Iceberg without a query");
	}
	auto &context = transaction.GetContext();

	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException(
		    "CREATE OR REPLACE is not supported in Iceberg catalogs. Please use separate Drop and Create Statements");
	}

	auto existing_entry = GetEntry(transaction, CatalogType::TABLE_ENTRY, info.GetViewName());
	if (existing_entry) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// CREATE VIEW IF NOT EXISTS also ignores a table with the same name.
			return existing_entry;
		}
		// ERROR_ON_CONFLICT
		throw CatalogException("%s with name \"%s\" already exists!", CatalogTypeToString(existing_entry->type),
		                       info.GetViewName().GetIdentifierName());
	}

	// The view is only sent at commit, so reject catalogs without a create view endpoint here.
	const auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	if (!ic_catalog.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/views")) {
		throw NotImplementedException("This Iceberg REST catalog server does not support creating views");
	}

	// IF NOT EXISTS also skips binding when the view exists, so handle conflicts first.
	if (info.binding_mode == CreateViewBindingMode::SKIP_BINDING) {
		throw NotImplementedException("DEFER_BINDING is not supported for Iceberg views: an output schema is required");
	}

	// Generate default column names if the caller gave us types but no names.
	if (info.names.empty() && !info.types.empty()) {
		for (idx_t i = 0; i < info.types.size(); i++) {
			if (i < info.aliases.size() && !info.aliases[i].GetIdentifierName().empty()) {
				info.names.push_back(info.aliases[i]);
			} else {
				info.names.emplace_back("col" + to_string(i));
			}
		}
	}

	// Track the view in the transaction
	auto &iceberg_transaction = GetICTransaction(transaction);
	auto view_key = IcebergTable::GetTableKey(catalog.Cast<IcebergCatalog>(), namespace_items,
	                                          info.GetViewName().GetIdentifierName());

	auto view_info = unique_ptr_cast<CreateInfo, CreateViewInfo>(info.Copy());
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
	throw BinderException("Iceberg databases do not support creating types");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateSequence(CatalogTransaction transaction,
                                                              CreateSequenceInfo &info) {
	throw BinderException("Iceberg databases do not support creating sequences");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                   CreateTableFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating table functions");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                                  CreateCopyFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating copy functions");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                    CreatePragmaFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating pragma functions");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateCollation(CatalogTransaction transaction,
                                                               CreateCollationInfo &info) {
	throw BinderException("Iceberg databases do not support creating collations");
}

static optional_ptr<const IcebergSortOrderField>
FindCurrentSortOrderFieldBySourceId(const IcebergTableMetadata &table_metadata, idx_t column_id,
                                    int32_t &sort_order_id);

static void VerifySchemaEvolution(const IcebergTableMetadata &table_metadata, const IcebergColumnDefinition &column,
                                  const LogicalType &target_type) {
	auto &original_type = column.type;

	string extra_info;
	int32_t sort_order_id;
	auto sort_order_field = FindCurrentSortOrderFieldBySourceId(table_metadata, column.id, sort_order_id);
	if (sort_order_field) {
		extra_info = StringUtil::Format(
		    " (there is a sort order that refers to the column (sort_order_id: %d, transform: %s, direction: %s, "
		    "null_order: %s))",
		    sort_order_id, sort_order_field->transform.RawType(), sort_order_field->direction,
		    sort_order_field->null_order);
		auto error = StringUtil::Format("Column '%s' of type '%s' can't be altered to type '%s'%s", column.name,
		                                original_type.ToString(), target_type.ToString(), extra_info);
		throw CatalogException(error);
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
				extra_info = StringUtil::Format(
				    " (there is a partition field that refers to the column (name: %s, partition_field_id: %d))",
				    partition_field->GetPartitionSpecFieldName(), partition_field->partition_field_id);
				break;
			}
			// Promotion of `date` to `timestamp` or `timestamp_ns` is only valid for
			// format version 3 and later (see the Iceberg spec's type promotion table).
			if (table_metadata.iceberg_version >= 3) {
				return;
			}
			extra_info =
			    StringUtil::Format(" (DATE to %s is an Iceberg V3 feature)",
			                       target_type.id() == LogicalTypeId::TIMESTAMP_NS ? "TIMESTAMP_NS" : "TIMESTAMP");
			break;
		}
		break;
	}
	default:
		break;
	}
	auto error = StringUtil::Format("Column '%s' of type '%s' can't be altered to type '%s'%s", column.name,
	                                original_type.ToString(), target_type.ToString(), extra_info);
	throw CatalogException(error);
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
                                               const string &column_name, const string &action) {
	int32_t sort_order_id;
	auto sort_order_field = FindCurrentSortOrderFieldBySourceId(table_metadata, column_id, sort_order_id);
	if (!sort_order_field) {
		return;
	}
	throw CatalogException(
	    "Can't %s column '%s' as it is referenced by sort order %d (transform: %s, direction: %s, null_order: %s)",
	    action, column_name, sort_order_id, sort_order_field->transform.RawType(), sort_order_field->direction,
	    sort_order_field->null_order);
}

void IntroduceNewSchema(IcebergTable &updated_table, IcebergTransactionData &transaction_data,
                        shared_ptr<IcebergTableSchema> new_schema) {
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
IcebergColumnDefinition &ResolveColumn(T &alter_table_info, const shared_ptr<IcebergTableSchema> &new_schema) {
	auto &column_name = alter_table_info.column_path[0];

	auto column_p = new_schema->GetMutableFromPath({column_name}, nullptr);
	if (!column_p) {
		throw BinderException("Binder Error: Table \"%s\" does not have a column with name \"%s\"",
		                      alter_table_info.GetAlterEntryData().GetQualifiedName().ToString(), column_name);
	}
	auto &column = *column_p;
	return column;
}

void IcebergSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type == AlterType::ALTER_VIEW) {
		throw NotImplementedException("ALTER VIEW is not supported in Iceberg catalogs");
	}
	auto &irc_transaction = GetICTransaction(transaction);
	auto &context = transaction.GetContext();

	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(info.GetQualifiedName().Name()));
	auto catalog_entry = tables.GetEntry(context, lookup);
	if (!catalog_entry) {
		if (tables.GetViewEntry(context, info.GetQualifiedName().Name().GetIdentifierName())) {
			throw NotImplementedException("ALTER VIEW is not supported in Iceberg catalogs");
		}
		throw CatalogException("Table with name %s does not exist!", info.GetQualifiedName().Name());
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
					throw CatalogException("Table with name \"%s\" already exists!", new_name.GetIdentifierName());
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
			throw CatalogException("Column with name '%s' does not exist on the table '%s', COMMENT ON COLUMN failed",
			                       comment_info.column_name.GetIdentifierName(), table_entry.name.GetIdentifierName());
		}

		auto &column = *column_p;
		column.doc = std::nullopt;
		if (!comment_info.comment_value.IsNull()) {
			column.doc = comment_info.comment_value.GetValue<string>();
		}

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}

	if (info.type != AlterType::ALTER_TABLE) {
		throw NotImplementedException("Only ALTER TABLE is supported for Iceberg");
	}
	auto &alter_table_info = info.Cast<AlterTableInfo>();

	switch (alter_table_info.alter_table_type) {
	case AlterTableType::SET_PARTITIONED_BY: {
		auto &partition_info = alter_table_info.Cast<SetPartitionedByInfo>();
		if (updated_table.table_metadata.iceberg_version < 2) {
			throw NotImplementedException("Partition evolution on Iceberg V%d tables",
			                              updated_table.table_metadata.iceberg_version);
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
			throw NotImplementedException("ADD COLUMN for Nested Types not supported for Iceberg tables");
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
			throw InvalidConfigurationException("No last_column_id when trying to ADD COLUMN %s",
			                                    add_column_info.GetQualifiedName().Name());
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
			throw NotImplementedException("CASCADE is not implemented for Iceberg table DROP COLUMN");
		}

		optional_idx column_id;
		auto new_schema = current_schema.RemoveColumn(to_remove_column.GetIdentifierName(), column_id);
		const bool column_exists = column_id.IsValid();
		if (!column_exists) {
			if (!remove_column_info.if_column_exists) {
				throw CatalogException(
				    "Attempted to drop column '%s' from table '%s', but no column by this name exists "
				    "in the current schema (id: %d)",
				    to_remove_column.GetIdentifierName(), table_entry.name.GetIdentifierName(),
				    current_schema.schema_id);
			}
			//! Column doesn't exist, just return
			return;
		}

		auto &partition_spec = updated_table.table_metadata.GetLatestPartitionSpec();
		auto partition_field = partition_spec.TryGetFieldBySourceId(column_id.GetIndex());
		if (partition_field) {
			throw CatalogException(
			    "Can't drop column '%s' as it is referenced by the current partition spec's field: '%s' (field id: %d)",
			    to_remove_column.GetIdentifierName(), partition_field->GetPartitionSpecFieldName(),
			    partition_field->partition_field_id);
		}
		ThrowIfColumnReferencedBySortOrder(updated_table.table_metadata, column_id.GetIndex(),
		                                   to_remove_column.GetIdentifierName(), "drop");

		if (new_schema->columns.empty()) {
			throw CatalogException("Cannot drop column: table '%s' only has one column remaining!",
			                       table_entry.name.GetIdentifierName());
		}

		IntroduceNewSchema(updated_table, transaction_data, new_schema);

		return;
	}
	case AlterTableType::ALTER_COLUMN_TYPE: {
		auto &change_type_info = alter_table_info.Cast<ChangeColumnTypeInfo>();

		auto new_schema = current_schema.Copy();

		if (change_type_info.expression->GetExpressionType() != ExpressionType::OPERATOR_CAST) {
			throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
		}
		auto &cast = change_type_info.expression->Cast<CastExpression>();
		if (cast.Child().GetExpressionType() != ExpressionType::COLUMN_REF || cast.IsTryCast()) {
			throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
		}
		auto &column_path = cast.Child().Cast<ColumnRefExpression>().ColumnNames();
		if (column_path != change_type_info.column_path) {
			throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
		}
		auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
		if (!column_p) {
			throw BinderException("Table \"%s\" does not have a column with name \"%s\"",
			                      table_entry.name.GetIdentifierName(),
			                      StringUtil::Join(IdentifiersToStrings(column_path), "."));
		}
		auto &column = *column_p;
		VerifySchemaEvolution(updated_table.table_metadata, column, change_type_info.target_type);
		if (column.type.id() == LogicalTypeId::SQLNULL) {
			// Preserve the existing field ID, but allocate fresh IDs for any new nested fields.
			auto &last_column_id = updated_table.table_metadata.last_column_id;
			if (!last_column_id.IsValid()) {
				throw InvalidConfigurationException("No last_column_id when evolving UNKNOWN column %s", column.name);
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
				column.initial_default = make_uniq<Value>(column.type);
			}
			if (column.write_default) {
				column.write_default = make_uniq<Value>(column.type);
			}
		}
		column.type = change_type_info.target_type;
		column.RewriteType();

		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	case AlterTableType::SET_NOT_NULL: {
		// Column integrity is not transactionally guaranteed by Iceberg catalogs during SET NOT NULL
		throw InvalidInputException("Cannot change nullable column to non-nullable");
	}
	case AlterTableType::DROP_NOT_NULL: {
		auto &drop_not_null_info = alter_table_info.Cast<DropNotNullInfo>();
		if (drop_not_null_info.column_path.size() > 1) {
			throw NotImplementedException("Dropping a NOT NULL constraint on a nested field is not yet supported");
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
			throw BinderException("Column with name '%s' does not exist on the table '%s', RENAME COLUMN failed",
			                      column_name.GetIdentifierName(), table_entry.name.GetIdentifierName());
		}
		auto collision_column_p = new_schema->GetMutableFromPath({new_name}, nullptr);
		if (collision_column_p) {
			throw BinderException("Column with name '%s' already exists on the table '%s', RENAME COLUMN failed",
			                      new_name.GetIdentifierName(), table_entry.name.GetIdentifierName());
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
		case_insensitive_map_t<string> new_properties;

		for (auto &option : set_options_info.table_options) {
			auto &key = option.first;
			auto expr_copy = option.second->Copy();
			auto bound_expr = property_binder.Bind(expr_copy);
			if (bound_expr->HasParameter()) {
				throw ParameterNotResolvedException();
			}
			auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
			if (val.IsNull()) {
				throw BinderException("NULL is not supported as a valid option for '%s'", key);
			}

			if (StringUtil::CIEquals(key, "format-version")) {
				auto casted_val = val.DefaultTryCastAs(LogicalType::INTEGER, nullptr, true);
				if (!casted_val) {
					throw InvalidInputException("Can't cast 'format-version' property (%s) to INTEGER", val.ToString());
				}
				new_format_version = casted_val->GetValue<int32_t>();
			} else {
				auto casted_val = val.DefaultTryCastAs(LogicalType::VARCHAR, nullptr, true);
				if (!casted_val) {
					throw InvalidInputException("Can't cast '%s' property (%s) to VARCHAR", key, val.ToString());
				}
				new_properties[key] = casted_val->GetValue<string>();
			}
		}

		if (new_format_version.IsValid()) {
			auto current_version = updated_table.table_metadata.iceberg_version;
			if ((int32_t)new_format_version.GetIndex() < current_version) {
				throw InvalidInputException("Cannot downgrade format-version from %d to %d", current_version,
				                            new_format_version.GetIndex());
			}
			if ((int32_t)new_format_version.GetIndex() > MAX_ICEBERG_FORMAT_VERSION) {
				throw InvalidInputException("Cannot upgrade format-version to %d, the highest supported version is %d",
				                            new_format_version.GetIndex(), MAX_ICEBERG_FORMAT_VERSION);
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

		vector<string> properties_to_remove(reset_options_info.table_options.begin(),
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
			throw NotImplementedException("Setting a default value on a nested field is not yet supported");
		}
		auto &column_name = set_default_info.column_path[0];
		auto &expression = set_default_info.expression;

		auto new_schema = current_schema.Copy();

		auto column_p = new_schema->GetMutableFromPath({column_name}, nullptr);
		if (!column_p) {
			throw BinderException("Binder Error: Table \"%s\" does not have a column with name \"%s\"",
			                      table_entry.name.GetIdentifierName(), column_name.GetIdentifierName());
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
			throw CatalogException(
			    "The parent column ('%s') does not exist on the table '%s', ADD COLUMN failed to add a new field",
			    StringUtil::Join(IdentifiersToStrings(parent_path), "."), table_entry.name.GetIdentifierName());
		}
		auto &parent = *parent_p;

		auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
		if (column_p) {
			if (if_field_not_exists) {
				return;
			}
			throw CatalogException(
			    "The column ('%s') already exists on the table '%s', ADD COLUMN failed to add a new field",
			    StringUtil::Join(IdentifiersToStrings(column_path), "."), table_entry.name.GetIdentifierName());
		}

		if (parent.type.id() != LogicalTypeId::STRUCT) {
			throw CatalogException("Can't add field '%s' to column '%s', because the parent is not a struct (type: %s)",
			                       new_field.GetName().GetIdentifierName(),
			                       StringUtil::Join(IdentifiersToStrings(parent_path), "."), parent.type.ToString());
		}

		auto &last_column_id = updated_table.table_metadata.last_column_id;
		if (!last_column_id.IsValid()) {
			throw InvalidConfigurationException("No last_column_id when trying to ADD COLUMN %s",
			                                    StringUtil::Join(IdentifiersToStrings(column_path), "."));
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
			throw CatalogException("The column ('%s') doesn't exist on the table '%s', RENAME COLUMN failed",
			                       StringUtil::Join(IdentifiersToStrings(column_path), "."),
			                       table_entry.name.GetIdentifierName());
		}

		auto parent_path = column_path;
		parent_path.pop_back();
		auto parent = new_schema->GetMutableFromPath(parent_path, nullptr);
		if (parent->type.id() != LogicalTypeId::STRUCT) {
			throw CatalogException("Cannot rename field %s from column %s - can only rename fields inside a struct",
			                       column_path.back(), column_path.front());
		}

		auto new_path = column_path;
		new_path.pop_back();
		new_path.emplace_back(new_name.GetIdentifierName());

		auto existing_column = new_schema->GetMutableFromPath(new_path, nullptr);
		if (existing_column) {
			throw CatalogException(
			    "The column ('%s') already exists on the table '%s', RENAME COLUMN failed to rename the field",
			    StringUtil::Join(IdentifiersToStrings(new_path), "."), table_entry.name.GetIdentifierName());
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
			throw NotImplementedException("DROP COLUMN with CASCADE is not implemented for Iceberg tables");
		}

		auto parent_p = new_schema->GetMutableFromPath(parent_path, nullptr);
		if (!parent_p) {
			if (if_column_exists) {
				return;
			}
			throw CatalogException(
			    "The column ('%s') doesnt exist on the table '%s', DROP COLUMN failed to remove the field",
			    StringUtil::Join(IdentifiersToStrings(column_path), "."), table_entry.name.GetIdentifierName());
		}
		auto &parent = *parent_p;
		auto child = parent.GetChild(column_path.back().GetIdentifierName());
		if (!child) {
			if (if_column_exists) {
				return;
			}
			throw CatalogException(
			    "The column ('%s') doesnt exist on the table '%s', DROP COLUMN failed to remove the field",
			    StringUtil::Join(IdentifiersToStrings(column_path), "."), table_entry.name.GetIdentifierName());
		}
		if (parent.type.id() != LogicalTypeId::STRUCT) {
			throw CatalogException("Cannot drop field %s from column %s - it's not a struct", column_path.back(),
			                       column_path.front());
		}

		if (parent.GetChildCount() == 1) {
			throw CatalogException("Can't drop field '%s' because it's the last field of the STRUCT!",
			                       StringUtil::Join(IdentifiersToStrings(column_path), "."));
		}
		parent.RemoveChild(child->name);
		IntroduceNewSchema(updated_table, transaction_data, new_schema);
		return;
	}
	default: {
		throw NotImplementedException("Alter table type not supported: %s",
		                              EnumUtil::ToString(alter_table_info.alter_table_type));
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
	throw NotImplementedException("Scan without context not supported");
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
		throw InternalException("Type not supported for GetCatalogSet");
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
		throw HTTPException(StringUtil::Format("GetNamespace endpoint returned response code %s with message \"%s\"",
		                                       EnumUtil::ToString(get_namespace_result.status_),
		                                       get_namespace_result.error_->_error.message));
	}

	if (auto &properties = get_namespace_result.result_->properties) {
		schema_info.properties = *properties;
	}
	schema_info.properties_loaded = true;
	// TODO: eventually set up caching for this response?
};

} // namespace duckdb

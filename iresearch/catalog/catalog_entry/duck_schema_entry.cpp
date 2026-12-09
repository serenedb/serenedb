#include "iresearch/catalog/catalog_entry/duck_schema_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/dependency_manager.hpp"

#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/collate_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/coordinate_system_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/duck_index_entry.hpp"
#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/pragma_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "iresearch/catalog/default/default_coordinate_systems.hpp"
#include "iresearch/catalog/default/default_functions.hpp"
#include "iresearch/catalog/default/default_table_functions.hpp"
#include "iresearch/catalog/default/default_types.hpp"
#include "iresearch/catalog/default/default_views.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_aggregate_function_info.hpp"
#include "iresearch/parser/parsed_data/create_collation_info.hpp"
#include "iresearch/parser/parsed_data/create_copy_function_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_pragma_function_info.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_function_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/storage/data_table.hpp"
#include "iresearch/transaction/duck_transaction.hpp"
#include "iresearch/transaction/local_storage.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/parser/parsed_data/create_window_function_info.hpp"

namespace duckdb {

static void FindForeignKeyInformation(CatalogTransaction transaction, TableCatalogEntry &table,
                                      AlterForeignKeyType alter_fk_type,
                                      vector<unique_ptr<AlterForeignKeyInfo>> &fk_arrays,
                                      const string &constraint_name = string()) {
	auto &constraints = table.GetConstraints();
	auto &name = table.name;
	for (idx_t i = 0; i < constraints.size(); i++) {
		auto &cond = constraints[i];
		if (cond->type != ConstraintType::FOREIGN_KEY ||
		    (!constraint_name.empty() && cond->constraint_name != constraint_name)) {
			continue;
		}
		auto &fk = cond->Cast<ForeignKeyConstraint>();
		if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE) {
			// the referenced table lives in the same (possibly nested) schema as this table
			AlterEntryData alter_data(QualifiedName::FromCatalogSchema(table.ParentCatalog().GetName(),
			                                                           table.ParentSchemaPath(transaction),
			                                                           fk.info.table),
			                          OnEntryNotFound::THROW_EXCEPTION);
			fk_arrays.push_back(make_uniq<AlterForeignKeyInfo>(std::move(alter_data), name, fk.pk_columns,
			                                                   fk.fk_columns, fk.info.pk_keys, fk.info.fk_keys,
			                                                   alter_fk_type));
		} else if (fk.info.type == ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE &&
		           alter_fk_type == AlterForeignKeyType::AFT_DELETE) {
			throw CatalogException("Could not drop the table because this table is main key table of the table %s",
			                       fk.info.table);
		}
	}
}

DuckSchemaSets::DuckSchemaSets(Catalog &catalog, DuckSchemaEntry &schema)
    : schemas(catalog),
      tables(catalog, catalog.IsSystemCatalog() ? make_uniq<DefaultViewGenerator>(catalog, schema) : nullptr),
      indexes(catalog),
      table_functions(catalog,
                      catalog.IsSystemCatalog() ? make_uniq<DefaultTableFunctionGenerator>(catalog, schema) : nullptr),
      copy_functions(catalog), pragma_functions(catalog),
      functions(catalog, catalog.IsSystemCatalog() ? make_uniq<DefaultFunctionGenerator>(catalog, schema) : nullptr),
      sequences(catalog), collations(catalog),
      types(catalog, schema.internal ? make_uniq<DefaultTypeGenerator>(catalog, schema) : nullptr),
      coordinate_systems(
          catalog, catalog.IsSystemCatalog() ? make_uniq<DefaultCoordinateSystemGenerator>(catalog, schema) : nullptr) {
}

DuckSchemaEntry::DuckSchemaEntry(Catalog &catalog, CreateSchemaInfo &info,
                                 optional_ptr<SchemaCatalogEntry> parent_schema_p,
                                 shared_ptr<SchemaInfo> inherited_info, shared_ptr<DuckSchemaSets> inherited_sets)
    : SchemaCatalogEntry(catalog, info, parent_schema_p, std::move(inherited_info)), sets(std::move(inherited_sets)) {
	if (!sets) {
		sets = make_shared_ptr<DuckSchemaSets>(catalog, *this);
	}
}

unique_ptr<CatalogEntry> DuckSchemaEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateSchemaInfo>();
	return make_uniq<DuckSchemaEntry>(catalog, cast_info, nullptr, schema_info, sets);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	LogicalDependencyList dependencies;
	dependencies.AddDependency(*this);
	auto entry = make_uniq<DuckSchemaEntry>(catalog, info, *this);
	auto result = entry.get();
	if (!GetCatalogSet(CatalogType::SCHEMA_ENTRY)
	         .CreateEntry(transaction, info.SchemaName(), std::move(entry), dependencies)) {
		return nullptr;
	}
	return result;
}

optional_ptr<CatalogEntry> DuckSchemaEntry::AddEntryInternal(CatalogTransaction transaction,
                                                             unique_ptr<StandardEntry> entry,
                                                             OnCreateConflict on_conflict,
                                                             LogicalDependencyList dependencies) {
	auto entry_name = entry->name;
	auto entry_type = entry->type;
	auto result = entry.get();

	if (transaction.context) {
		auto &meta = MetaTransaction::Get(transaction.GetContext());
		auto modified_database = meta.ModifiedDatabase();
		auto &db = ParentCatalog().GetAttached();
		if (!db.IsTemporary() && !db.IsSystem()) {
			auto db_transaction = meta.TryGetTransaction(db);
			if (!modified_database || !db_transaction || db_transaction->IsReadOnly()) {
				throw InternalException(
				    "DuckSchemaEntry::AddEntryInternal called but this database is not marked as modified");
			}
		}
	}
	// first find the set for this entry
	auto &set = GetCatalogSet(entry_type);
	dependencies.AddDependency(*this);
	if (on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		auto old_entry = set.GetEntry(transaction, entry_name);
		if (old_entry) {
			return nullptr;
		}
	}

	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		// CREATE OR REPLACE: first try to drop the entry
		auto old_entry = set.GetEntry(transaction, entry_name);
		if (old_entry) {
			if (dependencies.Contains(*old_entry)) {
				throw CatalogException("CREATE OR REPLACE is not allowed to depend on itself");
			}
			if (old_entry->type != entry_type) {
				throw CatalogException("Existing object %s is of type %s, trying to replace with type %s", entry_name,
				                       CatalogTypeToString(old_entry->type), CatalogTypeToString(entry_type));
			}
			(void)DropEntryInternal(transaction, *old_entry, entry_name, false, entry->internal);
		}
	}
	auto &dependency_manager = *catalog.GetDependencyManager();
	LogicalDependencyList resolved;
	for (auto dependency : entry->dependencies.Set()) {
		if (!dependency.oid && dependency.catalog == catalog.GetName()) {
			if (auto subject = dependency_manager.LookupEntry(transaction, dependency)) {
				dependency.oid = subject->oid;
			}
		}
		resolved.AddDependency(dependency);
	}
	entry->dependencies = std::move(resolved);
	// now try to add the entry
	if (!set.CreateEntry(transaction, entry_name, std::move(entry), dependencies)) {
		// entry already exists!
		if (on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
			auto existing_entry = set.GetEntry(transaction, entry_name);
			auto existing_type = existing_entry ? existing_entry->type : entry_type;
			throw CatalogException::EntryAlreadyExists(existing_type, entry_name);
		} else {
			return nullptr;
		}
	}
	for (auto &dependency : dependencies.Set()) {
		if (!dependency.owned_by) {
			continue;
		}
		auto owned = dependency_manager.LookupEntry(transaction, dependency);
		if (!owned) {
			throw CatalogException::MissingEntry(dependency.entry.type, dependency.entry.name, string());
		}
		dependency_manager.AddOwnership(transaction, *result, *owned);
	}
	return result;
}

bool DuckSchemaEntry::DropEntryInternal(CatalogTransaction transaction, CatalogEntry &entry, const Identifier &name,
                                        bool cascade, bool allow_drop_internal) {
	vector<unique_ptr<AlterForeignKeyInfo>> fk_arrays;
	if (entry.type == CatalogType::TABLE_ENTRY) {
		// if there is a foreign key constraint, get that information
		FindForeignKeyInformation(transaction, entry.Cast<TableCatalogEntry>(), AlterForeignKeyType::AFT_DELETE,
		                          fk_arrays);
	}

	OnDropEntry(transaction, entry);
	auto &set = GetCatalogSet(entry.type);
	if (!set.DropEntry(transaction, name, cascade, allow_drop_internal)) {
		return false;
	}

	// remove the foreign key constraint in main key table if main key table's name is valid
	for (auto &fk_info : fk_arrays) {
		Alter(transaction, *fk_info);
	}
	return true;
}

struct SerialSequence {
	reference<SequenceCatalogEntry> sequence;
	Identifier column;
};

static vector<SerialSequence> CreateSerialSequences(CatalogTransaction transaction, DuckSchemaEntry &schema,
                                                    BoundCreateTableInfo &info) {
	vector<SerialSequence> created;
	auto &table = info.Base();
	if (info.serial_sequences.empty()) {
		return created;
	}
	for (auto &serial : info.serial_sequences) {
		CreateSequenceInfo sequence_info;
		sequence_info.SetQualifiedName(schema.GetQualifiedName(serial.name));
		sequence_info.temporary = table.temporary;
		sequence_info.max_value =
		    Value::MaximumValue(table.columns.GetColumn(serial.column).Type()).GetValue<int64_t>();
		sequence_info.permissions = std::move(serial.permissions);
		auto &sequence = schema.CreateSequence(transaction, sequence_info)->Cast<SequenceCatalogEntry>();
		created.push_back(SerialSequence {sequence, serial.column});
		LogicalDependency dependency(sequence);
		dependency.owned_by = true;
		table.dependencies.AddDependency(dependency);
	}
	return created;
}

static bool SkipsTakenName(DuckSchemaEntry &schema, CatalogTransaction transaction, CatalogType type,
                           OnCreateConflict on_conflict, const Identifier &name) {
	return on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT &&
	       schema.GetCatalogSet(type).GetEntry(transaction, name);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
	if (SkipsTakenName(*this, transaction, CatalogType::TABLE_ENTRY, info.Base().on_conflict,
	                   info.Base().GetTableName())) {
		return nullptr;
	}
	auto serial_sequences = CreateSerialSequences(transaction, *this, info);
	auto table = make_uniq<DuckTableEntry>(catalog, *this, info);
	for (auto &serial : serial_sequences) {
		const auto column = table->GetColumn(serial.column).CatalogOid();
		if (column) {
			serial.sequence.get().owner_column = column;
		}
	}
	auto &dependencies = info.Base().dependencies;

	vector<unique_ptr<AlterForeignKeyInfo>> fk_arrays;
	FindForeignKeyInformation(transaction, *table, AlterForeignKeyType::AFT_ADD, fk_arrays);
	for (idx_t i = 0; i < fk_arrays.size(); i++) {
		auto &fk_info = *fk_arrays[i];
		auto &set = GetCatalogSet(CatalogType::TABLE_ENTRY);
		dependencies.AddDependency(*set.GetEntry(transaction, fk_info.GetQualifiedName().Name()));
	}
	for (auto &dep : dependencies.Set()) {
		table->dependencies.AddDependency(dep);
	}

	auto entry = AddEntryInternal(transaction, std::move(table), info.Base().on_conflict, dependencies);
	if (!entry) {
		return nullptr;
	}

	// add a foreign key constraint in main key table if there is a foreign key constraint
	for (auto &fk_info : fk_arrays) {
		Alter(transaction, *fk_info);
	}

	return entry;
}

static bool AlterExistingEntry(DuckSchemaEntry &schema, CatalogTransaction transaction, CreateInfo &info,
                               const Identifier &name) {
	if (info.on_conflict != OnCreateConflict::ALTER_ON_CONFLICT) {
		return false;
	}
	auto current_entry = schema.GetCatalogSet(info.type).GetEntry(transaction, name);
	if (!current_entry) {
		return false;
	}
	if (current_entry->type != info.type) {
		throw CatalogException("Existing object %s is of type %s, trying to replace with type %s", name,
		                       CatalogTypeToString(current_entry->type), CatalogTypeToString(info.type));
	}
	info.dependencies.AddDependency(schema);
	auto alter_info = info.GetAlterInfo();
	schema.Alter(transaction, *alter_info);
	return true;
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) {
	if (AlterExistingEntry(*this, transaction, info, info.GetFunctionName())) {
		return nullptr;
	}
	unique_ptr<StandardEntry> function;
	switch (info.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		function = make_uniq_base<StandardEntry, ScalarFunctionCatalogEntry>(catalog, *this,
		                                                                     info.Cast<CreateScalarFunctionInfo>());
		break;
	case CatalogType::TABLE_FUNCTION_ENTRY:
		function = make_uniq_base<StandardEntry, TableFunctionCatalogEntry>(catalog, *this,
		                                                                    info.Cast<CreateTableFunctionInfo>());
		break;
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		function = MacroCatalogEntry::Create(catalog, *this, info.Cast<CreateMacroInfo>());
		break;
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		D_ASSERT(info.type == CatalogType::AGGREGATE_FUNCTION_ENTRY);
		// create an aggregate function
		function = make_uniq_base<StandardEntry, AggregateFunctionCatalogEntry>(
		    catalog, *this, info.Cast<CreateAggregateFunctionInfo>());
		break;
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		D_ASSERT(info.type == CatalogType::WINDOW_FUNCTION_ENTRY);
		// create a window function
		function = make_uniq_base<StandardEntry, WindowFunctionCatalogEntry>(catalog, *this,
		                                                                     info.Cast<CreateWindowFunctionInfo>());
		break;
	default:
		throw InternalException("Unknown function type \"%s\"", CatalogTypeToString(info.type));
	}
	function->internal = info.internal;
	return AddEntry(transaction, std::move(function), info.on_conflict);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::AddEntry(CatalogTransaction transaction, unique_ptr<StandardEntry> entry,
                                                     OnCreateConflict on_conflict) {
	LogicalDependencyList dependencies = entry->dependencies;
	return AddEntryInternal(transaction, std::move(entry), on_conflict, dependencies);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) {
	auto sequence = make_uniq<SequenceCatalogEntry>(catalog, *this, info);
	auto result = AddEntry(transaction, std::move(sequence), info.on_conflict);
	if (result && !info.owned_by.empty()) {
		ChangeOwnershipInfo ownership(CatalogType::SEQUENCE_ENTRY,
		                              AlterEntryData(GetQualifiedName(result->name), OnEntryNotFound::THROW_EXCEPTION),
		                              Identifier(), Identifier());
		ownership.owner_path = info.owned_by;
		auto owner_end = info.serial ? info.owned_by.end() - 1 : info.owned_by.end();
		auto owner = QualifiedName(vector<Identifier>(info.owned_by.begin(), owner_end - 1), *(owner_end - 1));
		ownership.owner_schema = owner.Schema().empty() ? name : owner.Schema();
		ownership.owner_name = owner.Name();
		Alter(transaction, ownership);
	}
	return result;
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	if (SkipsTakenName(*this, transaction, CatalogType::TYPE_ENTRY, info.on_conflict, info.GetQualifiedName().Name())) {
		return nullptr;
	}
	auto type_entry = make_uniq<TypeCatalogEntry>(catalog, *this, info);
	return AddEntry(transaction, std::move(type_entry), info.on_conflict);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	if (AlterExistingEntry(*this, transaction, info, info.GetViewName())) {
		return nullptr;
	}
	auto view = make_uniq<ViewCatalogEntry>(catalog, *this, info);
	return AddEntry(transaction, std::move(view), info.on_conflict);
}

static bool IndexNameIsUnique(CatalogTransaction transaction, DuckSchemaEntry &schema, const CreateIndexInfo &info,
                              TableCatalogEntry &table) {
	optional_ptr<const unordered_set<idx_t>> dropped;
	if (transaction.transaction) {
		dropped = &LocalStorage::Get(transaction.transaction->Cast<DuckTransaction>()).DroppedIndexes();
	}
	optional_idx replaced;
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		auto entry = schema.GetCatalogSet(CatalogType::INDEX_ENTRY).GetEntry(transaction, info.GetIndexName());
		if (entry) {
			replaced = entry->oid;
		}
	}
	return table.GetStorage().IndexNameIsUnique(info.GetIndexName().GetIdentifierName(), dropped, replaced);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                        TableCatalogEntry &table) {
	if (!info.tablespace.empty()) {
		throw CatalogException("TABLESPACE is not supported for indexes in a %s catalog", catalog.GetCatalogType());
	}
	if (SkipsTakenName(*this, transaction, CatalogType::INDEX_ENTRY, info.on_conflict, info.GetIndexName())) {
		return nullptr;
	}
	info.table_oid = table.oid;
	// indexes do not require CASCADE to be dropped, they are simply always dropped along with the table
	info.dependencies.AddDependency(table, DependencyDependentFlags());

	// currently, we can not alter PK/FK/UNIQUE constraints
	// concurrency-safe name checks against other INDEX catalog entries happens in the catalog
	if (info.on_conflict != OnCreateConflict::IGNORE_ON_CONFLICT &&
	    !IndexNameIsUnique(transaction, *this, info, table)) {
		throw CatalogException("An index with the name " + info.GetIndexName() + " already exists!");
	}

	auto index = make_uniq<DuckIndexEntry>(catalog, *this, info, table);
	auto dependencies = index->dependencies;
	return AddEntryInternal(transaction, std::move(index), info.on_conflict, dependencies);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) {
	auto collation = make_uniq<CollateCatalogEntry>(catalog, *this, info);
	collation->internal = info.internal;
	return AddEntry(transaction, std::move(collation), info.on_conflict);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateCoordinateSystem(CatalogTransaction transaction,
                                                                   CreateCoordinateSystemInfo &info) {
	auto coordinate_system = make_uniq<CoordinateSystemCatalogEntry>(catalog, *this, info);
	coordinate_system->internal = info.internal;
	return AddEntry(transaction, std::move(coordinate_system), info.on_conflict);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                CreateTableFunctionInfo &info) {
	auto table_function = make_uniq<TableFunctionCatalogEntry>(catalog, *this, info);
	table_function->internal = info.internal;
	return AddEntry(transaction, std::move(table_function), info.on_conflict);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                               CreateCopyFunctionInfo &info) {
	auto copy_function = make_uniq<CopyFunctionCatalogEntry>(catalog, *this, info);
	copy_function->internal = info.internal;
	return AddEntry(transaction, std::move(copy_function), info.on_conflict);
}

optional_ptr<CatalogEntry> DuckSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                 CreatePragmaFunctionInfo &info) {
	auto pragma_function = make_uniq<PragmaFunctionCatalogEntry>(catalog, *this, info);
	pragma_function->internal = info.internal;
	return AddEntry(transaction, std::move(pragma_function), info.on_conflict);
}

static void MoveAlong(DuckSchemaEntry &schema, CatalogTransaction transaction, const catalog_entry_vector_t &entries,
                      AlterInfo &info) {
	for (auto &part : entries) {
		auto &entry = part.get();
		D_ASSERT(entry.ParentSchema(transaction).GetSchemaInfo() == schema.GetSchemaInfo());
		schema.GetCatalogSet(entry.type).AlterEntry(transaction, entry.name, info);
	}
}

void DuckSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	CatalogType type = info.GetCatalogType();

	if (info.type == AlterType::ALTER_SCALAR_FUNCTION &&
	    info.Cast<AlterScalarFunctionInfo>().alter_scalar_function_type ==
	        AlterScalarFunctionType::RENAME_SCALAR_FUNCTION) {
		auto &name = info.GetQualifiedName().Name();
		for (auto kind : {CatalogType::SCALAR_FUNCTION_ENTRY, CatalogType::TABLE_MACRO_ENTRY}) {
			auto &kind_set = GetCatalogSet(kind);
			if (kind_set.GetEntry(transaction, name)) {
				if (!kind_set.AlterEntry(transaction, name, info) &&
				    info.if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
					throw CatalogException::MissingEntry(CatalogType::MACRO_ENTRY, name, string());
				}
				return;
			}
		}
		if (info.if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw CatalogException::MissingEntry(CatalogType::MACRO_ENTRY, name, string());
		}
		return;
	}

	const auto new_schema = info.GetNewSchema();
	if (new_schema && catalog.GetSchema(transaction, *new_schema).GetSchemaInfo() == GetSchemaInfo()) {
		return;
	}

	auto &set = GetCatalogSet(type);
	if (info.type == AlterType::CHANGE_OWNERSHIP) {
		if (!set.AlterEntry(transaction, info.GetQualifiedName().Name(), info) ||
		    !set.AlterOwnership(transaction, info.Cast<ChangeOwnershipInfo>())) {
			throw CatalogException("Couldn't change ownership!");
		}
	} else {
		auto &name = info.GetQualifiedName().Name();
		vector<unique_ptr<AlterForeignKeyInfo>> fk_arrays;
		if (info.type == AlterType::ALTER_TABLE &&
		    info.Cast<AlterTableInfo>().alter_table_type == AlterTableType::DROP_CONSTRAINT) {
			auto entry = set.GetEntry(transaction, name);
			if (entry && entry->type == CatalogType::TABLE_ENTRY) {
				FindForeignKeyInformation(transaction, entry->Cast<TableCatalogEntry>(),
				                          AlterForeignKeyType::AFT_DELETE, fk_arrays,
				                          info.Cast<DropConstraintInfo>().constraint_name);
			}
		}
		auto previous = (type == CatalogType::TABLE_ENTRY || new_schema) && transaction.transaction
		                    ? set.GetEntry(transaction, name)
		                    : nullptr;
		catalog_entry_vector_t following;
		if (previous && new_schema) {
			MoveAlong(*this, transaction, catalog.GetDependencyManager()->OwnedEntries(transaction, *previous), info);
			following = catalog.GetDependencyManager()->FollowingDependents(transaction, *previous);
		}
		if (!set.AlterEntry(transaction, name, info)) {
			throw CatalogException::MissingEntry(type, name, string());
		}
		MoveAlong(*this, transaction, following, info);
		if (previous && previous->type == CatalogType::TABLE_ENTRY) {
			auto new_name = info.GetNewName();
			auto current = set.GetEntry(transaction, new_name ? *new_name : name);
			if (current && current.get() != previous.get()) {
				current->Cast<DuckTableEntry>().AlterDependentIndexes(transaction, previous->Cast<DuckTableEntry>());
			}
		}
		// Detaching a foreign-key pair must also remove the dependency edge
		// registered at CREATE, or the referenced (main-key) table stays undroppable.
		if (info.type == AlterType::ALTER_TABLE &&
		    info.Cast<AlterTableInfo>().alter_table_type == AlterTableType::FOREIGN_KEY_CONSTRAINT) {
			auto &fk_info = info.Cast<AlterForeignKeyInfo>();
			if (fk_info.type == AlterForeignKeyType::AFT_DELETE) {
				auto altered = set.GetEntry(transaction, name);
				auto other = set.GetEntry(transaction, fk_info.fk_table);
				auto dependency_manager = catalog.GetDependencyManager();
				if (altered && other && dependency_manager) {
					dependency_manager->RemoveDependencyBetween(transaction, *altered, *other);
					dependency_manager->RemoveDependencyBetween(transaction, *other, *altered);
				}
			}
		}
		for (auto &fk_array : fk_arrays) {
			Alter(transaction, *fk_array);
		}
	}
}

void DuckSchemaEntry::Scan(ClientContext &context, CatalogType type,
                           const std::function<void(CatalogEntry &)> &callback) {
	Scan(GetCatalogTransaction(context), type, callback);
}

void DuckSchemaEntry::Scan(CatalogTransaction transaction, CatalogType type,
                           const std::function<void(CatalogEntry &)> &callback) {
	GetCatalogSet(type).Scan(transaction, callback);
}

void DuckSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	auto &set = GetCatalogSet(type);
	set.Scan(callback);
}

void DuckSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	if (info.type == CatalogType::TRIGGER_ENTRY) {
		throw InternalException("Triggers should be dropped through their table, not through the schema");
	}
	auto &set = GetCatalogSet(info.type);

	// first find the entry
	auto transaction = GetCatalogTransaction(context);
	auto existing_entry = set.GetEntry(transaction, info.GetQualifiedName().Name());
	if (!existing_entry) {
		throw InternalException("Failed to drop entry %s - entry could not be found", info.GetQualifiedName().Name());
	}
	if (existing_entry->type != info.type) {
		throw CatalogException("Existing object %s is of type %s, trying to drop type %s",
		                       info.GetQualifiedName().Name(), CatalogTypeToString(existing_entry->type),
		                       CatalogTypeToString(info.type));
	}
	if (info.has_func_args) {
		auto &macro = existing_entry->Cast<MacroCatalogEntry>();
		auto create_info = macro.GetInfo();
		auto &macros = create_info->Cast<CreateMacroInfo>().macros;
		auto overload = std::find_if(macros.begin(), macros.end(), [&](const unique_ptr<MacroFunction> &function) {
			return macro.OverloadOid(*function) == info.overload_oid;
		});
		if (overload == macros.end()) {
			if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
				return;
			}
			throw CatalogException("function %s(%s) does not exist", info.GetQualifiedName().Name().GetIdentifierName(),
			                       MacroFunction::ParameterTypesToString(info.func_parameters));
		}
		if (macros.size() > 1) {
			macros.erase(overload);
			create_info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
			CreateFunction(transaction, create_info->Cast<CreateFunctionInfo>());
			return;
		}
	}

	if (!DropEntryInternal(transaction, *existing_entry, info.GetQualifiedName().Name(), info.cascade,
	                       info.allow_drop_internal)) {
		throw InternalException("Could not drop element because of an internal error");
	}
}

void DuckSchemaEntry::OnDropEntry(CatalogTransaction transaction, CatalogEntry &entry) {
	if (!transaction.transaction) {
		return;
	}
	if (entry.type == CatalogType::INDEX_ENTRY) {
		auto &index = entry.Cast<IndexCatalogEntry>();
		auto table = GetCatalogSet(CatalogType::TABLE_ENTRY).GetEntry(transaction, index.GetTableName());
		if (!table || table->type != CatalogType::TABLE_ENTRY) {
			return;
		}
		auto &local_storage = LocalStorage::Get(transaction.transaction->Cast<DuckTransaction>());
		local_storage.DropIndex(table->Cast<TableCatalogEntry>().GetStorage(), index.oid);
		return;
	}
	if (entry.type != CatalogType::TABLE_ENTRY) {
		return;
	}
	// if we have transaction local insertions for this table - clear them
	auto &table_entry = entry.Cast<TableCatalogEntry>();
	auto &local_storage = LocalStorage::Get(transaction.transaction->Cast<DuckTransaction>());
	local_storage.DropTable(table_entry.GetStorage());
}

optional_ptr<CatalogEntry> DuckSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                        const EntryLookupInfo &lookup_info) {
	auto set = sets->FindCatalogSet(lookup_info.GetCatalogType());
	if (!set) {
		return nullptr;
	}
	return set->GetEntry(transaction, lookup_info.GetEntryIdentifier());
}

CatalogSet::EntryLookup DuckSchemaEntry::LookupEntryDetailed(CatalogTransaction transaction,
                                                             const EntryLookupInfo &lookup_info) {
	auto set = sets->FindCatalogSet(lookup_info.GetCatalogType());
	if (!set) {
		return {nullptr, CatalogSet::EntryLookup::FailureReason::NOT_PRESENT};
	}
	return set->GetEntryDetailed(transaction, lookup_info.GetEntryIdentifier());
}

SimilarCatalogEntry DuckSchemaEntry::GetSimilarEntry(CatalogTransaction transaction,
                                                     const EntryLookupInfo &lookup_info) {
	auto set = sets->FindCatalogSet(lookup_info.GetCatalogType());
	if (!set) {
		return {};
	}
	return set->SimilarEntry(transaction, lookup_info.GetEntryIdentifier());
}

CatalogSet &DuckSchemaEntry::GetCatalogSet(CatalogType type) {
	return sets->GetCatalogSet(type);
}

CatalogSet &DuckSchemaSets::GetCatalogSet(CatalogType type) {
	auto set = FindCatalogSet(type);
	if (!set) {
		throw InternalException({{"catalog_type", CatalogTypeToString(type)}}, "Unsupported catalog type in schema");
	}
	return *set;
}

optional_ptr<CatalogSet> DuckSchemaSets::FindCatalogSet(CatalogType type) {
	switch (type) {
	case CatalogType::SCHEMA_ENTRY:
		return schemas;
	case CatalogType::VIEW_ENTRY:
	case CatalogType::TABLE_ENTRY:
		return tables;
	case CatalogType::INDEX_ENTRY:
		return indexes;
	case CatalogType::TABLE_FUNCTION_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return table_functions;
	case CatalogType::COPY_FUNCTION_ENTRY:
		return copy_functions;
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
		return pragma_functions;
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
	case CatalogType::SCALAR_FUNCTION_ENTRY:
	case CatalogType::MACRO_ENTRY:
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		return functions;
	case CatalogType::SEQUENCE_ENTRY:
		return sequences;
	case CatalogType::COLLATION_ENTRY:
		return collations;
	case CatalogType::COORDINATE_SYSTEM_ENTRY:
		return coordinate_systems;
	case CatalogType::TYPE_ENTRY:
		return types;
	default:
		return nullptr;
	}
}

void DuckSchemaEntry::Verify(Catalog &catalog) {
	InCatalogEntry::Verify(catalog);
	sets->Verify(catalog);
}

void DuckSchemaSets::Verify(Catalog &catalog) {
	schemas.Verify(catalog);
	tables.Verify(catalog);
	indexes.Verify(catalog);
	table_functions.Verify(catalog);
	copy_functions.Verify(catalog);
	pragma_functions.Verify(catalog);
	functions.Verify(catalog);
	sequences.Verify(catalog);
	collations.Verify(catalog);
	types.Verify(catalog);
}

} // namespace duckdb

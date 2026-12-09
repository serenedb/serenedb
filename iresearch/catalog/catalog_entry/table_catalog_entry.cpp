#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/constraints/bound_check_constraint.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/storage/table_storage_info.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"

#include <sstream>

namespace duckdb {

constexpr const char *TableCatalogEntry::Name;

TableCatalogEntry::TableCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info,
                                     shared_ptr<CatalogSet> inherited_triggers)
    : StandardEntry(CatalogType::TABLE_ENTRY, schema, catalog, info.GetTableName(), info.oid),
      row_type_oid(AssignPostgresOid(catalog, info.internal, info.row_type_oid, 2)),
      constraints(std::move(info.constraints)), triggers(std::move(inherited_triggers)) {
	if (catalog.IsDuckCatalog() && !triggers) {
		triggers = make_shared_ptr<CatalogSet>(catalog);
	}
	this->temporary = info.temporary;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	for (auto &column : info.columns.Logical()) {
		has_column_acls |= !column.Acl().empty();
	}
}

bool TableCatalogEntry::HasGeneratedColumns() const {
	auto &columns = GetColumns();
	return columns.LogicalColumnCount() != columns.PhysicalColumnCount();
}

StorageIndex TableCatalogEntry::GetStorageIndex(const ColumnIndex &column_id) const {
	if (column_id.IsRowIdColumn()) {
		return StorageIndex(COLUMN_IDENTIFIER_ROW_ID);
	}
	if (column_id.IsRowNumberColumn()) {
		return StorageIndex(COLUMN_IDENTIFIER_ROW_NUMBER);
	}

	// The index of the base ColumnIndex is equal to the physical column index in the table
	// for any child indices because the indices are already the physical indices.
	// Only the top-level can have generated columns.
	auto &col = GetColumn(column_id.ToLogical());
	auto result = StorageIndex::FromColumnIndex(column_id);
	result.SetIndex(col.StorageOid());
	return result;
}

LogicalIndex TableCatalogEntry::GetColumnIndex(Identifier &column_name, bool if_exists) const {
	auto &columns = GetColumns();
	auto entry = columns.GetColumnIndex(column_name);
	if (!entry.IsValid()) {
		if (if_exists) {
			return entry;
		}
		vector<string> column_names;
		for (auto &col : columns.Logical()) {
			column_names.emplace_back(col.Name());
		}
		auto candidates =
		    StringUtil::CandidatesErrorMessage(column_names, column_name.GetIdentifierName(), "Did you mean");
		throw BinderException("Table %s does not have a column with name %s\n%s", name, column_name, candidates);
	}
	return entry;
}

unique_ptr<BlockingSample> TableCatalogEntry::GetSample() {
	return nullptr;
}

bool TableCatalogEntry::ColumnExists(const Identifier &name) const {
	return GetColumns().ColumnExists(name);
}

const ColumnDefinition &TableCatalogEntry::GetColumn(const Identifier &name) const {
	return GetColumns().GetColumn(name);
}

vector<LogicalType> TableCatalogEntry::GetTypes() const {
	vector<LogicalType> types;
	for (auto &col : GetColumns().Physical()) {
		types.push_back(col.Type());
	}
	return types;
}

unique_ptr<CreateInfo> TableCatalogEntry::GetInfo() const {
	auto result = make_uniq<CreateTableInfo>();
	// carry the full (possibly nested) schema path: [catalog, schema_path..., name]
	result->SetQualifiedName(GetQualifiedName(name));
	result->columns = GetColumns().Copy();
	result->constraints.reserve(constraints.size());
	result->dependencies = dependencies;
	std::for_each(constraints.begin(), constraints.end(),
	              [&result](const unique_ptr<Constraint> &c) { result->constraints.emplace_back(c->Copy()); });
	result->temporary = temporary;
	result->internal = internal;
	result->comment = comment;
	result->tags = tags;
	result->row_type_oid = row_type_oid;
	return std::move(result);
}

string TableCatalogEntry::ColumnsToSQL(const ColumnList &columns, const vector<unique_ptr<Constraint>> &constraints) {
	duckdb::stringstream ss;

	ss << "(";

	// find all columns that have NOT NULL specified, but are NOT primary key columns
	logical_index_set_t not_null_columns;
	logical_index_map_t<vector<ConstraintCheckMode>> unique_columns;
	logical_index_map_t<vector<ConstraintCheckMode>> pk_columns;
	identifier_set_t multi_key_pks;
	vector<string> extra_constraints;
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			auto &not_null = constraint->Cast<NotNullConstraint>();
			not_null_columns.insert(not_null.index);
		} else if (constraint->type == ConstraintType::UNIQUE) {
			auto &pk = constraint->Cast<UniqueConstraint>();
			if (pk.HasIndex()) {
				// no columns specified: single column constraint
				if (pk.IsPrimaryKey()) {
					pk_columns[pk.GetIndex()].push_back(pk.check_mode);
				} else {
					unique_columns[pk.GetIndex()].push_back(pk.check_mode);
				}
			} else {
				// multi-column constraint, this constraint needs to go at the end after all columns
				if (pk.IsPrimaryKey()) {
					// multi key pk column: insert set of columns into multi_key_pks
					for (auto &col : pk.GetColumnNames()) {
						multi_key_pks.insert(col);
					}
				}
				extra_constraints.push_back(constraint->ToString());
			}
		} else if (constraint->type == ConstraintType::FOREIGN_KEY) {
			auto &fk = constraint->Cast<ForeignKeyConstraint>();
			if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ||
			    fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
				extra_constraints.push_back(constraint->ToString());
			}
		} else {
			extra_constraints.push_back(constraint->ToString());
		}
	}

	for (auto &column : columns.Logical()) {
		if (column.Oid() > 0) {
			ss << ", ";
		}
		ss << column.ToSQLString();
		bool not_null = not_null_columns.find(column.Logical()) != not_null_columns.end();
		bool is_single_key_pk = pk_columns.find(column.Logical()) != pk_columns.end();
		bool is_multi_key_pk = multi_key_pks.find(column.Name()) != multi_key_pks.end();
		bool is_unique = unique_columns.find(column.Logical()) != unique_columns.end();
		if (not_null && !is_single_key_pk && !is_multi_key_pk) {
			// NOT NULL but not a primary key column
			ss << " NOT NULL";
		}
		if (is_single_key_pk) {
			// single column pk: insert constraint here
			for (auto check_mode : pk_columns.at(column.Logical())) {
				ss << " PRIMARY KEY";
				if (check_mode != ConstraintCheckMode::DEFAULT) {
					ss << " " << EnumUtil::ToString(check_mode);
				}
			}
		}
		if (is_unique) {
			// single column unique: insert constraint here
			for (auto check_mode : unique_columns.at(column.Logical())) {
				ss << " UNIQUE";
				if (check_mode != ConstraintCheckMode::DEFAULT) {
					ss << " " << EnumUtil::ToString(check_mode);
				}
			}
		}
	}
	// print any extra constraints that still need to be printed
	for (auto &extra_constraint : extra_constraints) {
		ss << ", ";
		ss << extra_constraint;
	}

	ss << ")";
	return ss.str();
}

string TableCatalogEntry::ColumnNamesToSQL(const ColumnList &columns) {
	if (columns.empty()) {
		return "";
	}

	duckdb::stringstream ss;
	ss << "(";

	for (auto &column : columns.Logical()) {
		if (column.Oid() > 0) {
			ss << ", ";
		}
		ss << SQLIdentifier(column.Name()) << " ";
	}
	ss << ")";
	return ss.str();
}

string TableCatalogEntry::ToSQL() const {
	auto create_info = GetInfo();
	create_info->StripCatalogQualification();
	return create_info->ToString();
}

TableFunction TableCatalogEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data,
                                                 const EntryLookupInfo &lookup_info) {
	return GetScanFunction(context, bind_data);
}

const ColumnDefinition &TableCatalogEntry::GetColumn(LogicalIndex idx) const {
	return GetColumns().GetColumn(idx);
}

const vector<unique_ptr<Constraint>> &TableCatalogEntry::GetConstraints() const {
	return constraints;
}

// LCOV_EXCL_START
DataTable &TableCatalogEntry::GetStorage() {
	throw InternalException("Calling GetStorage on a TableCatalogEntry that is not a DuckTableEntry");
}

void TableCatalogEntry::InternalAppend(ClientContext &context, ColumnDataCollection &collection) {
	throw InternalException("Calling InternalAppend on a TableCatalogEntry that does not support it");
}
// LCOV_EXCL_STOP

static void BindMissingColumns(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj,
                               LogicalUpdate &update, const physical_index_set_t &bound_columns,
                               bool reuse_projected_columns) {
	idx_t found_column_count = 0;
	physical_index_set_t found_columns;
	for (idx_t i = 0; i < update.columns.size(); i++) {
		if (bound_columns.find(update.columns[i]) != bound_columns.end()) {
			// this column is referenced in the CHECK constraint
			found_column_count++;
			found_columns.insert(update.columns[i]);
		}
	}
	if (found_column_count != bound_columns.size()) {
		// columns that were required are not all part of the UPDATE
		// add them to the scan and update set
		vector<PhysicalIndex> missing;
		for (auto &physical_id : bound_columns) {
			if (found_columns.find(physical_id) == found_columns.end()) {
				missing.push_back(physical_id);
			}
		}
		std::sort(missing.begin(), missing.end(),
		          [](PhysicalIndex left, PhysicalIndex right) { return left.index < right.index; });
		for (auto physical_id : missing) {
			// column is not projected yet: project it by adding the clause "i=i" to the set of updated columns
			auto &column = table.GetColumns().GetColumn(physical_id);
			auto column_id = column.Logical().index;
			auto get_index = reuse_projected_columns ? get.TryGetProjectionIndex(column_id) : ProjectionIndex();
			if (!get_index.IsValid()) {
				get_index = get.AddColumnId(column_id);
			}
			auto proj_ref =
			    make_uniq<BoundColumnRefExpression>(column.Type(), ColumnBinding(get.table_index, get_index));
			auto proj_index = ColumnBinding::PushExpression(proj.expressions, std::move(proj_ref));
			update.expressions.push_back(
			    make_uniq<BoundColumnRefExpression>(column.Type(), ColumnBinding(proj.table_index, proj_index)));
			update.columns.push_back(physical_id);
		}
	}
}

void LogicalUpdate::BindExtraColumns(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj,
                                     LogicalUpdate &update, physical_index_set_t &bound_columns,
                                     bool reuse_projected_columns) {
	if (bound_columns.size() <= 1) {
		return;
	}
	BindMissingColumns(table, get, proj, update, bound_columns, reuse_projected_columns);
}

void LogicalUpdate::BindAllColumns(TableCatalogEntry &table, LogicalGet &get, LogicalProjection &proj,
                                   LogicalUpdate &update, bool reuse_projected_columns) {
	physical_index_set_t all_columns;
	for (auto &column : table.GetColumns().Physical()) {
		all_columns.insert(column.Physical());
	}
	BindMissingColumns(table, get, proj, update, all_columns, reuse_projected_columns);
}

vector<ColumnSegmentInfo> TableCatalogEntry::GetColumnSegmentInfo(const QueryContext &context,
                                                                  const ColumnSegmentInfoScanOptions &options) {
	return {};
}

void TableCatalogEntry::InitializeColumnSegmentInfoScan(ColumnSegmentInfoScanState &state) {
}

bool TableCatalogEntry::ScanColumnSegmentInfo(const QueryContext &context, ColumnSegmentInfoScanState &state,
                                              vector<ColumnSegmentInfo> &result) {
	return false;
}

//! Whether equal values of the type are also identical, so that an unchanged value does not need to be written
static bool EqualityIsIdentity(const LogicalType &type) {
	if (type.id() == LogicalTypeId::TIME_TZ) {
		return false;
	}
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::VARCHAR:
		return true;
	default:
		return false;
	}
}

//! Whether a DELETE + INSERT update can update in place the rows whose indexed values it leaves unchanged: it sets
//! indexed columns whose equal values are identical and columns that can be updated in place
static bool CanUpdateUnchangedRowsInPlace(const ColumnList &columns, const LogicalUpdate &update,
                                          const unordered_set<column_t> &indexed_columns,
                                          const vector<unique_ptr<BoundConstraint>> &bound_constraints) {
	physical_index_set_t in_place;
	idx_t compared = 0;
	for (idx_t i = 0; i < update.update_column_count; i++) {
		auto &type = columns.GetColumn(update.columns[i]).Type();
		if (indexed_columns.find(update.columns[i].index) != indexed_columns.end()) {
			if (!EqualityIsIdentity(type)) {
				return false;
			}
			compared++;
		} else if (type.SupportsRegularUpdate()) {
			in_place.insert(update.columns[i]);
		} else {
			return false;
		}
	}
	if (compared == 0 || in_place.empty()) {
		return false;
	}
	// CHECK constraints are verified on the columns updated in place, so these must hold all of a CHECK's columns
	for (auto &constraint : bound_constraints) {
		if (constraint->type != ConstraintType::CHECK) {
			continue;
		}
		auto &check = constraint->Cast<BoundCheckConstraint>();
		idx_t found = 0;
		for (auto &column : check.bound_columns) {
			found += in_place.count(column);
		}
		if (found != 0 && found != check.bound_columns.size()) {
			return false;
		}
	}
	return true;
}

void TableCatalogEntry::BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj,
                                              LogicalUpdate &update, ClientContext &context) {
	// check the constraints and indexes of the table to see if we need to project any additional columns
	// we do this for indexes with multiple columns and CHECK constraints in the UPDATE clause
	// suppose we have a constraint CHECK(i + j < 10); now we need both i and j to check the constraint
	// if we are only updating one of the two columns we add the other one to the UPDATE set
	// with a "useless" update (i.e. i=i) so we can verify that the CHECK constraint is not violated
	auto bound_constraints = binder.BindConstraints(*this);
	for (auto &constraint : bound_constraints) {
		if (constraint->type == ConstraintType::CHECK) {
			auto &check = constraint->Cast<BoundCheckConstraint>();
			// check constraint! check if we need to add any extra columns to the UPDATE clause
			LogicalUpdate::BindExtraColumns(*this, get, proj, update, check.bound_columns);
		}
	}
	// for index updates we always turn any update into an insert and a delete
	// we thus need all the columns to be available, hence we check if the update touches any index columns
	const bool force_del_and_insert = Settings::Get<ForceUpdateToDelAndInsertSetting>(context);
	update.update_is_del_and_insert = force_del_and_insert;
	TableStorageInfo table_storage_info = GetStorageInfo(context);
	for (auto index : table_storage_info.index_info) {
		for (auto &column : update.columns) {
			if (index.column_set.find(column.index) != index.column_set.end()) {
				update.update_is_del_and_insert = true;
				break;
			}
		}
	}

	// we also convert any updates on LIST columns into delete + insert
	for (auto &col_index : update.columns) {
		auto &column = GetColumns().GetColumn(col_index);
		if (!column.Type().SupportsRegularUpdate()) {
			update.update_is_del_and_insert = true;
			break;
		}
	}

	if (update.update_is_del_and_insert || update.return_chunk) {
		update.update_column_count = update.columns.size();
		// the update updates a column required by an index or requires returning the updated rows,
		// push projections for all columns
		LogicalUpdate::BindAllColumns(*this, get, proj, update);
	}
	if (!update.update_is_del_and_insert || !IsDuckTable()) {
		return;
	}
	// the DELETE + INSERT reads the previous values of the indexed columns it sets: all of them to compare when it
	// updates unchanged rows in place, otherwise those that the delete indexes read
	unordered_set<column_t> indexed_columns;
	unordered_set<column_t> delete_index_columns;
	for (auto &index : table_storage_info.index_info) {
		indexed_columns.insert(index.column_set.begin(), index.column_set.end());
		if (index.is_unique || index.is_foreign) {
			delete_index_columns.insert(index.column_set.begin(), index.column_set.end());
		}
	}
	update.in_place_unchanged_rows =
	    !force_del_and_insert &&
	    CanUpdateUnchangedRowsInPlace(GetColumns(), update, indexed_columns, bound_constraints);
	auto &read_columns = update.in_place_unchanged_rows ? indexed_columns : delete_index_columns;
	for (idx_t i = 0; i < update.update_column_count; i++) {
		if (read_columns.find(update.columns[i].index) == read_columns.end()) {
			continue;
		}
		update.old_value_positions.push_back(i);
		// a column the scan does not read otherwise is fetched by row id for the updated rows only, instead of being
		// scanned for every row that the scan reads
		auto &column = GetColumns().GetColumn(update.columns[i]);
		auto get_index = get.TryGetProjectionIndex(column.Logical().index);
		if (!get_index.IsValid()) {
			update.old_value_inputs.push_back(DConstants::INVALID_INDEX);
			continue;
		}
		update.old_value_inputs.push_back(proj.expressions.size());
		proj.expressions.push_back(make_uniq<BoundColumnRefExpression>(column.Name(), column.Type(),
		                                                               ColumnBinding(get.table_index, get_index)));
	}
}

optional_ptr<Constraint> TableCatalogEntry::GetPrimaryKey() const {
	for (const auto &constraint : GetConstraints()) {
		if (constraint->type == ConstraintType::UNIQUE) {
			auto &unique = constraint->Cast<UniqueConstraint>();
			if (unique.IsPrimaryKey()) {
				return &unique;
			}
		}
	}
	return nullptr;
}

bool TableCatalogEntry::HasPrimaryKey() const {
	return GetPrimaryKey() != nullptr;
}

LogicalType TableCatalogEntry::GetExpectedTypeForInsert(const ColumnDefinition &column) const {
	return column.Type();
}

unique_ptr<Expression> TableCatalogEntry::GetDefaultExpressionForColumn(ClientContext &context,
                                                                        const LogicalType &input_type,
                                                                        const LogicalType &result_type,
                                                                        ColumnBinding binding,
                                                                        const Expression &constant_value) const {
	(void)context;
	(void)constant_value;
	return BoundCastExpression::AddCastToType(context, make_uniq<BoundColumnRefExpression>(input_type, binding),
	                                          result_type);
}

virtual_column_map_t TableCatalogEntry::GetVirtualColumns() const {
	virtual_column_map_t virtual_columns;
	virtual_columns.insert(make_pair(COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::ROW_TYPE)));
	return virtual_columns;
}

void TableCatalogEntry::AddPostgresSystemColumns(virtual_column_map_t &virtual_columns) {
	static const auto tid = LogicalType(LogicalTypeId::BIGINT).WithAlias("tid");
	static const auto xid = LogicalType(LogicalTypeId::BIGINT).WithAlias("xid");
	static const auto cid = LogicalType(LogicalTypeId::BIGINT).WithAlias("cid");
	virtual_columns.emplace(COLUMN_IDENTIFIER_CTID, TableColumn("ctid", tid));
	virtual_columns.emplace(COLUMN_IDENTIFIER_XMIN, TableColumn("xmin", xid));
	virtual_columns.emplace(COLUMN_IDENTIFIER_XMAX, TableColumn("xmax", xid));
	virtual_columns.emplace(COLUMN_IDENTIFIER_CMIN, TableColumn("cmin", cid));
	virtual_columns.emplace(COLUMN_IDENTIFIER_CMAX, TableColumn("cmax", cid));
}

vector<idx_t> TableCatalogEntry::GetSubObjectOids() const {
	vector<idx_t> oids;
	if (row_type_oid) {
		oids.push_back(row_type_oid);
	}
	for (auto &column : GetColumns().Logical()) {
		if (column.CatalogOid()) {
			oids.push_back(column.CatalogOid());
		}
	}
	for (auto &constraint : constraints) {
		if (constraint->oid) {
			oids.push_back(constraint->oid);
		}
		if (constraint->type == ConstraintType::UNIQUE) {
			auto index_oid = constraint->Cast<UniqueConstraint>().index_oid;
			if (index_oid) {
				oids.push_back(index_oid);
			}
		}
	}
	return oids;
}

std::string_view TableCatalogEntry::GetStorageLocation() const {
	return {};
}

vector<column_t> TableCatalogEntry::GetRowIdColumns() const {
	vector<column_t> result;
	result.push_back(COLUMN_IDENTIFIER_ROW_ID);
	return result;
}

unique_ptr<RowIdSet> TableCatalogEntry::GetMatchedRowSet(ClientContext &context,
                                                         vector<LogicalType> row_id_types) const {
	return make_uniq<LockedRowIdSet>(context, std::move(row_id_types));
}

optional_ptr<CatalogEntry> TableCatalogEntry::CreateTrigger(CatalogTransaction transaction, CreateTriggerInfo &info) {
	if (!triggers) {
		throw NotImplementedException("Triggers are not supported for this table type");
	}
	auto trigger = make_uniq<TriggerCatalogEntry>(catalog, ParentSchema(transaction), info);
	auto entry_name = trigger->name;
	LogicalDependencyList dependencies = trigger->dependencies;
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
		auto old_entry = triggers->GetEntry(transaction, entry_name);
		if (old_entry) {
			return nullptr;
		}
	} else if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		auto old_entry = triggers->GetEntry(transaction, entry_name);
		if (old_entry) {
			triggers->DropEntry(transaction, entry_name, false);
		}
	}
	if (!triggers->CreateEntry(transaction, entry_name, std::move(trigger), dependencies)) {
		throw CatalogException::EntryAlreadyExists(CatalogType::TRIGGER_ENTRY, entry_name);
	}
	return triggers->GetEntry(transaction, entry_name);
}

void TableCatalogEntry::ScanTriggers(CatalogTransaction transaction,
                                     const std::function<void(CatalogEntry &)> &callback) const {
	if (triggers) {
		triggers->Scan(transaction, callback);
	}
}

void TableCatalogEntry::ScanTriggersNonTransactional(const std::function<void(CatalogEntry &)> &callback) {
	if (triggers) {
		triggers->Scan(callback);
	}
}

optional_ptr<CatalogEntry> TableCatalogEntry::GetTrigger(CatalogTransaction transaction, const Identifier &name) const {
	if (!triggers) {
		return nullptr;
	}
	return triggers->GetEntry(transaction, name);
}

bool TableCatalogEntry::DropTrigger(CatalogTransaction transaction, const Identifier &name, bool cascade) {
	if (!triggers) {
		throw NotImplementedException("Triggers are not supported for this table type");
	}
	return triggers->DropEntry(transaction, name, cascade);
}

vector<reference<TableCatalogEntry>> TableCatalogEntry::ReferencingTables(ClientContext &context) {
	vector<reference<TableCatalogEntry>> result;
	for (auto &constraint : GetConstraints()) {
		if (constraint->type != ConstraintType::FOREIGN_KEY) {
			continue;
		}
		auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
		if (foreign_key.info.type != ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE) {
			continue;
		}
		result.push_back(Catalog::GetEntry<TableCatalogEntry>(
		    context, QualifiedName(ParentCatalog().GetName(), foreign_key.info.schema, foreign_key.info.table)));
	}
	return result;
}

void TableCatalogEntry::RenameTriggerColumns(ClientContext &context, const RenameColumnInfo &info) {
	if (!triggers) {
		return;
	}
	// Update any UPDATE OF triggers whose column list references the renamed column.
	// Also detect concurrent uncommitted (or recently-committed) triggers that reference the same
	// column: the snapshot scan cannot see them, so we raise a write-write conflict so the caller
	// retries after the concurrent transaction completes.
	auto txn = catalog.GetCatalogTransaction(context);
	vector<Identifier> triggers_to_update;
	triggers->ScanWithConflictDetection(
	    txn,
	    [&](CatalogEntry &raw_entry) {
		    auto &trig = raw_entry.Cast<TriggerCatalogEntry>();
		    for (const auto &col : trig.columns) {
			    if (col == info.old_name) {
				    triggers_to_update.push_back(trig.name);
				    break;
			    }
		    }
	    },
	    [&](CatalogEntry &concurrent_entry) {
		    if (concurrent_entry.type != CatalogType::TRIGGER_ENTRY || concurrent_entry.deleted) {
			    return;
		    }
		    auto &trig = concurrent_entry.Cast<TriggerCatalogEntry>();
		    for (const auto &col : trig.columns) {
			    if (col == info.old_name) {
				    throw TransactionException("Catalog write-write conflict on alter with %s: trigger %s "
				                               "references column %s which is being renamed",
				                               name, trig.name, info.old_name);
			    }
		    }
	    });
	// Use a copy of info without new_dependencies so AlterObject does not
	// replace the trigger's own dependency edges with the table's dep list.
	auto trigger_alter_info = info.Copy();
	for (const auto &trigger_name : triggers_to_update) {
		triggers->AlterEntry(txn, trigger_name, *trigger_alter_info);
	}
}

void TableCatalogEntry::SetTriggerFiring(ClientContext &context, const SetTriggerFiringInfo &info) {
	if (!triggers) {
		throw NotImplementedException("Triggers are not supported for this table type");
	}
	auto txn = catalog.GetCatalogTransaction(context);
	vector<Identifier> names;
	if (info.trigger_name.empty()) {
		triggers->Scan(txn, [&](CatalogEntry &entry) { names.push_back(entry.name); });
	} else if (triggers->GetEntry(txn, info.trigger_name)) {
		names.push_back(info.trigger_name);
	} else {
		throw CatalogException("trigger %s for table %s does not exist", info.trigger_name, name);
	}
	auto alter_info = info.Copy();
	for (const auto &trigger_name : names) {
		triggers->AlterEntry(txn, trigger_name, *alter_info);
	}
}

vector<const_reference<TriggerCatalogEntry>> TableCatalogEntry::GetTriggersForEvent(CatalogTransaction transaction,
                                                                                    TriggerEventType event_type,
                                                                                    TriggerForEach for_each) const {
	vector<const_reference<TriggerCatalogEntry>> result;
	// CatalogSet is backed by case_insensitive_tree_t (a map with case-insensitive comparator),
	// so ScanTriggers yields entries in alphabetical order by name
	ScanTriggers(transaction, [&](CatalogEntry &entry) {
		auto &trigger = entry.Cast<TriggerCatalogEntry>();
		if (trigger.event_type == event_type && trigger.for_each == for_each) {
			result.emplace_back(trigger);
		}
	});
	return result;
}

vector<const_reference<TriggerCatalogEntry>> TableCatalogEntry::GetTriggersForEvent(CatalogTransaction transaction,
                                                                                    TriggerTiming timing,
                                                                                    TriggerEventType event_type,
                                                                                    TriggerForEach for_each) const {
	vector<const_reference<TriggerCatalogEntry>> result;
	ScanTriggers(transaction, [&](CatalogEntry &entry) {
		auto &trigger = entry.Cast<TriggerCatalogEntry>();
		if (trigger.event_type == event_type && trigger.for_each == for_each && trigger.timing == timing) {
			result.emplace_back(trigger);
		}
	});
	return result;
}

static void RenameExpression(ParsedExpression &root_expr, const RenameColumnInfo &info,
                             const IdentifierEquality &same) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(root_expr, [&](ColumnRefExpression &colref) {
		if (same(colref.ColumnNames().back(), info.old_name)) {
			colref.ColumnNamesMutable().back() = info.new_name;
		}
	});
}

void TableCatalogEntry::RenameColumn(ColumnList &columns, vector<unique_ptr<Constraint>> &constraints,
                                     const RenameColumnInfo &info) {
	IdentifierEquality same(columns.IsCaseSensitive());
	ColumnList renamed(false, columns.IsCaseSensitive());
	for (auto &col : columns.Logical()) {
		auto copy = col.Copy();
		if (same(col.Name(), info.old_name)) {
			copy.SetName(info.new_name);
		}
		if (col.Generated()) {
			RenameExpression(copy.GeneratedExpressionMutable(), info, same);
		}
		renamed.AddColumn(std::move(copy));
	}
	for (auto &constraint : constraints) {
		switch (constraint->type) {
		case ConstraintType::NOT_NULL:
			break;
		case ConstraintType::CHECK:
			RenameExpression(*constraint->Cast<CheckConstraint>().expression, info, same);
			break;
		case ConstraintType::UNIQUE:
			for (auto &column_name : constraint->Cast<UniqueConstraint>().GetColumnNamesMutable()) {
				if (same(column_name, info.old_name)) {
					column_name = info.new_name;
				}
			}
			break;
		case ConstraintType::FOREIGN_KEY: {
			auto &fk = constraint->Cast<ForeignKeyConstraint>();
			vector<Identifier> fk_columns = fk.pk_columns;
			if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE) {
				fk_columns = fk.fk_columns;
			} else if (fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
				for (idx_t i = 0; i < fk.fk_columns.size(); i++) {
					fk_columns.push_back(fk.fk_columns[i]);
				}
			}
			for (idx_t i = 0; i < fk_columns.size(); i++) {
				if (same(fk_columns[i], info.old_name)) {
					throw CatalogException(
					    "Cannot rename column %s because this is involved in the foreign key constraint",
					    info.old_name);
				}
			}
			break;
		}
		default:
			throw InternalException("Unsupported constraint for entry!");
		}
	}
	columns = std::move(renamed);
}

} // namespace duckdb

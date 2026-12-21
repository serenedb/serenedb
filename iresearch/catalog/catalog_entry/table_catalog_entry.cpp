#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/constraints/list.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_binder/check_binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/storage/table_storage_info.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

namespace duckdb {

constexpr const char *TableCatalogEntry::Name;

TableCatalogEntry::TableCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info)
    : StandardEntry(CatalogType::TABLE_ENTRY, schema, catalog, info.GetTableName(), info.oid),
      row_type_oid(AssignPostgresOid(catalog, info.internal, info.row_type_oid, 2)),
      constraints(std::move(info.constraints)) {
	this->temporary = info.temporary;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	for (auto &column : info.columns.Logical()) {
		has_column_acls |= !column.Acl().empty();
	}
	for (auto &column : info.columns.Physical()) {
		if (TypeCatalogEntry::ContainsDomain(column.Type())) {
			domain_columns.push_back(column.Physical());
		}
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
		std::vector<std::string> column_names;
		for (auto &col : columns.Logical()) {
			column_names.emplace_back(col.Name());
		}
		auto candidates =
		    StringUtil::CandidatesErrorMessage(column_names, column_name.GetIdentifierName(), "Did you mean");
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
		                ERR_MSG("Table ", SQLQuotedIdentifier::ToString(name), " does not have a column with name ",
		                        SQLQuotedIdentifier::ToString(column_name), "\n", candidates));
	}
	return entry;
}

bool TableCatalogEntry::ColumnExists(const Identifier &name) const {
	return GetColumns().ColumnExists(name);
}

const ColumnDefinition &TableCatalogEntry::GetColumn(const Identifier &name) const {
	return GetColumns().GetColumn(name);
}

std::vector<LogicalType> TableCatalogEntry::GetTypes() const {
	std::vector<LogicalType> types;
	for (auto &col : GetColumns().Physical()) {
		types.push_back(col.Type());
	}
	return types;
}

std::unique_ptr<CreateInfo> TableCatalogEntry::GetInfo() const {
	auto result = std::make_unique<CreateTableInfo>();
	// carry the full (possibly nested) schema path: [catalog, schema_path..., name]
	result->SetQualifiedName(GetQualifiedName(name));
	result->columns = GetColumns().Copy();
	result->constraints = constraints |
	                      std::views::transform([](const std::unique_ptr<Constraint> &c) { return c->Copy(); }) |
	                      std::ranges::to<std::vector<std::unique_ptr<Constraint>>>();
	result->dependencies = dependencies;
	result->temporary = temporary;
	result->internal = internal;
	result->comment = comment;
	result->tags = tags;
	result->row_type_oid = row_type_oid;
	return std::move(result);
}

std::string TableCatalogEntry::ColumnsToSQL(const ColumnList &columns, const std::vector<std::unique_ptr<Constraint>> &constraints) {
	std::string result = "(";

	// find all columns that have NOT NULL specified, but are NOT primary key columns
	logical_index_set_t not_null_columns;
	logical_index_map_t<std::vector<ConstraintCheckMode>> unique_columns;
	logical_index_map_t<std::vector<ConstraintCheckMode>> pk_columns;
	identifier_set_t multi_key_pks;
	std::string extra_constraints;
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
				absl::StrAppend(&extra_constraints, ", ", constraint->ToString());
			}
		} else if (constraint->type == ConstraintType::FOREIGN_KEY) {
			auto &fk = constraint->Cast<ForeignKeyConstraint>();
			if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ||
			    fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
				absl::StrAppend(&extra_constraints, ", ", constraint->ToString());
			}
		} else {
			absl::StrAppend(&extra_constraints, ", ", constraint->ToString());
		}
	}

	for (auto &column : columns.Logical()) {
		absl::StrAppend(&result, column.Oid() > 0 ? ", " : "", column.ToSQLString());
		bool not_null = not_null_columns.find(column.Logical()) != not_null_columns.end();
		bool is_single_key_pk = pk_columns.find(column.Logical()) != pk_columns.end();
		bool is_multi_key_pk = multi_key_pks.find(column.Name()) != multi_key_pks.end();
		bool is_unique = unique_columns.find(column.Logical()) != unique_columns.end();
		if (not_null && !is_single_key_pk && !is_multi_key_pk) {
			// NOT NULL but not a primary key column
			result += " NOT NULL";
		}
		if (is_single_key_pk) {
			// single column pk: insert constraint here
			for (auto check_mode : pk_columns.at(column.Logical())) {
				const bool has_mode = check_mode != ConstraintCheckMode::DEFAULT;
				absl::StrAppend(&result, " PRIMARY KEY", has_mode ? " " : "",
				                has_mode ? magic_enum::enum_name(check_mode) : std::string_view());
			}
		}
		if (is_unique) {
			// single column unique: insert constraint here
			for (auto check_mode : unique_columns.at(column.Logical())) {
				const bool has_mode = check_mode != ConstraintCheckMode::DEFAULT;
				absl::StrAppend(&result, " UNIQUE", has_mode ? " " : "",
				                has_mode ? magic_enum::enum_name(check_mode) : std::string_view());
			}
		}
	}
	// print any extra constraints that still need to be printed
	absl::StrAppend(&result, extra_constraints, ")");
	return result;
}

std::string TableCatalogEntry::ColumnNamesToSQL(const ColumnList &columns) {
	if (columns.empty()) {
		return "";
	}

	return absl::StrCat("(",
	                    absl::StrJoin(columns.Logical(), ", ",
	                                  [](std::string *out, const ColumnDefinition &column) {
		                                  absl::StrAppend(out, SQLIdentifier::ToString(column.Name()), " ");
	                                  }),
	                    ")");
}

std::string TableCatalogEntry::ToSQL() const {
	auto create_info = GetInfo();
	create_info->StripCatalogQualification();
	return create_info->ToString();
}

TableFunction TableCatalogEntry::GetScanFunction(ClientContext &context, std::unique_ptr<FunctionData> &bind_data,
                                                 const EntryLookupInfo &lookup_info) {
	return GetScanFunction(context, bind_data);
}

const ColumnDefinition &TableCatalogEntry::GetColumn(LogicalIndex idx) const {
	return GetColumns().GetColumn(idx);
}

const std::vector<std::unique_ptr<Constraint>> &TableCatalogEntry::GetConstraints() const {
	return constraints;
}

// LCOV_EXCL_START
std::unique_ptr<TableAppend> TableCatalogEntry::BeginAppend(ClientContext &context) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Calling BeginAppend on a TableCatalogEntry that does not support it"));
}
// LCOV_EXCL_STOP

void TableCatalogEntry::InternalAppend(ClientContext &context, ColumnDataCollection &collection) {
	auto append = BeginAppend(context);
	auto sink = append->NewSink();
	for (auto &chunk : collection.Chunks()) {
		sink->Append(chunk);
	}
	append->Combine(*sink);
	append->Finish();
}

static std::string FailingRowDetail(ClientContext &context, const TableCatalogEntry &table, DataChunk &chunk, idx_t row) {
	static constexpr idx_t kMaxFieldLength = 64;
	auto &role = Role(context);
	const bool table_visible = static_cast<bool>(Check<AclMode::Select>(context, role, table));
	std::string names;
	std::string values;
	bool any = false;
	for (auto &column : table.GetColumns().Logical()) {
		const auto index = column.Logical();
		if (!table_visible && !Check<AclMode::Select>(context, role, PrivilegeTarget::Columns(table, {&index, 1}))) {
			continue;
		}
		std::string text = "virtual";
		if (column.Category() != TableColumnType::GENERATED_VIRTUAL) {
			const auto value = chunk.GetValue(column.Physical().index, row);
			text = value.IsNull() ? "null" : value.CastAs(context, LogicalType::VARCHAR).GetValue<std::string>();
		}
		if (text.size() > kMaxFieldLength) {
			idx_t clip = kMaxFieldLength;
			while (clip > 0 && (static_cast<uint8_t>(text[clip]) & 0xC0) == 0x80) {
				clip--;
			}
			text.resize(clip);
			text += "...";
		}
		const std::string_view separator = any ? ", " : "";
		absl::StrAppend(&names, separator, column.Name().GetIdentifierName());
		absl::StrAppend(&values, separator, text);
		any = true;
	}
	if (!any) {
		return std::string();
	}
	if (table_visible) {
		return absl::StrCat("Failing row contains (", values, ").");
	}
	return absl::StrCat("Failing row contains (", names, ") = (", values, ").");
}

static void VerifyNotNullConstraint(ClientContext &context, const TableCatalogEntry &table, DataChunk &chunk,
                                    idx_t column, const Identifier &col_name) {
	auto &vector = chunk.data[column];
	if (!VectorOperations::HasNull(vector)) {
		return;
	}
	UnifiedVectorFormat format;
	vector.ToUnifiedFormat(format);
	idx_t row = 0;
	while (row + 1 < chunk.size() && format.validity.RowIsValid(format.sel->get_index(row))) {
		row++;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
	                ERR_MSG("NOT NULL constraint failed: ", SQLIdentifier::ToString(table.name), ".",
	                        SQLIdentifier::ToString(col_name)),
	                ERR_DETAIL(FailingRowDetail(context, table, chunk, row)),
	                ERR_SCHEMA(table.ParentSchemaName().GetIdentifierName()),
	                ERR_TABLE(table.name.GetIdentifierName()), ERR_COLUMN(col_name.GetIdentifierName()));
}

// To avoid throwing an error at SELECT, instead this moves the error detection to INSERT
static void VerifyGeneratedExpressionSuccess(ClientContext &context, const TableCatalogEntry &table, DataChunk &chunk,
                                             Expression &expr, column_t index) {
	auto &col = table.GetColumn(LogicalIndex(index));
	D_ASSERT(col.Generated());
	ExpressionExecutor executor(context, expr);
	Vector result(col.Type());
	try {
		executor.ExecuteExpression(chunk, result);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.IsInternal()) {
			throw;
		}
		THROW_SQL_ERROR(ERR_CODE(error.Code()),
		                ERR_MSG("Incorrect value for generated column '", SQLIdentifier::ToString(col.Name()), " ",
		                        col.Type().ToString(), " AS (", col.GeneratedExpression().ToString(),
		                        ")' : ", error.RawMessage()));
	}
}

static void VerifyCheckConstraint(ClientContext &context, const TableCatalogEntry &table, Expression &expr,
                                  DataChunk &chunk, const CheckConstraint &check) {
	ExpressionExecutor executor(context, expr);
	Vector result(LogicalType::INTEGER);
	const auto check_text = check.ToString();
	try {
		executor.ExecuteExpression(chunk, result);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		THROW_SQL_ERROR(ERR_CODE(error.Code()),
		                ERR_MSG("CHECK constraint failed on table ", SQLQuotedIdentifier::ToString(table.name),
		                        " with expression ", check_text, " (Error: ", error.RawMessage(), ")"));
	} catch (...) {
		// LCOV_EXCL_START
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
		                ERR_MSG("CHECK constraint failed on table ", SQLQuotedIdentifier::ToString(table.name),
		                        " with expression ", check_text, " (Unknown Error)"));
	} // LCOV_EXCL_STOP
	for (auto entry : result.Values<int32_t>()) {
		if (entry.IsValid() && entry.GetValue() == 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
			                ERR_MSG("CHECK constraint failed on table ", SQLQuotedIdentifier::ToString(table.name),
			                        " with expression ", check_text),
			                ERR_DETAIL(FailingRowDetail(context, table, chunk, entry.GetIndex())),
			                ERR_SCHEMA(table.ParentSchemaName().GetIdentifierName()),
			                ERR_TABLE(table.name.GetIdentifierName()), ERR_CONSTRAINT(check.constraint_name));
		}
	}
}

static void VerifyGeneratedColumns(ClientContext &context, const TableCatalogEntry &table, DataChunk &chunk) {
	if (!table.HasGeneratedColumns()) {
		return;
	}
	// Verify the generated columns against the inserted values.
	auto binder = Binder::CreateTableBinder(context, table.ParentSchema(context));
	physical_index_set_t bound_columns;
	CheckBinder generated_check_binder(*binder, context, table.name, table.GetColumns(), bound_columns);
	for (auto &col : table.GetColumns().Logical()) {
		if (!col.Generated()) {
			continue;
		}
		D_ASSERT(col.Type().id() != LogicalTypeId::ANY);
		generated_check_binder.target_type = col.Type();
		auto to_be_bound_expression = table.GetColumns().SharedGeneratedExpression(col);
		auto bound_expression = generated_check_binder.Bind(to_be_bound_expression);
		VerifyGeneratedExpressionSuccess(context, table, chunk, *bound_expression, col.Oid());
	}
}

static void VerifyDomainColumns(ClientContext &context, const TableCatalogEntry &table, DataChunk &chunk,
                                optional_ptr<const std::vector<PhysicalIndex>> assigned) {
	for (auto index : table.domain_columns) {
		if (assigned && !absl::c_contains(*assigned, index)) {
			continue;
		}
		auto &type = table.GetColumns().GetColumn(index).Type();
		Vector base(TypeCatalogEntry::StripDomains(type), chunk.size());
		VectorOperations::Cast(context, chunk.data[index.index], base, chunk.size());
		Vector checked(type, chunk.size());
		VectorOperations::Cast(context, base, checked, chunk.size());
	}
}

void TableCatalogEntry::VerifyRowConstraints(ClientContext &context, const TableCatalogEntry &table,
                                             const std::vector<std::unique_ptr<BoundConstraint>> &bound_constraints,
                                             DataChunk &chunk, optional_ptr<const std::vector<PhysicalIndex>> assigned) {
	VerifyGeneratedColumns(context, table, chunk);
	VerifyDomainColumns(context, table, chunk, assigned);
	for (auto &constraint : bound_constraints) {
		if (constraint->type == ConstraintType::NOT_NULL || constraint->type == ConstraintType::CHECK) {
			VerifyRowConstraint(context, table, *constraint, chunk);
		}
	}
}

void TableCatalogEntry::VerifyRowConstraint(ClientContext &context, const TableCatalogEntry &table,
                                            const BoundConstraint &constraint, DataChunk &chunk) {
	switch (constraint.type) {
	case ConstraintType::NOT_NULL: {
		auto &not_null = constraint.Cast<BoundNotNullConstraint>();
		VerifyNotNullConstraint(context, table, chunk, not_null.index.index,
		                        table.GetColumns().GetColumn(not_null.index).Name());
		break;
	}
	case ConstraintType::CHECK: {
		auto &check = constraint.Cast<BoundCheckConstraint>();
		VerifyCheckConstraint(context, table, *check.expression, chunk, check.source);
		break;
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("VerifyRowConstraint: not a NOT NULL or CHECK constraint"));
	}
}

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
		std::vector<PhysicalIndex> missing;
		for (auto &physical_id : bound_columns) {
			if (found_columns.find(physical_id) == found_columns.end()) {
				missing.push_back(physical_id);
			}
		}
		absl::c_sort(missing, [](PhysicalIndex left, PhysicalIndex right) { return left.index < right.index; });
		for (auto physical_id : missing) {
			// column is not projected yet: project it by adding the clause "i=i" to the set of updated columns
			auto &column = table.GetColumns().GetColumn(physical_id);
			auto column_id = column.Logical().index;
			auto get_index = reuse_projected_columns ? get.TryGetProjectionIndex(column_id) : ProjectionIndex();
			if (!get_index.IsValid()) {
				get_index = get.AddColumnId(column_id);
			}
			auto proj_ref =
			    std::make_unique<BoundColumnRefExpression>(column.Type(), ColumnBinding(get.table_index, get_index));
			auto proj_index = ColumnBinding::PushExpression(proj.expressions, std::move(proj_ref));
			update.expressions.push_back(
			    std::make_unique<BoundColumnRefExpression>(column.Type(), ColumnBinding(proj.table_index, proj_index)));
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

void TableCatalogEntry::InitializeColumnSegmentInfoScan(ColumnSegmentInfoScanState &state) {
}

bool TableCatalogEntry::ScanColumnSegmentInfo(const QueryContext &context, ColumnSegmentInfoScanState &state,
                                              std::vector<ColumnSegmentInfo> &result) {
	return false;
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

std::unique_ptr<Expression> TableCatalogEntry::GetDefaultExpressionForColumn(ClientContext &context,
                                                                        const LogicalType &input_type,
                                                                        const LogicalType &result_type,
                                                                        ColumnBinding binding,
                                                                        const Expression &constant_value) const {
	(void)context;
	(void)constant_value;
	return BoundCastExpression::AddCastToType(context, std::make_unique<BoundColumnRefExpression>(input_type, binding),
	                                          result_type);
}

virtual_column_map_t TableCatalogEntry::GetVirtualColumns() const {
	virtual_column_map_t virtual_columns;
	virtual_columns.insert(std::make_pair(COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::ROW_TYPE)));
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

std::vector<idx_t> TableCatalogEntry::GetSubObjectOids() const {
	std::vector<idx_t> oids;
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

std::vector<column_t> TableCatalogEntry::GetRowIdColumns() const {
	std::vector<column_t> result;
	result.push_back(COLUMN_IDENTIFIER_ROW_ID);
	return result;
}

std::unique_ptr<RowIdSet> TableCatalogEntry::GetMatchedRowSet(ClientContext &context,
                                                         std::vector<LogicalType> row_id_types) const {
	return std::make_unique<LockedRowIdSet>(context, std::move(row_id_types));
}

optional_ptr<CatalogEntry> TableCatalogEntry::CreateTrigger(CatalogTransaction transaction, CreateTriggerInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Triggers are not supported for this table type"));
}

void TableCatalogEntry::ScanTriggers(CatalogTransaction transaction,
                                     const std::function<void(CatalogEntry &)> &callback) const {
}

optional_ptr<CatalogEntry> TableCatalogEntry::GetTrigger(CatalogTransaction transaction, const Identifier &name) const {
	return nullptr;
}

bool TableCatalogEntry::DropTrigger(CatalogTransaction transaction, const Identifier &name, bool cascade) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Triggers are not supported for this table type"));
}

std::vector<std::reference_wrapper<TableCatalogEntry>> TableCatalogEntry::ReferencingTables(ClientContext &context) {
	std::vector<std::reference_wrapper<TableCatalogEntry>> result;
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

std::vector<std::reference_wrapper<const TriggerCatalogEntry>> TableCatalogEntry::GetTriggersForEvent(CatalogTransaction transaction,
                                                                                    TriggerEventType event_type,
                                                                                    TriggerForEach for_each) const {
	std::vector<std::reference_wrapper<const TriggerCatalogEntry>> result;
	ScanTriggers(transaction, [&](CatalogEntry &entry) {
		auto &trigger = entry.Cast<TriggerCatalogEntry>();
		if (trigger.event_type == event_type && trigger.for_each == for_each) {
			result.emplace_back(trigger);
		}
	});
	return result;
}

std::vector<std::reference_wrapper<const TriggerCatalogEntry>> TableCatalogEntry::GetTriggersForEvent(CatalogTransaction transaction,
                                                                                    TriggerTiming timing,
                                                                                    TriggerEventType event_type,
                                                                                    TriggerForEach for_each) const {
	std::vector<std::reference_wrapper<const TriggerCatalogEntry>> result;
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

void TableCatalogEntry::RenameColumn(ColumnList &columns, std::vector<std::unique_ptr<Constraint>> &constraints,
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
			std::vector<Identifier> fk_columns = fk.pk_columns;
			if (fk.info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE) {
				fk_columns = fk.fk_columns;
			} else if (fk.info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
				for (idx_t i = 0; i < fk.fk_columns.size(); i++) {
					fk_columns.push_back(fk.fk_columns[i]);
				}
			}
			for (idx_t i = 0; i < fk_columns.size(); i++) {
				if (same(fk_columns[i], info.old_name)) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("Cannot rename column ", SQLQuotedIdentifier::ToString(info.old_name),
					                        " because this is involved in the foreign key constraint"));
				}
			}
			break;
		}
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported constraint for entry!"));
		}
	}
	columns = std::move(renamed);
}

} // namespace duckdb

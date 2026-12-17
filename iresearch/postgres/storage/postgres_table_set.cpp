#include "iresearch/postgres/storage/postgres_table_set.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <ranges>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"

#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/parser.hpp"

#include "iresearch/postgres/postgres_conversion.hpp"
#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"

namespace duckdb {

PostgresTableSet::PostgresTableSet(PostgresSchemaEntry &schema, std::unique_ptr<PostgresResultSlice> table_result_p)
    : PostgresInSchemaSet(schema, !table_result_p), table_result(std::move(table_result_p)) {
}

std::string PostgresTableSet::GetInitializeQuery(const std::string &schema, std::string_view table) {
	return GetInitializeQuery(std::vector<std::string> {schema}, table);
}

std::string PostgresTableSet::GetInitializeQuery(const std::vector<std::string> &schemas, std::string_view table) {
	constexpr std::string_view base_query = R"(
SELECT pg_namespace.oid AS namespace_id, relname, relpages, attname,
    pg_type.typname type_name, atttypmod type_modifier, pg_attribute.attndims ndim,
    attnum, pg_attribute.attnotnull AS notnull, NULL constraint_id,
    NULL constraint_type, NULL constraint_key, type_ns.nspname AS type_schema,
    col_desc.description AS column_comment,
    tbl_desc.description AS table_comment, pg_type.typtype AS type_kind,
    elem_type.typtype AS element_kind, relkind
FROM pg_class
JOIN pg_namespace ON relnamespace = pg_namespace.oid
JOIN pg_attribute ON pg_class.oid=pg_attribute.attrelid
JOIN pg_type ON atttypid=pg_type.oid
JOIN pg_namespace type_ns ON pg_type.typnamespace = type_ns.oid
LEFT JOIN pg_type elem_type ON pg_type.typelem = elem_type.oid
LEFT JOIN pg_description col_desc ON col_desc.objoid=pg_class.oid AND col_desc.objsubid=pg_attribute.attnum
LEFT JOIN pg_description tbl_desc ON tbl_desc.objoid=pg_class.oid AND tbl_desc.objsubid=0
WHERE attnum > 0 AND relkind IN ('r', 'v', 'm', 'f', 'p') ${CONDITION}
UNION ALL
SELECT pg_namespace.oid AS namespace_id, relname, NULL relpages, NULL attname, NULL type_name,
    NULL type_modifier, NULL ndim, NULL attnum, NULL AS notnull,
    pg_constraint.oid AS constraint_id, contype AS constraint_type,
    conkey AS constraint_key, NULL AS type_schema,
    NULL AS column_comment, NULL AS table_comment, NULL AS type_kind, NULL AS element_kind, relkind
FROM pg_class
JOIN pg_namespace ON relnamespace = pg_namespace.oid
JOIN pg_constraint ON (pg_class.oid=pg_constraint.conrelid)
WHERE relkind IN ('r', 'v', 'm', 'f', 'p') AND contype IN ('p', 'u') ${CONDITION}
ORDER BY namespace_id, relname, attnum, constraint_id;
)";
	const bool has_schemas = !schemas.empty();
	const auto condition =
	    absl::StrCat(has_schemas ? "AND pg_namespace.nspname IN (" : "",
	                 has_schemas ? PostgresUtils::WriteLiteralsCommaSeparated(schemas) : "", has_schemas ? ")" : "",
	                 table.empty() ? "" : "AND relname=", table.empty() ? "" : PostgresUtils::WriteLiteral(table));
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

std::string PostgresTableSet::GetInitializeQueryInformationSchema(const std::string &schema, std::string_view table) {
	return GetInitializeQueryInformationSchema(std::vector<std::string> {schema}, table);
}

std::string PostgresTableSet::GetInitializeQueryInformationSchema(const std::vector<std::string> &schemas, std::string_view table) {
	constexpr std::string_view base_query = R"(
SELECT table_schema AS namespace_id, table_name AS relname, 0 AS relpages, column_name AS attname,
    data_type AS type_name, -1 AS type_modifier, 0 AS ndim, ordinal_position AS attnum,
    CASE WHEN is_nullable = 'NO' THEN 't' ELSE 'f' END AS notnull,
    NULL AS constraint_id, NULL AS constraint_type, NULL AS constraint_key,
    NULL AS type_schema, NULL AS column_comment, NULL AS table_comment, NULL AS type_kind, NULL AS element_kind,
    (SELECT CASE t.table_type WHEN 'VIEW' THEN 'v' ELSE 'r' END FROM information_schema.tables t
     WHERE t.table_schema = columns.table_schema AND t.table_name = columns.table_name) AS relkind
FROM information_schema.columns
WHERE table_schema NOT IN ('information_schema', 'pg_catalog', 'pg_toast') ${CONDITION}
ORDER BY table_schema, table_name, ordinal_position;
)";
	const bool has_schemas = !schemas.empty();
	const auto condition =
	    absl::StrCat(has_schemas ? "AND table_schema IN (" : "",
	                 has_schemas ? PostgresUtils::WriteLiteralsCommaSeparated(schemas) : "", has_schemas ? ")" : "",
	                 table.empty() ? "" : " AND table_name=", table.empty() ? "" : PostgresUtils::WriteLiteral(table));
	return absl::StrReplaceAll(base_query, {{"${CONDITION}", condition}});
}

void PostgresTableSet::AddColumn(optional_ptr<PostgresTransaction> transaction,
                                 optional_ptr<PostgresSchemaEntry> schema, const PostgresTypeConfig &type_config,
                                 PostgresResult &result, idx_t row, PostgresTableInfo &table_info) {
	PostgresTypeData type_info;
	idx_t column_index = 3;
	auto column_name = result.GetString(row, column_index);
	type_info.type_name = PostgresUtils::DataTypeToTypeName(result.GetString(row, column_index + 1));
	type_info.type_modifier = result.GetInt64(row, column_index + 2);
	type_info.array_dimensions = result.GetInt64(row, column_index + 3);
	bool is_not_null = result.GetBool(row, column_index + 5);
	std::string column_comment = result.IsNull(row, 13) ? "" : result.GetString(row, 13);
	idx_t type_schema_index = column_index + 9;
	if (!result.IsNull(row, type_schema_index)) {
		type_info.type_schema = result.GetString(row, type_schema_index);
	}
	if (!result.IsNull(row, 15)) {
		const auto type_kind = result.GetStringRef(row, 15);
		type_info.type_kind = type_kind.GetSize() == 0 ? 0 : type_kind.GetData()[0];
	}
	if (!result.IsNull(row, 16)) {
		const auto element_kind = result.GetStringRef(row, 16);
		type_info.element_kind = element_kind.GetSize() == 0 ? 0 : element_kind.GetData()[0];
	}
	std::string default_value;

	PostgresType postgres_type;
	auto column_type = PostgresUtils::TypeToLogicalType(transaction, schema, type_config, type_info, postgres_type);
	table_info.postgres_types.push_back(std::move(postgres_type));
	table_info.postgres_names.push_back(column_name);
	ColumnDefinition column(Identifier(std::move(column_name)), std::move(column_type));
	if (!column_comment.empty()) {
		column.SetComment(Value(std::move(column_comment)));
	}
	if (!default_value.empty()) {
		auto expressions = Parser::GetBuiltinParser().ParseExpressionList(default_value);
		if (expressions.empty()) {
			throw InternalException("Expression list is empty");
		}
		column.SetDefaultValue(std::move(expressions[0]));
	}
	auto &create_info = *table_info.create_info;
	if (!result.IsNull(row, 7)) {
		auto attnum = result.GetInt64(row, 7);
		table_info.attnum_to_logical[attnum] = create_info.columns.LogicalColumnCount();
	}
	if (is_not_null) {
		create_info.constraints.push_back(
		    std::make_unique<NotNullConstraint>(LogicalIndex(create_info.columns.PhysicalColumnCount())));
	}
	create_info.columns.AddColumn(std::move(column));
}

void PostgresTableSet::AddConstraint(PostgresResult &result, idx_t row, PostgresTableInfo &table_info) {
	idx_t column_index = 9;
	auto constraint_type = result.GetString(row, column_index + 1);
	auto constraint_key = result.GetString(row, column_index + 2);
	if (constraint_key.empty() || constraint_key.front() != '{' || constraint_key.back() != '}') {
		// invalid constraint key
		D_ASSERT(0);
		return;
	}

	auto &create_info = *table_info.create_info;
	const auto keys = std::string_view(constraint_key).substr(1, constraint_key.size() - 2);
	std::vector<std::string_view> splits = absl::StrSplit(keys, ',', absl::SkipEmpty());
	if (splits.empty()) {
		splits.push_back(keys);
	}
	std::vector<Identifier> columns;
	for (auto split : splits) {
		int64_t attnum;
		if (fast_float::from_chars(split.data(), split.data() + split.size(), attnum).ec != std::errc()) {
			throw IOException("Invalid Postgres constraint key \"%s\"", constraint_key);
		}
		auto entry = table_info.attnum_to_logical.find(attnum);
		if (entry == table_info.attnum_to_logical.end()) {
			return;
		}
		columns.push_back(create_info.columns.GetColumn(LogicalIndex(entry->second)).Name());
	}

	create_info.constraints.push_back(std::make_unique<UniqueConstraint>(std::move(columns), constraint_type == "p"));
}

void PostgresTableSet::AddColumnOrConstraint(optional_ptr<PostgresTransaction> transaction,
                                             optional_ptr<PostgresSchemaEntry> schema,
                                             const PostgresTypeConfig &type_config, PostgresResult &result, idx_t row,
                                             PostgresTableInfo &table_info) {
	if (result.IsNull(row, 3)) {
		// constraint
		AddConstraint(result, row, table_info);
	} else {
		AddColumn(transaction, schema, type_config, result, row, table_info);
	}
}

void PostgresTableSet::CreateEntries(PostgresTransaction &transaction, PostgresResult &result, idx_t start, idx_t end) {
	std::vector<std::unique_ptr<PostgresTableInfo>> tables;
	std::unique_ptr<PostgresTableInfo> info;

	auto type_config = PostgresTypeConfig::FromContext(transaction.GetContext());
	for (idx_t row = start; row < end; row++) {
		auto table_name = result.GetString(row, 1);
		if (!info || info->GetTableName() != table_name) {
			if (info) {
				tables.push_back(std::move(info));
			}
			info = std::make_unique<PostgresTableInfo>(schema, table_name);
			info->approx_num_pages = result.IsNull(row, 2) ? 0 : result.GetInt64(row, 2);
			info->is_view = !result.IsNull(row, 17) && result.GetString(row, 17) == "v";
			// Read table-level comment from column 14
			if (!result.IsNull(row, 14)) {
				info->create_info->comment = Value(result.GetString(row, 14));
			}
		}
		AddColumnOrConstraint(&transaction, &schema, type_config, result, row, *info);
	}
	if (info) {
		tables.push_back(std::move(info));
	}
	for (auto &tbl_info : tables) {
		auto table_entry = std::make_shared<PostgresTableEntry>(catalog, schema, *tbl_info);
		CreateEntry(transaction, std::move(table_entry));
	}
}

void PostgresTableSet::LoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (table_result) {
		CreateEntries(transaction, table_result->GetResult(), table_result->start, table_result->end);
		table_result.reset();
	} else {
		auto query = PostgresUtils::UseInformationSchemaIntrospection(context)
		                 ? GetInitializeQueryInformationSchema(schema.name.GetIdentifierName())
		                 : GetInitializeQuery(schema.name.GetIdentifierName());

		auto result = transaction.Query(query);
		auto rows = result->Count();

		CreateEntries(transaction, *result, 0, rows);
	}
}

std::string PostgresTableSet::GetStalenessQuery(ClientContext &context) const {
	if (!PostgresUtils::StalenessQueryEnabled(context)) {
		return {};
	}
	const auto custom_query = PostgresUtils::GetCustomStalenessQuery(context);
	if (!custom_query.empty()) {
		return absl::StrReplaceAll(custom_query,
		                           {{"${SCHEMA}", PostgresUtils::WriteLiteral(schema.name.GetIdentifierName())}});
	}
	constexpr std::string_view base_query = R"(
SELECT pg_class.oid, relname, pg_class.xmin
FROM pg_class
JOIN pg_namespace ON relnamespace = pg_namespace.oid
WHERE relkind IN ('r', 'v', 'm', 'f', 'p') AND pg_namespace.nspname = ${SCHEMA}
ORDER BY pg_class.oid;
)";
	return absl::StrReplaceAll(base_query,
	                           {{"${SCHEMA}", PostgresUtils::WriteLiteral(schema.name.GetIdentifierName())}});
}

std::unique_ptr<PostgresTableInfo> PostgresTableSet::GetTableInfo(PostgresTransaction &transaction,
                                                             PostgresSchemaEntry &schema, const std::string &table_name) {
	auto query = PostgresUtils::UseInformationSchemaIntrospection(transaction.GetContext())
	                 ? GetInitializeQueryInformationSchema(schema.name.GetIdentifierName(), table_name)
	                 : GetInitializeQuery(schema.name.GetIdentifierName(), table_name);
	auto result = transaction.Query(query);
	auto rows = result->Count();
	if (rows == 0) {
		return nullptr;
	}
	auto table_info = std::make_unique<PostgresTableInfo>(schema, table_name);
	auto type_config = PostgresTypeConfig::FromContext(transaction.GetContext());
	for (idx_t row = 0; row < rows; row++) {
		AddColumnOrConstraint(&transaction, &schema, type_config, *result, row, *table_info);
	}
	table_info->approx_num_pages = result->IsNull(0, 2) ? 0 : result->GetInt64(0, 2);
	table_info->is_view = !result->IsNull(0, 17) && result->GetString(0, 17) == "v";
	// Read table-level comment from 14
	if (!result->IsNull(0, 14)) {
		table_info->create_info->comment = Value(result->GetString(0, 14));
	}
	return table_info;
}

std::unique_ptr<PostgresTableInfo> PostgresTableSet::GetTableInfo(ClientContext &context, PostgresConnection &connection,
                                                             const std::string &schema_name, const std::string &table_name) {
	auto query = PostgresUtils::UseInformationSchemaIntrospection(context)
	                 ? GetInitializeQueryInformationSchema(schema_name, table_name)
	                 : GetInitializeQuery(schema_name, table_name);
	auto result = connection.Query(context, query);
	auto rows = result->Count();
	if (rows == 0) {
		throw InvalidInputException("Table %s does not contain any columns.", table_name);
	}
	auto table_info = std::make_unique<PostgresTableInfo>(schema_name, table_name);
	auto type_config = PostgresTypeConfig::FromContext(context);
	for (idx_t row = 0; row < rows; row++) {
		AddColumnOrConstraint(nullptr, nullptr, type_config, *result, row, *table_info);
	}
	table_info->approx_num_pages = result->IsNull(0, 2) ? 0 : result->GetInt64(0, 2);
	table_info->is_view = !result->IsNull(0, 17) && result->GetString(0, 17) == "v";
	// Read table-level comment
	if (!result->IsNull(0, 14)) {
		table_info->create_info->comment = Value(result->GetString(0, 14));
	}
	return table_info;
}

optional_ptr<CatalogEntry> PostgresTableSet::ReloadEntry(PostgresTransaction &transaction, const std::string &table_name) {
	auto table_info = GetTableInfo(transaction, schema, table_name);
	if (!table_info) {
		return nullptr;
	}
	auto table_entry = std::make_shared<PostgresTableEntry>(catalog, schema, *table_info);
	auto result = CreateEntry(transaction, std::move(table_entry));
	RefreshStalenessSignature(transaction, /*use_transaction_connection=*/false);
	return result;
}

// FIXME - this is almost entirely copied from TableCatalogEntry::ColumnsToSQL - should be unified
std::string PostgresColumnsToSQL(const ColumnList &columns, const std::vector<std::unique_ptr<Constraint>> &constraints) {
	// find all columns that have NOT NULL specified, but are NOT primary key
	// columns
	logical_index_set_t not_null_columns;
	logical_index_set_t unique_columns;
	logical_index_set_t pk_columns;
	irs::containers::NodeHashSet<std::string> multi_key_pks;
	std::vector<std::string> extra_constraints;
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			auto &not_null = constraint->Cast<NotNullConstraint>();
			not_null_columns.insert(not_null.index);
		} else if (constraint->type == ConstraintType::UNIQUE) {
			auto &pk = constraint->Cast<UniqueConstraint>();
			if (pk.index.index != DConstants::INVALID_INDEX) {
				// no columns specified: single column constraint
				if (pk.is_primary_key) {
					pk_columns.insert(pk.index);
				} else {
					unique_columns.insert(pk.index);
				}
			} else {
				// multi-column constraint, this constraint needs to go at the end after
				// all columns
				if (pk.is_primary_key) {
					// multi key pk column: insert set of columns into multi_key_pks
					for (auto &col : pk.columns) {
						multi_key_pks.insert(col.GetIdentifierName());
					}
				}
				extra_constraints.push_back(
				    absl::StrCat(pk.is_primary_key ? "PRIMARY KEY(" : "UNIQUE(",
				                 absl::StrJoin(pk.columns, ", ",
				                               [](std::string *out, const Identifier &column) {
					                               absl::StrAppend(
					                                   out, PostgresUtils::WriteIdentifier(column.GetIdentifierName()));
				                               }),
				                 ")"));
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

	const auto column_definitions = absl::StrJoin(
	    std::views::iota(idx_t {0}, columns.LogicalColumnCount()), ", ", [&](std::string *out, idx_t i) {
		    auto &column = columns.GetColumn(LogicalIndex(i));
		    const bool not_null = not_null_columns.contains(column.Logical());
		    const bool is_single_key_pk = pk_columns.contains(column.Logical());
		    const bool is_multi_key_pk = multi_key_pks.contains(column.Name().GetIdentifierName());
		    const bool is_unique = unique_columns.contains(column.Logical());
		    absl::StrAppend(out, PostgresUtils::WriteIdentifier(column.Name().GetIdentifierName()), " ",
		                    PostgresUtils::TypeToString(column.Type()),
		                    not_null && !is_single_key_pk && !is_multi_key_pk ? " NOT NULL" : "",
		                    is_single_key_pk ? " PRIMARY KEY" : "", is_unique ? " UNIQUE" : "");
		    if (column.Generated()) {
			    absl::StrAppend(out, " GENERATED ALWAYS AS(", column.GeneratedExpression().ToString(), ")");
		    } else if (column.HasDefaultValue()) {
			    absl::StrAppend(out, " DEFAULT(", column.DefaultValue().ToString(), ")");
		    }
	    });
	// print any extra constraints that still need to be printed
	return absl::StrCat("(", column_definitions, extra_constraints.empty() ? "" : ", ",
	                    absl::StrJoin(extra_constraints, ", "), ")");
}

std::string GetPostgresCreateTable(CreateTableInfo &info) {
	for (idx_t i = 0; i < info.columns.LogicalColumnCount(); i++) {
		auto &col = info.columns.GetColumnMutable(LogicalIndex(i));
		col.SetType(PostgresUtils::ToPostgresType(col.Type()));
	}

	const auto &schema_name = info.GetQualifiedName().Schema();
	return absl::StrCat("CREATE TABLE ", info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    schema_name.empty() ? std::string() : PostgresUtils::WriteIdentifier(schema_name.GetIdentifierName()),
	                    schema_name.empty() ? "" : ".",
	                    PostgresUtils::WriteIdentifier(info.GetTableName().GetIdentifierName()),
	                    PostgresColumnsToSQL(info.columns, info.constraints), ";");
}

optional_ptr<CatalogEntry> PostgresTableSet::CreateTable(PostgresTransaction &transaction, BoundCreateTableInfo &info) {
	auto create_sql = GetPostgresCreateTable(info.Base());
	transaction.Query(create_sql);
	auto tbl_entry = std::make_shared<PostgresTableEntry>(catalog, schema, info.Base());
	auto result = CreateEntry(transaction, std::move(tbl_entry));
	RefreshStalenessSignature(transaction, /*use_transaction_connection=*/true);
	return result;
}

std::string PostgresTableSet::GetAlterTablePrefix(const std::string &name, optional_ptr<CatalogEntry> entry) {
	return absl::StrCat("ALTER TABLE ", PostgresUtils::WriteIdentifier(schema.name.GetIdentifierName()), ".",
	                    PostgresUtils::WriteIdentifier(entry ? entry->name.GetIdentifierName() : name));
}

std::string PostgresTableSet::GetAlterTableColumnName(const std::string &name, optional_ptr<CatalogEntry> entry) {
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return name;
	}
	auto &table = entry->Cast<PostgresTableEntry>();
	Identifier column_name = Identifier(name);
	auto column_index = table.GetColumnIndex(column_name, true);
	if (!column_index.IsValid()) {
		return name;
	}
	return table.postgres_names[column_index.index];
}

std::string PostgresTableSet::GetAlterTablePrefix(ClientContext &context, PostgresTransaction &transaction,
                                             const std::string &name) {
	auto entry = GetEntry(context, transaction, name);
	return GetAlterTablePrefix(name, entry);
}

void PostgresTableSet::AlterTable(ClientContext &context, PostgresTransaction &transaction, RenameTableInfo &info) {
	const auto prefix =
	    GetAlterTablePrefix(context, transaction, info.GetQualifiedName().Name().GetIdentifierName());
	transaction.Query(
	    absl::StrCat(prefix, " RENAME TO ", PostgresUtils::WriteIdentifier(info.new_table_name.GetIdentifierName())));
}

void PostgresTableSet::AlterTable(ClientContext &context, PostgresTransaction &transaction, RenameColumnInfo &info) {
	auto entry = GetEntry(context, transaction, info.GetQualifiedName().Name().GetIdentifierName());
	const auto prefix = GetAlterTablePrefix(info.GetQualifiedName().Name().GetIdentifierName(), entry);
	transaction.Query(absl::StrCat(
	    prefix, " RENAME COLUMN  ",
	    PostgresUtils::WriteIdentifier(GetAlterTableColumnName(info.old_name.GetIdentifierName(), entry)), " TO ",
	    PostgresUtils::WriteIdentifier(info.new_name.GetIdentifierName())));
}

void PostgresTableSet::AlterTable(ClientContext &context, PostgresTransaction &transaction, AddColumnInfo &info) {
	const auto prefix =
	    GetAlterTablePrefix(context, transaction, info.GetQualifiedName().Name().GetIdentifierName());
	const bool has_default = info.new_column.HasDefaultValue();
	std::string default_value;
	if (has_default) {
		const ParsedExpression &default_expr = info.new_column.DefaultValue();
		if (default_expr.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			throw BinderException("Unsupported ALTER TABLE DEFAULT expression type - "
			                      "only constant DEFAULT expressions are supported");
		}
		const ConstantExpression &default_const_expr = default_expr.Cast<ConstantExpression>();
		default_value = default_const_expr.GetLiteral().ToValue().ToSQLString();
	}

	transaction.Query(absl::StrCat(prefix, " ADD COLUMN  ", info.if_column_not_exists ? "IF NOT EXISTS " : "",
	                               PostgresUtils::WriteIdentifier(info.new_column.Name().GetIdentifierName()), " ",
	                               info.new_column.Type().ToString(), has_default ? " DEFAULT " : "",
	                               default_value));
}

void PostgresTableSet::AlterTable(ClientContext &context, PostgresTransaction &transaction, RemoveColumnInfo &info) {
	auto entry = GetEntry(context, transaction, info.GetQualifiedName().Name().GetIdentifierName());
	const auto prefix = GetAlterTablePrefix(info.GetQualifiedName().Name().GetIdentifierName(), entry);
	transaction.Query(absl::StrCat(
	    prefix, " DROP COLUMN  ", info.if_column_exists ? "IF EXISTS " : "",
	    PostgresUtils::WriteIdentifier(GetAlterTableColumnName(info.removed_column.GetIdentifierName(), entry))));
}

void PostgresTableSet::AlterTable(ClientContext &context, PostgresTransaction &transaction, AlterTableInfo &alter) {
	switch (alter.alter_table_type) {
	case AlterTableType::RENAME_TABLE:
		AlterTable(context, transaction, alter.Cast<RenameTableInfo>());
		break;
	case AlterTableType::RENAME_COLUMN:
		AlterTable(context, transaction, alter.Cast<RenameColumnInfo>());
		break;
	case AlterTableType::ADD_COLUMN:
		AlterTable(context, transaction, alter.Cast<AddColumnInfo>());
		break;
	case AlterTableType::REMOVE_COLUMN:
		AlterTable(context, transaction, alter.Cast<RemoveColumnInfo>());
		break;
	default:
		throw BinderException("Unsupported ALTER TABLE type - Postgres tables only "
		                      "support RENAME TABLE, RENAME COLUMN, "
		                      "ADD COLUMN and DROP COLUMN");
	}
	ClearEntries();
}
} // namespace duckdb

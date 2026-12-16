#include "iresearch/duckdb.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

#include "iresearch/clickhouse/clickhouse_types.hpp"

#include <clickhouse/client.h>
#include <clickhouse/block.h>
#include <clickhouse/columns/string.h>
#include <clickhouse/columns/numeric.h>
#include <clickhouse/exceptions.h>

#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_schema_entry.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"

namespace duckdb {

ClickHouseSchemaEntry::ClickHouseSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, std::string database_p)
    : SchemaCatalogEntry(catalog, info), database(std::move(database_p)) {
}

ClickHouseCatalog &ClickHouseSchemaEntry::GetClickHouseCatalog() {
	return catalog.Cast<ClickHouseCatalog>();
}

static void RunClickHouseDDL(optional_ptr<ClientContext> context, ClickHouseCatalog &ch_catalog, const std::string &sql) {
	auto conn = ch_catalog.GetConnectionPool().GetConnection();
	try {
		conn->Execute(context, sql);
	} catch (const clickhouse::Error &e) {
		conn.Invalidate();
		ClickHouseConnection::ThrowError("running DDL", sql, e);
	} catch (...) {
		// Socket-level failures (std::system_error) and exceptions thrown by
		// block callbacks are not clickhouse::Error; the connection may be
		// mid-stream either way, so never hand it back to the pool.
		conn.Invalidate();
		throw;
	}
}

// Render a *constant* column DEFAULT into ClickHouse DDL. Non-constant defaults
// (e.g. now(), nextval) are dropped rather than mistranslated -- matching the
// postgres connector, which only forwards defaults it can render safely.
static std::string RenderConstantDefault(const ColumnDefinition &col) {
	if (!col.HasDefaultValue()) {
		return "";
	}
	auto &expr = col.DefaultValue();
	if (expr.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return "";
	}
	auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.IsNull()) {
		return "";
	}
	// The stored default_expression round-trips through LoadTableEntry's
	// constants-only parser, so render plain literals here rather than the
	// typed casts (toDecimal128 / toDate32 / ...) ClickHouseValueLiteral uses
	// for filter/assignment exactness -- in a DEFAULT the column type already
	// governs, and a function expression would be dropped on reload.
	switch (value.type().id()) {
	case LogicalTypeId::DECIMAL:
		return value.ToString();
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::UUID:
		return ClickHouseStringLiteral(value.ToString());
	default:
		break;
	}
	try {
		return ClickHouseValueLiteral(value);
	} catch (const irs::SqlException &ex) {
		if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
			throw;
		}
		// A constant with no exact ClickHouse literal form (nested types): drop the
		// default rather than mistranslate it.
		return "";
	}
}

static std::string GetCreateTableSQL(const std::string &database, CreateTableInfo &info) {
	auto &columns = info.columns;

	std::vector<idx_t> not_null_columns;
	std::vector<std::string_view> order_by;
	for (auto &constraint : info.constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			not_null_columns.push_back(constraint->Cast<NotNullConstraint>().index.index);
		} else if (constraint->type == ConstraintType::UNIQUE) {
			auto &unique = constraint->Cast<UniqueConstraint>();
			if (!unique.IsPrimaryKey()) {
				continue;
			}
			if (unique.HasIndex()) {
				order_by.push_back(columns.GetColumn(unique.GetIndex()).Name().GetIdentifierName());
			} else {
				for (auto &col_name : unique.GetColumnNames()) {
					order_by.push_back(col_name.GetIdentifierName());
				}
			}
		}
	}
	auto is_not_null = [&](idx_t logical_index, std::string_view col_name) {
		return absl::c_linear_search(not_null_columns, logical_index) || absl::c_linear_search(order_by, col_name);
	};
	const auto column_definitions = absl::StrJoin(
	    std::views::iota(idx_t {0}, columns.LogicalColumnCount()), ", ", [&](std::string *out, idx_t i) {
		    auto &col = columns.GetColumn(LogicalIndex(i));
		    const auto &name = col.Name().GetIdentifierName();
		    const auto type = LogicalTypeToClickHouseType(col.Type(), !is_not_null(i, name));
		    const auto default_literal = RenderConstantDefault(col);
		    absl::StrAppend(out, ClickHouseQuoteIdentifier(name), " ", type, default_literal.empty() ? "" : " DEFAULT ",
		                    default_literal);
	    });
	const auto order_by_keys = absl::StrJoin(order_by, ", ", [](std::string *out, std::string_view key) {
		absl::StrAppend(out, ClickHouseQuoteIdentifier(key));
	});

	// Conflict handling is delegated to ClickHouse: OR REPLACE / IF NOT EXISTS are
	// atomic server-side, where a client-side probe/drop sequence is racy and costs
	// extra round-trips.
	return absl::StrCat("CREATE ", info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "OR REPLACE " : "",
	                    "TABLE ", info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    ClickHouseQuoteIdentifier(database), ".",
	                    ClickHouseQuoteIdentifier(info.GetTableName().GetIdentifierName()), " (", column_definitions,
	                    ") ENGINE = MergeTree ORDER BY ", order_by.empty() ? "tuple()" : "(", order_by_keys,
	                    order_by.empty() ? "" : ")");
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateTable(CatalogTransaction transaction,
                                                              BoundCreateTableInfo &info) {
	auto &base = info.Base();

	// OR REPLACE / IF NOT EXISTS are rendered into the DDL (see GetCreateTableSQL):
	// ClickHouse resolves the conflict atomically, and a plain CREATE on an existing
	// table is its loud "already exists" error -- no client-side probe or drop needed.
	RunClickHouseDDL(transaction.context, GetClickHouseCatalog(), GetCreateTableSQL(database, base));

	{
		absl::MutexLock l(tables_lock);
		RetireTableLocked(base.GetTableName().GetIdentifierName());
	}
	return &GetOrCreateTableEntry(transaction.context, base.GetTableName().GetIdentifierName());
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateFunction(CatalogTransaction transaction,
                                                                 CreateFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create function"));
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                              TableCatalogEntry &table) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create index"));
}

// The view's parsed SELECT references ClickHouse tables via this catalog's ATTACH
// alias, e.g. `ch`.`db`.`t` -- a three-part name that ClickHouse (which knows only
// `db`.`t`) cannot parse. Strip the catalog qualifier from every table reference,
// including those nested in joins and sub-queries, before rendering the DDL. A
// reference qualified with a DIFFERENT catalog is REFUSED, not silently
// retargeted: blanking `other_ch.db.t` -> `db.t` would run it on this server and
// read the wrong table.
static void StripCatalogFromTableRef(TableRef &ref, const std::string &catalog_name);
static void StripCatalogFromQueryNode(QueryNode &node, const std::string &catalog_name);

static void StripCatalogFromExpression(std::unique_ptr<ParsedExpression> &expr, const std::string &catalog_name) {
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr->Cast<SubqueryExpression>();
		if (subquery.Subquery() && subquery.Subquery()->node) {
			StripCatalogFromQueryNode(*subquery.Subquery()->node, catalog_name);
		}
	} else if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		// DuckDB renders COUNT(*) as count_star(); ClickHouse spells it count().
		auto &func = expr->Cast<FunctionExpression>();
		if (func.FunctionName() == "count_star" && func.GetArguments().empty()) {
			func.SetFunctionName("count");
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](std::unique_ptr<ParsedExpression> &child) { StripCatalogFromExpression(child, catalog_name); });
}

static void StripCatalogFromTableRef(TableRef &ref, const std::string &catalog_name) {
	// Leaf action only. EnumerateQueryNodeChildren / EnumerateTableRefChildren already
	// invoke this callback on every nested table ref (joins, sub-queries) -- and
	// EnumerateTableRefChildren calls ref_callback on the ref itself at the end, so
	// re-entering Enumerate here would recurse on `ref` forever (stack overflow).
	if (ref.type != TableReferenceType::BASE_TABLE) {
		return;
	}
	auto &base = ref.Cast<BaseTableRef>();
	const auto &catalog = base.GetQualifiedName().Catalog();
	// Only strip our own catalog's qualifier. A different catalog would be
	// silently rewritten to run on THIS server against a same-named table --
	// wrong data -- so refuse it instead.
	if (!catalog.empty() && !(catalog == catalog_name)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("cannot create a ClickHouse view whose query references table \"",
		                        base.GetQualifiedName().Name().GetIdentifierName(), "\" in a different catalog \"",
		                        catalog.GetIdentifierName(),
		                        "\": a ClickHouse view can only read tables in its own server (\"", catalog_name, "\")"));
	}
	base.SetQualifiedName(Identifier(), base.GetQualifiedName().Schema(), base.GetQualifiedName().Name());
}

static void StripCatalogFromQueryNode(QueryNode &node, const std::string &catalog_name) {
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](std::unique_ptr<ParsedExpression> &child) { StripCatalogFromExpression(child, catalog_name); },
	    [&](TableRef &ref) { StripCatalogFromTableRef(ref, catalog_name); });
}

static std::string GetCreateViewSQL(const std::string &catalog_name, const std::string &database, CreateViewInfo &info) {
	// ClickHouse CREATE VIEW takes no column-alias list after the name (unlike
	// postgres); the SELECT's own output names define the view's columns. Render a
	// catalog-stripped copy of the query so its table references are valid CH SQL.
	auto query = info.query->Copy();
	auto &select = query->Cast<SelectStatement>();
	if (select.node) {
		StripCatalogFromQueryNode(*select.node, catalog_name);
	}
	// Conflict handling delegated to ClickHouse (atomic OR REPLACE / IF NOT EXISTS),
	// as in GetCreateTableSQL.
	return absl::StrCat("CREATE ", info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "OR REPLACE " : "",
	                    "VIEW ", info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    ClickHouseQuoteIdentifier(database), ".",
	                    ClickHouseQuoteIdentifier(info.GetViewName().GetIdentifierName()), " AS ", select.ToString());
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	if (!info.query) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Cannot create a ClickHouse view from an empty SQL statement"));
	}
	// Conflict handling delegated to ClickHouse, as in CreateTable.
	RunClickHouseDDL(transaction.context, GetClickHouseCatalog(),
	                 GetCreateViewSQL(GetClickHouseCatalog().GetName().GetIdentifierName(), database, info));
	{
		absl::MutexLock l(tables_lock);
		RetireTableLocked(info.GetViewName().GetIdentifierName());
	}
	return &GetOrCreateTableEntry(transaction.context, info.GetViewName().GetIdentifierName());
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateSequence(CatalogTransaction transaction,
                                                                 CreateSequenceInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create sequence"));
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                      CreateTableFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create table function"));
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                                     CreateCopyFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create copy function"));
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                       CreatePragmaFunctionInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create pragma function"));
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateCollation(CatalogTransaction transaction,
                                                                  CreateCollationInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create collation"));
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("ClickHouse databases are read-only: cannot create type"));
}

void ClickHouseSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type != AlterType::ALTER_TABLE) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ClickHouse: only ALTER TABLE is supported"));
	}
	auto &alter = info.Cast<AlterTableInfo>();
	const auto quoted_database = ClickHouseQuoteIdentifier(database);
	const auto quoted_table = ClickHouseQuoteIdentifier(alter.GetQualifiedName().Name().GetIdentifierName());

	const auto sql = [&]() -> std::string {
		switch (alter.alter_table_type) {
		case AlterTableType::RENAME_TABLE: {
			auto &rename = alter.Cast<RenameTableInfo>();
			return absl::StrCat("RENAME TABLE ", quoted_database, ".", quoted_table, " TO ", quoted_database, ".",
			                    ClickHouseQuoteIdentifier(rename.new_table_name.GetIdentifierName()));
		}
		case AlterTableType::RENAME_COLUMN: {
			auto &rename = alter.Cast<RenameColumnInfo>();
			return absl::StrCat("ALTER TABLE ", quoted_database, ".", quoted_table, " RENAME COLUMN ",
			                    ClickHouseQuoteIdentifier(rename.old_name.GetIdentifierName()), " TO ",
			                    ClickHouseQuoteIdentifier(rename.new_name.GetIdentifierName()));
		}
		case AlterTableType::ADD_COLUMN: {
			auto &add = alter.Cast<AddColumnInfo>();
			return absl::StrCat("ALTER TABLE ", quoted_database, ".", quoted_table, " ADD COLUMN ",
			                    ClickHouseQuoteIdentifier(add.new_column.Name().GetIdentifierName()), " ",
			                    LogicalTypeToClickHouseType(add.new_column.Type(), true));
		}
		case AlterTableType::REMOVE_COLUMN: {
			auto &remove = alter.Cast<RemoveColumnInfo>();
			return absl::StrCat("ALTER TABLE ", quoted_database, ".", quoted_table, " DROP COLUMN ",
			                    ClickHouseQuoteIdentifier(remove.removed_column.GetIdentifierName()));
		}
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("ClickHouse: unsupported ALTER TABLE operation"));
		}
	}();

	RunClickHouseDDL(transaction.context, GetClickHouseCatalog(), sql);
	absl::MutexLock l(tables_lock);
	RetireTableLocked(alter.GetQualifiedName().Name().GetIdentifierName());
}

ClickHouseTableEntry &ClickHouseSchemaEntry::LoadTableEntry(optional_ptr<ClientContext> context,
                                                            const std::string &table_name) {
	// The pg_array_as_varchar analog: ch_binary_as_blob widens String/FixedString
	// to BLOB for attached tables too, not just ad-hoc scans. Changing the setting
	// clears the catalog caches (ClearCacheOnSetting), so cached entries never
	// carry a stale mapping.
	bool binary_as_blob = false;
	if (context) {
		Value binary_setting;
		if (context->TryGetCurrentSetting("ch_binary_as_blob", binary_setting)) {
			binary_as_blob = BooleanValue::Get(binary_setting);
		}
	}
	auto &clickhouse_catalog = GetClickHouseCatalog();
	auto &params = clickhouse_catalog.GetConnectionParams();

	CreateTableInfo create_info;
	create_info.SetSchema(Identifier(name));
	create_info.SetName(Identifier(table_name));

	// PK columns from the engine's own metadata. ClickHouse's primary key is the
	// MergeTree sorting prefix -- not a uniqueness constraint -- but it is the
	// stable lookup key serenedb keys an inverted index on (PkSpec::ExternalDBKey).
	std::vector<Identifier> pk_columns;
	std::vector<std::string> clickhouse_types;
	std::vector<bool> stringified_columns;
	{
		std::string sql = absl::StrCat(
		    "SELECT name, type, is_in_primary_key, default_kind, default_expression FROM system.columns WHERE "
		    "database = ",
		    ClickHouseStringLiteral(database), " AND table = ", ClickHouseStringLiteral(table_name),
		    " ORDER BY position");
		auto conn = clickhouse_catalog.GetConnectionPool().GetConnection();
		try {
			conn->Select(context, sql, [&](const clickhouse::Block &block) {
				if (block.GetColumnCount() == 0) {
					return;
				}
				auto names = block[0]->As<clickhouse::ColumnString>();
				auto types = block[1]->As<clickhouse::ColumnString>();
				auto in_pk = block[2]->As<clickhouse::ColumnUInt8>();
				auto def_kinds = block.GetColumnCount() > 4 ? block[3]->As<clickhouse::ColumnString>() : nullptr;
				auto def_exprs = block.GetColumnCount() > 4 ? block[4]->As<clickhouse::ColumnString>() : nullptr;
				for (size_t row = 0; row < block.GetRowCount(); row++) {
					const auto column_name = names->At(row);
					std::string type_str(types->At(row));
					LogicalType logical_type;
					bool needs_to_string = false;
					try {
						logical_type = ClickHouseTypeStringToLogicalType(type_str);
					} catch (const irs::SqlException &ex) {
						if (ex.Error().errcode != ERRCODE_FEATURE_NOT_SUPPORTED) {
							throw;
						}
						// A column type with no DuckDB mapping must not make the WHOLE
						// table unreadable: degrade this column to VARCHAR; the scan
						// projects toString(col) so the wire carries a plain String.
						logical_type = LogicalType::VARCHAR;
						needs_to_string = true;
					}
					if (binary_as_blob && (type_str == "String" || type_str.rfind("FixedString(", 0) == 0)) {
						logical_type = LogicalType::BLOB;
					}
					ColumnDefinition column(Identifier(column_name), std::move(logical_type));
					// Since the binder materialises INSERT defaults client-side (the
					// input-projection rework), an omitted column no longer reaches the
					// server as "missing" -- surface the remote DEFAULT expression on the
					// column so the projection evaluates it. A ClickHouse-dialect default
					// DuckDB cannot parse degrades to NULL for omitted columns.
					if (def_kinds && def_exprs && def_kinds->At(row) == "DEFAULT") {
						std::string default_expr(def_exprs->At(row));
						if (!default_expr.empty()) {
							try {
								auto expressions = Parser::GetBuiltinParser().ParseExpressionList(default_expr);
								// Constants only: a ClickHouse-dialect function default
								// (today(), toDecimal128(...)) neither parses nor binds as
								// DuckDB SQL; dropping it means an omitted column fills with
								// NULL instead of failing the INSERT at bind.
								if (!expressions.empty() &&
								    expressions[0]->GetExpressionClass() == ExpressionClass::CONSTANT) {
									column.SetDefaultValue(std::move(expressions[0]));
								}
							} catch (...) {
							}
						}
					}
					create_info.columns.AddColumn(std::move(column));
					clickhouse_types.push_back(std::move(type_str));
					stringified_columns.push_back(needs_to_string);
					if (in_pk && in_pk->At(row) != 0) {
						pk_columns.push_back(Identifier(column_name));
					}
				}
			});
		} catch (const clickhouse::Error &e) {
			conn.Invalidate();
			ClickHouseConnection::ThrowError("reading table columns", sql, e);
		} catch (...) {
			// Socket-level failures (std::system_error) and exceptions thrown by
			// block callbacks are not clickhouse::Error; the connection may be
			// mid-stream either way, so never hand it back to the pool.
			conn.Invalidate();
			throw;
		}
	}
	// system.columns returned no rows: the table does not exist (or was dropped
	// concurrently), or is otherwise unreadable. Do not construct + cache a
	// zero-column entry (which would then mis-bind); LookupEntry maps this
	// error to its not-found result.
	if (create_info.columns.LogicalColumnCount() == 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
		                ERR_MSG("ClickHouse table \"", database, "\".\"", table_name,
		                        "\" has no columns (it may have been dropped concurrently)"));
	}
	if (!pk_columns.empty()) {
		create_info.constraints.push_back(std::make_unique<UniqueConstraint>(std::move(pk_columns), /*is_primary_key=*/true));
	}

	auto entry = std::make_unique<ClickHouseTableEntry>(catalog, *this, create_info);
	entry->params = params;
	entry->database = database;
	entry->table = table_name;
	entry->clickhouse_types = std::move(clickhouse_types);
	entry->stringified = std::move(stringified_columns);
	auto &result = *entry;
	tables[table_name] = std::move(entry);
	return result;
}

ClickHouseTableEntry &ClickHouseSchemaEntry::GetOrCreateTableEntry(optional_ptr<ClientContext> context,
                                                                   const std::string &table_name) {
	absl::MutexLock l(tables_lock);
	auto entry = tables.find(table_name);
	if (entry != tables.end()) {
		return *entry->second;
	}
	return LoadTableEntry(context, table_name);
}

void ClickHouseSchemaEntry::RetireTableLocked(const std::string &table_name) {
	auto entry = tables.find(table_name);
	if (entry == tables.end()) {
		return;
	}
	// Move (don't free) the entry so any concurrently-bound statement holding a
	// raw pointer into it stays valid; then drop the name from the live cache.
	retired_tables.push_back(std::move(entry->second));
	tables.erase(entry);
}

void ClickHouseSchemaEntry::ClearCache() {
	absl::MutexLock l(tables_lock);
	for (auto &entry : tables) {
		retired_tables.push_back(std::move(entry.second));
	}
	tables.clear();
}

void ClickHouseSchemaEntry::Scan(ClientContext &context, CatalogType type,
                                 const std::function<void(CatalogEntry &)> &callback) {
	if (type != CatalogType::TABLE_ENTRY) {
		return;
	}
	auto &clickhouse_catalog = GetClickHouseCatalog();

	std::vector<std::string> table_names;
	{
		std::string sql = absl::StrCat("SELECT name FROM system.tables WHERE database = ", ClickHouseStringLiteral(database));
		auto conn = clickhouse_catalog.GetConnectionPool().GetConnection();
		try {
			conn->Select(context, sql, [&](const clickhouse::Block &block) {
				if (block.GetColumnCount() == 0) {
					return;
				}
				auto names = block[0]->As<clickhouse::ColumnString>();
				for (size_t row = 0; row < block.GetRowCount(); row++) {
					table_names.emplace_back(names->At(row));
				}
			});
		} catch (const clickhouse::Error &e) {
			conn.Invalidate();
			ClickHouseConnection::ThrowError("listing tables", sql, e);
		} catch (...) {
			// Socket-level failures (std::system_error) and exceptions thrown by
			// block callbacks are not clickhouse::Error; the connection may be
			// mid-stream either way, so never hand it back to the pool.
			conn.Invalidate();
			throw;
		}
	}

	for (auto &table_name : table_names) {
		// Skip a table that vanished (concurrent DROP between the system.tables listing
		// and the per-table column fetch) or whose columns cannot be mapped yet -- but
		// let connection/protocol errors propagate rather than silently emptying the
		// listing.
		try {
			auto &entry = GetOrCreateTableEntry(&context, table_name);
			callback(entry);
		} catch (const std::exception &ex) {
			const auto code = ErrorData(ex).Code();
			if (ERRCODE_TO_CATEGORY(code) != ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION &&
			    code != ERRCODE_FEATURE_NOT_SUPPORTED) {
				throw;
			}
			continue;
		}
	}
}

void ClickHouseSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Scan without context not supported"));
}

void ClickHouseSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	if (info.type != CatalogType::TABLE_ENTRY && info.type != CatalogType::VIEW_ENTRY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ClickHouse: cannot drop entry of this type"));
	}
	const char *kind = info.type == CatalogType::VIEW_ENTRY ? "VIEW" : "TABLE";
	std::string sql = absl::StrCat("DROP ", kind, " IF EXISTS ", ClickHouseQuoteIdentifier(database), ".",
	                          ClickHouseQuoteIdentifier(info.GetQualifiedName().Name().GetIdentifierName()));
	RunClickHouseDDL(context, GetClickHouseCatalog(), sql);
	absl::MutexLock l(tables_lock);
	RetireTableLocked(info.GetQualifiedName().Name().GetIdentifierName());
}

optional_ptr<CatalogEntry> ClickHouseSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                              const EntryLookupInfo &lookup_info) {
	if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	auto &table_name = lookup_info.GetEntryName();

	{
		absl::MutexLock l(tables_lock);
		auto entry = tables.find(table_name);
		if (entry != tables.end()) {
			return entry->second.get();
		}
	}

	try {
		return &GetOrCreateTableEntry(transaction.context, table_name);
	} catch (const std::exception &ex) {
		if (ERRCODE_TO_CATEGORY(ErrorData(ex).Code()) != ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION) {
			throw;
		}
		return nullptr;
	}
}

} // namespace duckdb

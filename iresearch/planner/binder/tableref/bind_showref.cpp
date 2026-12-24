#include "iresearch/parser/parser.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/pragma/pragma_functions.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/main/settings.hpp"

#include <algorithm>

namespace duckdb {

struct BaseTableColumnInfo {
	optional_ptr<TableCatalogEntry> table = nullptr;
	optional_ptr<const ColumnDefinition> column = nullptr;
};

BaseTableColumnInfo FindBaseTableColumn(LogicalOperator &op, ColumnBinding binding) {
	BaseTableColumnInfo result;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		if (get.table_index != binding.table_index) {
			return result;
		}
		auto table = get.GetTable();
		if (!table) {
			break;
		}
		if (!get.projection_ids.empty()) {
			throw InternalException("Projection ids should not exist here");
		}
		auto base_column_id = get.GetColumnIndex(binding.column_index);
		if (base_column_id.IsVirtualColumn()) {
			//! Virtual column (like ROW_ID) does not have a ColumnDefinition entry in the TableCatalogEntry
			return result;
		}
		result.table = table;
		result.column = &table->GetColumn(LogicalIndex(base_column_id.GetPrimaryIndex()));
		return result;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		if (binding.table_index != projection.table_index) {
			break;
		}
		auto &expr = projection.GetExpression(binding);
		if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			// if the projection at this index only has a column reference we can directly trace it to the base table
			auto &bound_colref = expr.Cast<BoundColumnRefExpression>();
			return FindBaseTableColumn(*projection.children[0], bound_colref.Binding());
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggregate = op.Cast<LogicalAggregate>();
		if (aggregate.grouping_sets.size() > 1 || aggregate.groups.empty()) {
			break;
		}
		optional_ptr<const Expression> source;
		if (binding.table_index == aggregate.group_index) {
			if (aggregate.grouping_sets.empty() || aggregate.grouping_sets[0].contains(binding.column_index)) {
				source = aggregate.GetExpression(binding);
			}
		} else if (binding.table_index == aggregate.aggregate_index) {
			auto &expr = aggregate.GetExpression(binding).Cast<BoundAggregateExpression>();
			if (expr.Function().GetName() == FirstFun::Name && !expr.GetFilter() && expr.GetChildren().size() == 1) {
				source = *expr.GetChildren()[0];
			}
		}
		if (source && source->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			return FindBaseTableColumn(*aggregate.children[0], source->Cast<BoundColumnRefExpression>().Binding());
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_SAMPLE:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		// for any "pass-through" operators - search in children directly
		for (auto &child : op.children) {
			result = FindBaseTableColumn(*child, binding);
			if (result.table) {
				return result;
			}
		}
		break;
	default:
		// unsupported operator
		break;
	}
	return result;
}

BaseTableColumnInfo FindBaseTableColumn(LogicalOperator &op, idx_t column_index) {
	auto bindings = op.GetColumnBindings();
	return FindBaseTableColumn(op, bindings[column_index]);
}

struct ColumnConstraintInfo {
	bool not_null = false;
	bool pk = false;
	bool unique = false;
};

static ColumnConstraintInfo CheckConstraints(TableCatalogEntry &table, const ColumnDefinition &column) {
	ColumnConstraintInfo result;
	for (auto &constraint : table.GetConstraints()) {
		switch (constraint->type) {
		case ConstraintType::NOT_NULL: {
			auto &not_null = constraint->Cast<NotNullConstraint>();
			if (not_null.index == column.Logical()) {
				result.not_null = true;
			}
			break;
		}
		case ConstraintType::UNIQUE: {
			auto &unique = constraint->Cast<UniqueConstraint>();
			bool &constraint_info = unique.IsPrimaryKey() ? result.pk : result.unique;
			if (unique.HasIndex()) {
				if (unique.GetIndex() == column.Logical()) {
					constraint_info = true;
				}
			} else {
				auto &columns = unique.GetColumnNames();
				if (std::find(columns.begin(), columns.end(), column.GetName()) != columns.end()) {
					constraint_info = true;
				}
			}
			break;
		}
		default:
			break;
		}
	}
	return result;
}

static void DescribeTableColumn(TableCatalogEntry &table, const ColumnDefinition &column, DataChunk &output) {
	auto constraint_info = CheckConstraints(table, column);
	output.data[0].Append(Value(column.Name()));
	output.data[1].Append(Value(column.Type().ToString()));
	output.data[2].Append(Value(constraint_info.not_null ? "NO" : "YES"));
	Value key;
	if (constraint_info.pk || constraint_info.unique) {
		key = Value(constraint_info.pk ? "PRI" : "UNI");
	}
	output.data[3].Append(key);
	output.data[4].Append(column.DefaultSQL());
	output.data[5].Append(Value());
}

BoundStatement Binder::BindDescribeQuery(ShowRef &ref) {
	// bind the child plan of the DESCRIBE statement
	auto child_binder = Binder::CreateBinder(context, this);
	auto plan = child_binder->Bind(*ref.query);

	// construct a column data collection with the result
	std::vector<Identifier> return_names = {"column_name", "column_type", "null", "key", "default", "extra"};
	std::vector<LogicalType> return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                                    LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
	DataChunk output;
	output.Initialize(Allocator::Get(context), return_types);

	auto collection = std::make_unique<ColumnDataCollection>(context, return_types);
	ColumnDataAppendState append_state;
	collection->InitializeAppend(append_state);
	for (idx_t column_idx = 0; column_idx < plan.types.size(); column_idx++) {
		// check if we can trace the column to a base table so that we can figure out constraint information
		auto result = FindBaseTableColumn(*plan.plan, column_idx);
		idx_t row_index = output.size();
		auto &alias = plan.names[column_idx];
		if (result.table) {
			// we can! emit the information from the base table directly
			DescribeTableColumn(*result.table, *result.column, output);
			// Override the base column name with the alias if one is specified.
			if (alias != result.column->Name()) {
				output.data[0].SetValue(row_index, Value(alias));
			}
		} else {
			// we cannot - read the type/name from the plan instead
			auto type = plan.types[column_idx];

			// "name", VARCHAR
			output.data[0].Append(Value(alias));
			// "type", VARCHAR
			output.data[1].Append(Value(type.ToString()));
			// "null", VARCHAR
			output.data[2].Append(Value("YES"));
			// "pk", VARCHAR
			output.data[3].Append(Value());
			// "dflt_value", VARCHAR
			output.data[4].Append(Value());
			// "extra", VARCHAR
			output.data[5].Append(Value());
		}

		// both branches above append exactly one row to the child vectors, growing output.size() accordingly
		if (output.size() == STANDARD_VECTOR_SIZE) {
			collection->Append(append_state, output);
			output.Reset();
		}
	}
	collection->Append(append_state, output);

	auto table_index = GenerateTableIndex();

	BoundStatement result;
	result.names = return_names;
	result.types = return_types;
	result.plan = std::make_unique<LogicalColumnDataGet>(table_index, return_types, std::move(collection));
	bind_context.AddGenericBinding(table_index, "__show_select", return_names, return_types);
	return result;
}

BoundStatement Binder::BindDescribeTable(ShowRef &ref) {
	auto &lname = ref.GetTableName();

	std::string sql;
	if (lname == "\"databases\"") {
		sql = PragmaShowDatabases(context);
	} else if (lname == "\"schemas\"") {
		sql = "SELECT "
		      " schema.database_name, "
		      " schema.schema_name, "
		      " coalesce((select current_schema() = schema.schema_name) "
		      "  and (select current_database() = schema.database_name), false) \"current\" "
		      "FROM sdb_schemas() schema "
		      "JOIN sdb_databases dbs USING (database_oid) "
		      "WHERE dbs.internal = false "
		      "ORDER BY all;";
	} else if (lname == "\"tables\"") {
		sql = PragmaShowTables(context);
	} else if (ref.show_type == ShowType::SHOW_FROM) {
		auto catalog_name = ref.GetCatalogName();
		auto schema_name = ref.GetSchemaName();

		// Check for unqualified name, promote schema to catalog if unambiguous, and set schema_name to empty if so
		Binder::BindSchemaOrCatalog(catalog_name, schema_name);

		optional_idx schema_oid;
		// If fully qualified, check if the schema exists
		if (!catalog_name.empty() && !schema_name.empty()) {
			auto schema_entry =
			    Catalog::FindSchema(entry_retriever, catalog_name, {schema_name}, OnEntryNotFound::RETURN_NULL).schema;
			if (!schema_entry) {
				// "a.b" can also name a nested schema
				std::vector<Identifier> nested_path {catalog_name, schema_name};
				schema_entry =
				    Catalog::FindSchema(entry_retriever, Identifier(), nested_path, OnEntryNotFound::RETURN_NULL)
				        .schema;
				if (schema_entry) {
					schema_oid = schema_entry->oid;
				}
			}
			if (!schema_entry) {
				throw CatalogException("SHOW TABLES FROM: No catalog + schema named \"%s.%s\" found.",
				                       catalog_name.GetIdentifierName(), schema_name.GetIdentifierName());
			}
		} else if (catalog_name.empty() && !schema_name.empty()) {
			// We have a schema name, use default catalog
			auto &client_data = ClientData::Get(context);
			auto &default_entry = client_data.catalog_search_path->GetDefault();
			catalog_name = default_entry.GetCatalog();
			auto schema_entry =
			    Catalog::FindSchema(entry_retriever, catalog_name, {schema_name}, OnEntryNotFound::RETURN_NULL).schema;
			if (!schema_entry) {
				throw CatalogException("SHOW TABLES FROM: No catalog + schema named \"%s.%s\" found.",
				                       catalog_name.GetIdentifierName(), schema_name.GetIdentifierName());
			}
		}
		sql = PragmaShowTables(context, catalog_name.GetIdentifierName(), schema_name.GetIdentifierName(), schema_oid);
	} else if (lname == "\"variables\"") {
		sql = PragmaShowVariables(context);
	} else if (lname == "__show_tables_expanded") {
		sql = PragmaShowTablesExpanded(context);
	} else {
		throw InternalException("Unexpected DESCRIBE target \"%s\"", lname.GetIdentifierName());
	}
	auto parser = Parser::GetBuiltinParser();
	auto select = CreateViewInfo::ParseSelect(parser, sql);
	auto subquery = std::make_unique<SubqueryRef>(std::move(select));
	return Bind(*subquery);
}

static Identifier CanonicalSettingName(const Identifier &setting_name) {
	if (auto option = DBConfig::GetOptionByName(setting_name)) {
		return Identifier(option->name);
	}
	return setting_name;
}

BoundStatement Binder::BindShowSetting(const Identifier &setting_name) {
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(ConstantExpression::String(setting_name.GetIdentifierName()));
	auto setting = std::make_unique<FunctionExpression>("current_setting", std::move(children));
	setting->SetAlias(CanonicalSettingName(setting_name));
	auto node = std::make_unique<SelectNode>();
	node->select_list.push_back(std::move(setting));
	node->from_table = std::make_unique<EmptyTableRef>();
	auto select = std::make_unique<SelectStatement>();
	select->node = std::move(node);
	auto subquery = std::make_unique<SubqueryRef>(std::move(select));
	return Bind(*subquery);
}

BoundStatement Binder::BindShow(ShowRef &ref) {
	return BindShowSetting(Settings::PathName(ref.qualified_name.Path()));
}

BoundStatement Binder::BindDescribe(ShowRef &ref) {
	return ref.query ? BindDescribeQuery(ref) : BindDescribeTable(ref);
}

BoundStatement Binder::Bind(ShowRef &ref) {
	if (ref.show_type == ShowType::SUMMARY) {
		return BindSummarize(ref);
	}
	if (ref.show_type == ShowType::SHOW) {
		return BindShow(ref);
	}
	return BindDescribe(ref);
}

} // namespace duckdb

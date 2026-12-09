#include "iresearch/planner/expression_binder/index_binder.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/execution/index/bound_index.hpp"
#include "iresearch/execution/index/unbound_index.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/function/table/table_scan.hpp"
#include "iresearch/planner/operator/logical_create_index.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"

namespace duckdb {

IndexBinder::IndexBinder(Binder &binder, ClientContext &context, optional_ptr<TableCatalogEntry> table,
                         optional_ptr<CreateIndexInfo> info)
    : ExpressionBinder(binder, context), table(table), info(info) {
}

unique_ptr<BoundIndex> IndexBinder::BindIndex(const UnboundIndex &unbound_index) {
	auto &index_type_name = unbound_index.GetIndexType();
	// Do we know the type of this index now?
	auto index_type = context.db->config.GetIndexTypes().FindByName(index_type_name);
	if (!index_type) {
		throw MissingExtensionException("Cannot bind index %s, unknown index type '%s'. You need to load the "
		                                "extension that provides this index type before table %s can be modified.",
		                                unbound_index.GetTableName(), index_type_name, unbound_index.GetTableName());
	}

	auto &create_info = unbound_index.GetCreateInfo();
	auto &storage_info = unbound_index.GetStorageInfo();
	auto &parsed_expressions = unbound_index.GetParsedExpressions();

	// bind the parsed expressions to create unbound expressions
	vector<unique_ptr<Expression>> unbound_expressions;
	unbound_expressions.reserve(parsed_expressions.size() + 1);
	for (idx_t i = 0; i < parsed_expressions.size(); i++) {
		auto copy = parsed_expressions[i]->Copy();
		const auto shared_macro_arguments = SharedMacroArguments();
		auto key = Bind(copy);
		if (SharedMacroArguments() != shared_macro_arguments) {
			key->SetAlias(create_info.ExpressionName(i));
		}
		unbound_expressions.push_back(std::move(key));
	}
	if (create_info.where_clause) {
		IndexBinder where_binder(binder, context, table, info);
		where_binder.target_type = LogicalType::BOOLEAN;
		auto where_copy = create_info.where_clause->Copy();
		unbound_expressions.push_back(where_binder.Bind(where_copy));
	}

	CreateIndexInput input(context, unbound_index.table_io_manager, unbound_index.db, create_info.constraint_type,
	                       create_info.GetIndexName(), create_info.column_ids, unbound_expressions, storage_info,
	                       create_info.options);

	return index_type->create_instance(input);
}

void IndexBinder::InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info, const Identifier &schema) {
	// the schema is taken from the table the index is created on - it can be a nested schema
	InitCreateIndexInfo(get, info);
}

void IndexBinder::InitCreateIndexInfo(LogicalGet &get, CreateIndexInfo &info) {
	auto &column_ids = get.GetColumnIds();
	for (auto &column_id : column_ids) {
		if (column_id.IsRowIdColumn()) {
			throw BinderException("cannot create an index on the rowid");
		}
		auto col_id = column_id.GetPrimaryIndex();
		info.column_ids.push_back(col_id);
		info.scan_types.push_back(get.returned_types[col_id]);
	}

	info.scan_types.emplace_back(LogicalType::ROW_TYPE);
	info.names = get.names;
	// the index lives in the same (possibly nested) schema as the table it is created on
	info.SetQualifiedName(get.GetTable()->GetQualifiedName(info.GetQualifiedName().Name()));
	get.AddColumnId(COLUMN_IDENTIFIER_ROW_ID);
}

static const Expression &InconsistentPart(const Expression &expr) {
	optional_ptr<const Expression> part;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (!part && !child.IsConsistent()) {
			part = &InconsistentPart(child);
		}
	});
	if (part) {
		return *part;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expr.Cast<BoundFunctionExpression>();
		if (function.Function().HasBindLambdaCallback()) {
			auto lambda = function.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
			if (lambda && !lambda->IsConsistent()) {
				return InconsistentPart(*lambda);
			}
		}
	}
	return expr;
}

unique_ptr<Expression> IndexBinder::BindKey(unique_ptr<ParsedExpression> &key) {
	// The expressions are bound again when the index is loaded, so they cannot depend on the session or the query
	// they are bound in (e.g. now(), getvariable()) - such functions are folded to constants while binding.
	auto &properties = binder.GetStatementProperties();
	const auto statement_requires_rebind = properties.always_require_rebind;
	properties.always_require_rebind = false;
	auto result = Bind(key);
	const auto key_requires_rebind = properties.always_require_rebind;
	properties.always_require_rebind = statement_requires_rebind;
	if (!result->IsConsistent()) {
		throw BinderException("Index keys cannot contain expressions with side effects. Function %s is not immutable.",
		                      InconsistentPart(*result).Cast<BoundFunctionExpression>().Function().GetName());
	}
	if (key_requires_rebind) {
		throw BinderException("Index keys cannot contain expressions with side effects.");
	}
	return result;
}

unique_ptr<LogicalOperator> IndexBinder::BindCreateIndex(ClientContext &context,
                                                         unique_ptr<CreateIndexInfo> create_index_info,
                                                         TableCatalogEntry &table_entry,
                                                         unique_ptr<LogicalOperator> plan,
                                                         unique_ptr<AlterTableInfo> alter_table_info) {
	// Add the dependencies.
	auto &dependencies = create_index_info->dependencies;
	auto &catalog = table_entry.ParentCatalog();
	catalog_entry_callback_t lookup_callback = [&dependencies, &catalog](CatalogEntry &entry) {
		if (&catalog != &entry.ParentCatalog()) {
			return;
		}
		// indexes do not require CASCADE to be dropped, they are simply always dropped along with the table
		dependencies.AddDependency(entry, DependencyDependentFlags());
	};
	SetCatalogLookupCallback(lookup_callback);

	D_ASSERT(create_index_info->expressions.size() == create_index_info->parsed_expressions.size());
	vector<unique_ptr<Expression>> expressions;
	for (idx_t i = 0; i < create_index_info->expressions.size(); i++) {
		const auto shared_macro_arguments = SharedMacroArguments();
		auto key = BindKey(create_index_info->expressions[i]);
		if (SharedMacroArguments() != shared_macro_arguments) {
			key->SetAlias(create_index_info->ExpressionName(i));
		}
		expressions.push_back(std::move(key));
	}

	unique_ptr<Expression> bound_where;
	if (create_index_info->where_clause) {
		IndexBinder where_binder(binder, context, table, info);
		where_binder.target_type = LogicalType::BOOLEAN;
		where_binder.SetCatalogLookupCallback(lookup_callback);
		auto where_copy = create_index_info->where_clause->Copy();
		bound_where = where_binder.Bind(where_copy);
		expressions.push_back(bound_where->Copy());
	}

	auto &get = plan->Cast<LogicalGet>();
	InitCreateIndexInfo(get, *create_index_info);
	const bool indexes_depend_on_columns = catalog.Compatibility() == SqlCompatibility::POSTGRES;
	if (indexes_depend_on_columns) {
		LogicalDependency table_dependency(table_entry);
		table_dependency.flags = DependencyDependentFlags();
		for (auto &column_id : create_index_info->column_ids) {
			table_dependency.subdependencies.insert(
			    SubDependency {AlterTableType::REMOVE_COLUMN, table_entry.GetColumn(LogicalIndex(column_id)).Name()});
		}
		dependencies.AddDependency(table_dependency);
	}
	auto &bind_data = get.bind_data->Cast<TableScanBindData>();
	bind_data.is_create_index = true;

	auto result = make_uniq<LogicalCreateIndex>(std::move(create_index_info), std::move(expressions), table_entry,
	                                            std::move(alter_table_info));
	if (bound_where) {
		auto filter = make_uniq<LogicalFilter>(std::move(bound_where));
		filter->AddChild(std::move(plan));
		plan = std::move(filter);
	}
	result->children.push_back(std::move(plan));
	return std::move(result);
}

BindResult IndexBinder::BindExpression(unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		return BindResult(BinderException::Unsupported(expr, "window functions are not allowed in index expressions"));
	case ExpressionClass::SUBQUERY:
		return BindResult(BinderException::Unsupported(expr, "cannot use subquery in index expressions"));
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
}

string IndexBinder::UnsupportedAggregateMessage() {
	return "aggregate functions are not allowed in index expressions";
}

} // namespace duckdb

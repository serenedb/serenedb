#include "iresearch/parser/parsed_data/create_index_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"

namespace duckdb {

CreateIndexInfo::CreateIndexInfo() : CreateInfo(CatalogType::INDEX_ENTRY, Identifier::InvalidSchema()) {
}

CreateIndexInfo::CreateIndexInfo(const duckdb::CreateIndexInfo &info)
    : CreateInfo(CatalogType::INDEX_ENTRY), table(info.table), options(info.options), index_type(info.index_type),
      constraint_type(info.constraint_type), column_ids(info.column_ids), column_opclasses(info.column_opclasses),
      column_opclass_options(info.column_opclass_options), key_orders(info.key_orders), scan_types(info.scan_types),
      names(info.names) {
	SetQualifiedName(info.GetQualifiedName());
}

static void RemoveTableQualificationRecursive(std::unique_ptr<ParsedExpression> &root_expr, const Identifier &table_name) {
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
	    *root_expr, [&](ColumnRefExpression &col_ref) {
		    auto &col_names = col_ref.ColumnNamesMutable();
		    // the table qualifier is the component directly before the column name
		    if (col_ref.IsQualified() && col_names[col_names.size() - 2] == table_name) {
			    col_names.erase(col_names.begin());
		    }
	    });
}

static std::unique_ptr<ParsedExpression> UnqualifiedExpression(const ParsedExpression &expr, const Identifier &table_name) {
	auto copy = expr.Copy();
	// Column reference expressions are qualified with the table name.
	// We need to remove them to reproduce the original query.
	RemoveTableQualificationRecursive(copy, table_name);
	return copy;
}

namespace {

void AppendOrder(std::string *out, IndexKeyOrder order) {
	if (order.type == OrderType::DESCENDING) {
		out->append(" DESC");
	}
	if (order.null_order == OrderByNullType::NULLS_FIRST) {
		out->append(" NULLS FIRST");
	} else if (order.null_order == OrderByNullType::NULLS_LAST) {
		out->append(" NULLS LAST");
	}
}

} // namespace

static void ExpressionToSQL(std::string *out, const CreateIndexInfo &info, idx_t i) {
	auto copy = UnqualifiedExpression(*info.parsed_expressions[i], info.table);
	bool add_parenthesis = true;
	if (copy->GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &column_ref = copy->Cast<ColumnRefExpression>();
		if (!column_ref.IsQualified()) {
			// Only not qualified references like (col1, col2) don't need parenthesis.
			add_parenthesis = false;
		}
	}

	std::string_view opclass;
	if (i < info.column_opclasses.size()) {
		opclass = info.column_opclasses[i];
	}
	bool has_opclass_options = false;
	std::string opclass_options;
	if (!opclass.empty()) {
		D_ASSERT(i < info.column_opclass_options.size());
		auto &options = info.column_opclass_options[i];
		if (options) {
			has_opclass_options = true;
			std::vector<std::string> rendered;
			rendered.reserve(options->size());
			for (auto &option : *options) {
				rendered.push_back(absl::StrCat(option.first, " = ", option.second.ToSQLString()));
			}
			absl::c_sort(rendered);
			opclass_options = absl::StrJoin(rendered, ", ");
		}
	}
	absl::StrAppend(out, add_parenthesis ? "(" : "", copy->ToString(), add_parenthesis ? ")" : "",
	                opclass.empty() ? "" : " ", opclass, has_opclass_options ? " (" : "", opclass_options,
	                has_opclass_options ? ")" : "");
	if (i < info.key_orders.size()) {
		AppendOrder(out, info.key_orders[i]);
	}
}

std::vector<std::string> CreateIndexInfo::ExpressionsToList() const {
	std::vector<std::string> list(parsed_expressions.size());
	for (idx_t i = 0; i < list.size(); i++) {
		ExpressionToSQL(&list[i], *this, i);
	}
	return list;
}

std::string CreateIndexInfo::ExpressionsToString() const {
	return absl::StrJoin(std::views::iota(size_t{0}, parsed_expressions.size()), ", ",
	                     [this](std::string *out, size_t i) { ExpressionToSQL(out, *this, i); });
}

std::string CreateIndexInfo::OptionsToString() const {
	std::vector<std::string> rendered_options;
	rendered_options.reserve(options.size());
	for (auto &opt : options) {
		if (opt.second.type().id() == LogicalTypeId::BLOB) {
			continue;
		}
		if (opt.second.IsNull()) {
			rendered_options.push_back(SQLIdentifier::ToString(opt.first));
		} else {
			rendered_options.push_back(
			    absl::StrCat(SQLIdentifier::ToString(opt.first), " = ", opt.second.ToSQLString()));
		}
	}
	absl::c_sort(rendered_options);
	return absl::StrJoin(rendered_options, ", ");
}

bool CreateIndexInfo::IsIncludedColumn(idx_t i) const {
	return column_opclasses[i] == kIncludedOpclass && column_opclass_options[i] && column_opclass_options[i]->empty() &&
	       parsed_expressions[i]->GetExpressionType() == ExpressionType::COLUMN_REF;
}

std::vector<std::string> CreateIndexInfo::GetOpclassesForSerialization() const {
	for (auto &opclass : column_opclasses) {
		if (!opclass.empty()) {
			return column_opclasses;
		}
	}
	return {};
}

std::vector<std::optional<case_insensitive_map_t<Value>>> CreateIndexInfo::GetOpclassOptionsForSerialization() const {
	for (auto &opclass_options : column_opclass_options) {
		if (opclass_options) {
			return column_opclass_options;
		}
	}
	return {};
}

void CreateIndexInfo::FinalizeDeserialization() {
	if (column_opclasses.empty()) {
		column_opclasses.resize(parsed_expressions.size());
	}
	if (column_opclass_options.empty()) {
		column_opclass_options.resize(parsed_expressions.size());
	}
}

std::string CreateIndexInfo::ToString() const {
	D_ASSERT(constraint_type == IndexConstraintType::UNIQUE || constraint_type == IndexConstraintType::NONE);
	// the index lives in the same (possibly nested) schema as the table it is created on
	auto table_name = GetQualifiedName().WithName(table);
	if (temporary) {
		table_name.StripCatalog();
	}
	const auto rendered_options = OptionsToString();
	const bool using_index_type = index_type != "ART";
	const bool with_options = !rendered_options.empty();
	return absl::StrCat("CREATE", constraint_type == IndexConstraintType::UNIQUE ? " UNIQUE" : "", " INDEX ",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    SQLIdentifier::ToString(GetIndexName()), " ON ",
	                    table_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
	                    using_index_type ? " USING " : "",
	                    using_index_type ? SQLIdentifier::ToString(index_type) : std::string(), using_index_type ? " " : "",
	                    "(", ExpressionsToString(), ")", with_options ? " WITH (" : "", rendered_options,
	                    with_options ? " )" : "", where_clause ? " WHERE " : "",
	                    where_clause ? where_clause->ToString() : std::string(), ";");
}

std::unique_ptr<CreateInfo> CreateIndexInfo::Copy() const {
	auto result = std::make_unique<CreateIndexInfo>(*this);
	CopyProperties(*result);

	for (auto &expr : expressions) {
		result->expressions.push_back(expr->Copy());
	}
	for (auto &expr : parsed_expressions) {
		result->parsed_expressions.push_back(expr->Copy());
	}
	if (where_clause) {
		result->where_clause = where_clause->Copy();
	}
	return std::move(result);
}

} // namespace duckdb

#include "iresearch/parser/tableref/graph_table_ref.hpp"

#include "iresearch/common/sql_identifier.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {
namespace {

void PathToString(std::string &result, const std::vector<GraphElementPattern> &path);

void ElementToString(std::string &result, const GraphElementPattern &element) {
	std::string_view open = "(";
	std::string_view close = ")";
	switch (element.kind) {
	case GraphElementPatternKind::VERTEX:
	case GraphElementPatternKind::NESTED_PATH:
		break;
	case GraphElementPatternKind::EDGE_LEFT:
		open = "<-[";
		close = "]-";
		break;
	case GraphElementPatternKind::EDGE_RIGHT:
		open = "-[";
		close = "]->";
		break;
	case GraphElementPatternKind::EDGE_ANY:
		open = "-[";
		close = "]-";
		break;
	}
	absl::StrAppend(&result, open);
	std::string_view separator;
	if (!element.variable.empty()) {
		absl::StrAppend(&result, SQLIdentifier::ToString(element.variable.GetIdentifierName()));
		separator = " ";
	}
	if (!element.labels.empty()) {
		absl::StrAppend(&result, separator, "IS ",
		                absl::StrJoin(element.labels, "|", [](std::string *out, const Identifier &label) {
			                absl::StrAppend(out, SQLIdentifier::ToString(label.GetIdentifierName()));
		                }));
		separator = " ";
	}
	if (element.kind == GraphElementPatternKind::NESTED_PATH) {
		absl::StrAppend(&result, separator);
		PathToString(result, element.path);
		separator = " ";
	}
	if (element.where_clause) {
		absl::StrAppend(&result, separator, "WHERE ", element.where_clause->ToString());
	}
	absl::StrAppend(&result, close);
	if (!element.IsQuantified()) {
		return;
	}
	if (element.questioned) {
		absl::StrAppend(&result, "?");
		return;
	}
	absl::StrAppend(&result, "{", element.min_count.GetIndex(), ",");
	if (element.max_count.IsValid()) {
		absl::StrAppend(&result, element.max_count.GetIndex());
	}
	absl::StrAppend(&result, "}");
}

void PathToString(std::string &result, const std::vector<GraphElementPattern> &path) {
	for (auto &element : path) {
		ElementToString(result, element);
	}
}

std::vector<GraphElementPattern> CopyPath(const std::vector<GraphElementPattern> &path) {
	std::vector<GraphElementPattern> result;
	result.reserve(path.size());
	for (auto &element : path) {
		result.push_back(element.Copy());
	}
	return result;
}

bool PathEquals(const std::vector<GraphElementPattern> &left, const std::vector<GraphElementPattern> &right) {
	return absl::c_equal(left, right, [](auto &a, auto &b) { return a.Equals(b); });
}

} // namespace

GraphElementPattern GraphElementPattern::Copy() const {
	GraphElementPattern result;
	result.kind = kind;
	result.variable = variable;
	result.labels = labels;
	result.where_clause = where_clause ? where_clause->Copy() : nullptr;
	result.min_count = min_count;
	result.max_count = max_count;
	result.questioned = questioned;
	result.path = CopyPath(path);
	return result;
}

bool GraphElementPattern::Equals(const GraphElementPattern &other) const {
	return kind == other.kind && variable == other.variable && labels == other.labels &&
	       ParsedExpression::Equals(where_clause, other.where_clause) && min_count == other.min_count &&
	       max_count == other.max_count && questioned == other.questioned && PathEquals(path, other.path);
}

GraphPathPattern GraphPathPattern::Copy() const {
	return {.search = search, .search_count = search_count, .mode = mode, .elements = CopyPath(elements)};
}

bool GraphPathPattern::Equals(const GraphPathPattern &other) const {
	return search == other.search && search_count == other.search_count && mode == other.mode &&
	       PathEquals(elements, other.elements);
}

GraphTableRef::GraphTableRef() : TableRef(TableReferenceType::GRAPH_TABLE) {
}

std::string GraphTableRef::ToString() const {
	auto result = absl::StrCat("GRAPH_TABLE (", graph_name.ToString(), " MATCH ",
	                           absl::StrJoin(path_patterns, ", ", [](std::string *out, const GraphPathPattern &path) {
		                           switch (path.search) {
		                           case GraphPathSearch::ALL:
			                           break;
		                           case GraphPathSearch::ANY:
			                           absl::StrAppend(out, "ANY ", path.search_count, " ");
			                           break;
		                           case GraphPathSearch::ANY_SHORTEST:
			                           absl::StrAppend(out, "ANY SHORTEST ");
			                           break;
		                           case GraphPathSearch::ALL_SHORTEST:
			                           absl::StrAppend(out, "ALL SHORTEST ");
			                           break;
		                           case GraphPathSearch::SHORTEST:
			                           absl::StrAppend(out, "SHORTEST ", path.search_count, " ");
			                           break;
		                           case GraphPathSearch::SHORTEST_GROUP:
			                           absl::StrAppend(out, "SHORTEST ", path.search_count, " GROUP ");
			                           break;
		                           }
		                           switch (path.mode) {
		                           case GraphPathMode::WALK:
			                           break;
		                           case GraphPathMode::TRAIL:
			                           absl::StrAppend(out, "TRAIL ");
			                           break;
		                           case GraphPathMode::ACYCLIC:
			                           absl::StrAppend(out, "ACYCLIC ");
			                           break;
		                           case GraphPathMode::SIMPLE:
			                           absl::StrAppend(out, "SIMPLE ");
			                           break;
		                           }
		                           PathToString(*out, path.elements);
	                           }));
	if (where_clause) {
		absl::StrAppend(&result, " WHERE ", where_clause->ToString());
	}
	absl::StrAppend(&result, " COLUMNS (",
	                absl::StrJoin(columns, ", ",
	                              [](std::string *out, const std::unique_ptr<ParsedExpression> &column) {
		                              absl::StrAppend(out, column->ToString());
		                              if (!column->GetAlias().empty()) {
			                              absl::StrAppend(out, " AS ",
			                                              SQLIdentifier::ToString(column->GetAlias().GetIdentifierName()));
		                              }
	                              }),
	                "))");
	return BaseToString(std::move(result), column_name_alias);
}

bool GraphTableRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<GraphTableRef>();
	return graph_name == other.graph_name &&
	       absl::c_equal(path_patterns, other.path_patterns, [](auto &a, auto &b) { return a.Equals(b); }) &&
	       ParsedExpression::Equals(where_clause, other.where_clause) &&
	       ParsedExpression::ListEquals(columns, other.columns) && column_name_alias == other.column_name_alias;
}

std::unique_ptr<TableRef> GraphTableRef::Copy() {
	auto copy = std::make_unique<GraphTableRef>();
	copy->graph_name = graph_name;
	copy->path_patterns.reserve(path_patterns.size());
	for (auto &path : path_patterns) {
		copy->path_patterns.push_back(path.Copy());
	}
	copy->where_clause = where_clause ? where_clause->Copy() : nullptr;
	copy->columns.reserve(columns.size());
	for (auto &column : columns) {
		copy->columns.push_back(column->Copy());
	}
	copy->column_name_alias = column_name_alias;
	CopyProperties(*copy);
	return std::move(copy);
}

} // namespace duckdb

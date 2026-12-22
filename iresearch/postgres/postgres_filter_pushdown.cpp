#include "iresearch/postgres/postgres_filter_pushdown.hpp"
#include "iresearch/postgres/postgres_parameters.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/pg/types/tid.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"

#include "iresearch/database_connector/table_scan/filter_pushdown.hpp"
#include "iresearch/database_connector/table_scan/filter_util.hpp"

namespace duckdb {

static std::string WriteDistinctFrom(ExpressionType distinct_type, std::string_view column_name,
                                std::string_view constant_string) {
	switch (distinct_type) {
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return absl::StrCat(column_name, " IS DISTINCT FROM ", constant_string);
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return absl::StrCat(column_name, " IS NOT DISTINCT FROM ", constant_string);
	default:
		throw InvalidInputException("Unsupported DISTINCT FROM comparion type: %s", magic_enum::enum_name(distinct_type));
	}
}

static dbconnector::table_scan::FilterPushdown::Config CreatePostgresConfig() {
	using namespace dbconnector;

	return table_scan::FilterPushdown::CreateConfig('"', '\'', query::QuoteEscapeStyle::DOUBLE_QUOTE,
	                                                query::Dialect::Postgres, {}, {}, "C", WriteDistinctFrom, nullptr,
	                                                WritePostgresConstant);
}

static bool HasEqualityOperator(const PostgresType &type) {
	switch (type.oid) {
	case irs::pg::kJson:
	case irs::pg::kJsonpath:
	case irs::pg::kPgSnapshot:
	case irs::pg::kRefcursor:
	case irs::pg::kTxidSnapshot:
	case irs::pg::kXml:
		return false;
	default:
		return absl::c_all_of(type.children, HasEqualityOperator);
	}
}

static std::string TransformColumnFilter(const PostgresBindData &bind_data, column_t column_id,
                                         const TableFilter &filter) {
	using dbconnector::table_scan::FilterPushdown;

	auto config = CreatePostgresConfig();
	config.column_compares = HasEqualityOperator(bind_data.postgres_types[column_id]);
	return FilterPushdown::TransformFilter(config, bind_data.names[column_id], filter, column_id);
}

bool PostgresFilterPushdown::CanPushExpressionDown(ClientContext &, const LogicalGet &, Expression &expr) {
	using dbconnector::table_scan::FilterPushdown;

	auto config = CreatePostgresConfig();
	std::string filter = FilterPushdown::TransformFilterExpression(config, "dummy", expr);
	return !filter.empty();
}

TableFilterPushdown PostgresFilterPushdown::SupportsPushdownFilter(FunctionData &bind_data, idx_t column_id,
                                                                   TableFilter &filter) {
	using namespace dbconnector;
	if (IsVirtualColumn(column_id) || table_scan::FilterUtil::IsInternalFilter(filter)) {
		return TableFilterPushdown::BeforeLimit;
	}
	if (TransformColumnFilter(bind_data.Cast<PostgresBindData>(), column_id, filter).empty()) {
		return TableFilterPushdown::Reject;
	}
	return TableFilterPushdown::BeforeLimit;
}

namespace {

std::string CtidLiteral(int64_t rowid) {
	char tid[irs::pg::kTidBufferSize];
	return absl::StrCat("'", std::string_view {tid, irs::pg::WriteTid(rowid, tid)}, "'::tid");
}

const char *CtidComparisonOp(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return " = ";
	case ExpressionType::COMPARE_NOTEQUAL:
		return " <> ";
	case ExpressionType::COMPARE_LESSTHAN:
		return " < ";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return " <= ";
	case ExpressionType::COMPARE_GREATERTHAN:
		return " > ";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return " >= ";
	default:
		return nullptr;
	}
}

ExpressionType FlipCtidComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

bool ConstRowId(const Expression &expr, int64_t &out) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = expr.Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || !value.type().IsIntegral()) {
		return false;
	}
	const auto rowid = value.DefaultTryCastAs(LogicalType::BIGINT);
	if (!rowid) {
		return false;
	}
	out = rowid->GetValue<int64_t>();
	return true;
}

constexpr int64_t MAX_CTID = (int64_t {1} << 48) - 1;

bool CtidInRange(int64_t rowid) {
	return rowid >= 0 && rowid <= MAX_CTID;
}

const char *CtidOutOfRange(ExpressionType type, int64_t rowid) {
	const bool below = rowid < 0;
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "FALSE";
	case ExpressionType::COMPARE_NOTEQUAL:
		return "TRUE";
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return below ? "FALSE" : "TRUE";
	default:
		return below ? "TRUE" : "FALSE";
	}
}

// Render a filter on the rowid (ctid) virtual column as a postgres ctid
// predicate. The shared dbconnector renderer refuses virtual columns (it has no
// ctid vocabulary and would compare a tid to an int), so a view-backed inverted
// index keyed on ctid renders its lookup here instead. Returns "" if the filter
// shape is not renderable (caller then re-applies it locally / errors).
std::string RenderCtidFilter(const Expression &expr) {
	if (BoundComparisonExpression::IsComparison(expr)) {
		auto &cmp = expr.Cast<BoundFunctionExpression>();
		auto type = cmp.GetExpressionType();
		auto &left = BoundComparisonExpression::Left(cmp);
		auto &right = BoundComparisonExpression::Right(cmp);
		int64_t rowid = 0;
		if (ConstRowId(right, rowid)) {
			// ctid <op> const
		} else if (ConstRowId(left, rowid)) {
			type = FlipCtidComparison(type);
		} else {
			return {};
		}
		const char *op = CtidComparisonOp(type);
		if (!op) {
			return {};
		}
		if (!CtidInRange(rowid)) {
			return CtidOutOfRange(type, rowid);
		}
		return absl::StrCat("ctid", op, CtidLiteral(rowid));
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		const char *join = conj.GetExpressionType() == ExpressionType::CONJUNCTION_AND  ? " AND "
		                   : conj.GetExpressionType() == ExpressionType::CONJUNCTION_OR ? " OR "
		                                                                                : nullptr;
		if (!join) {
			return {};
		}
		std::string out;
		for (auto &child : conj.GetChildren()) {
			auto rendered = RenderCtidFilter(*child);
			if (rendered.empty()) {
				return {};
			}
			absl::StrAppend(&out, out.empty() ? "" : join, rendered);
		}
		return out.empty() ? std::string() : absl::StrCat("(", out, ")");
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op = expr.Cast<BoundOperatorExpression>();
		if (op.GetExpressionType() != ExpressionType::COMPARE_IN) {
			return {};
		}
		std::string in_list;
		for (idx_t i = 1; i < op.GetChildren().size(); i++) {
			int64_t rowid = 0;
			if (!ConstRowId(*op.GetChildren()[i], rowid)) {
				return {};
			}
			if (!CtidInRange(rowid)) {
				continue;
			}
			absl::StrAppend(&in_list, in_list.empty() ? "" : ", ", CtidLiteral(rowid));
		}
		return in_list.empty() ? "FALSE" : absl::StrCat("ctid IN (", in_list, ")");
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func = expr.Cast<BoundFunctionExpression>();
		auto &name = func.Function().GetName();
		optional_ptr<const Expression> child;
		if (func.BindInfo() && name == OptionalFilterScalarFun::NAME) {
			child = func.BindInfo()->Cast<OptionalFilterFunctionData>().child_filter_expr.get();
		} else if (func.BindInfo() && name == SelectivityOptionalFilterScalarFun::NAME) {
			child = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>().child_filter_expr.get();
		}
		if (!child) {
			return {};
		}
		return RenderCtidFilter(*child);
	}
	default:
		return {};
	}
}

} // namespace

std::string PostgresFilterPushdown::TransformFilters(const PostgresBindData &bind_data,
                                                     const std::vector<column_t> &column_ids,
                                                     optional_ptr<TableFilterSet> filters) {
	using namespace dbconnector;
	if (!filters || !filters->HasFilters()) {
		// no filters
		return {};
	}
	std::string result;
	for (auto &entry : *filters) {
		auto column_id = column_ids[entry.GetIndex()];
		auto &filter = entry.Filter();

		std::string filter_text;
		if (IsVirtualColumn(column_id)) {
			// rowid == the postgres ctid; render the ctid predicate ourselves.
			filter_text =
			    RenderCtidFilter(table_scan::FilterUtil::GetExpression(filter, "PostgresFilterPushdown ctid"));
		} else {
			filter_text = TransformColumnFilter(bind_data, column_id, filter);
		}

		if (filter_text.empty()) {
			if (table_scan::FilterUtil::IsInternalFilter(filter)) {
				continue;
			}
			throw NotImplementedException(
			    "Unsupported filter pushdown, use 'pg_experimental_filter_pushdown=FALSE' to disable pushdowns."
			    " Problematic filter: \"%s\"",
			    table_scan::FilterUtil::ToString(filter));
		}
		absl::StrAppend(&result, result.empty() ? "" : " AND ", filter_text);
	}
	return result;
}

} // namespace duckdb

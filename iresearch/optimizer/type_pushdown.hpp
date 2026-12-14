//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/type_pushdown.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include <optional>
#include "iresearch/common/projection_index.hpp"
#include <memory>
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_get.hpp"

namespace duckdb {
class ClientContext;

class ExpressionFilter;

//! A filter pushed into a GET, as an expression of the GET's columns - the expressions of the plan read them the same
//! way, so a filter is collected and replaced as they are
struct GetFilter {
	//! The filter, which refers to its i-th column with BoundReferenceExpression(i)
	ExpressionFilter &filter;
	//! The column of the GET each of those references is
	std::vector<ProjectionIndex> columns;
	//! The filter with a BoundColumnRefExpression of the GET in place of each reference
	std::unique_ptr<Expression> expr;
};

struct GetAnalysis {
	LogicalGet &get;
	/**
	 * for CAST(col), mapping of "col scan index" -> "expression".
	 * "expression" is nullptr iff column is used with a different expression
	 * or without expression in the query plan.
	 */
	irs::containers::NodeHashMap<ProjectionIndex, const Expression *> col_to_expr;
	//! The filters pushed into the GET
	std::vector<GetFilter> filters;

	idx_t StorageIndex(ProjectionIndex idx) const;
};

using Analyses = irs::containers::NodeHashMap<TableIndex, GetAnalysis>;

/*
 * SELECT CAST(col AS T) FROM '*.csv' yields a PROJECTION CAST(col) -> GET (csv)
 * plan. PROJECTION's "col" table_index is 1, GET's table_index is 0.
 * So we want to track original table_index for GET in case column is found
 * in filter we failed to push down (i.e. WHERE CAST(col AS T) > 0) as well as
 * projection's table_index.
 *
 * So we keep a mapping of
 *
 * "projection table index" to "projection operator".
 *
 * to resolve this.
 * For simplicity, current implementation is limited to one level i.e.
 * PROJECTION -> GET (i.e. read from VIEW) is pushed down but VIEW->VIEW->GET
 * or VIEW->CTE->GET is not.
 *
 * Storing a pointer is fine because the plan outlives the optimizer pass.
 */
using Projections = irs::containers::NodeHashMap<TableIndex, LogicalProjection *>;

/**
 * Collect CAST(col) expressions. If "col" is used without CAST in "plan",
 * record in "analyses.conflicts"
 */
struct CastCollect final : LogicalOperatorVisitor {
	Analyses &analyses;
	const Projections &projections;
	// Casts that are direct outputs of a clean projection over a GET. Only these
	// start a pushdown candidate; a nested cast may push down a different value.
	// See test/sql/copy/csv/auto/test_large_integer_detection.test
	irs::containers::NodeHashSet<const Expression *> top_level_casts;

	CastCollect(Analyses &analyses, const Projections &projections);
	void VisitOperator(LogicalOperator &op) override;
	std::unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *ptr) override;
	std::unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, std::unique_ptr<Expression> *ptr) override;
};

/*
 * For "col" in columns collected by ScalarFnCollect, replace CAST(col) to "col"
 * if "col" doesn't have conflicting usage. Update return types for bound
 * columns and logical projections referencing this column.
 */
struct CastReplace final : LogicalOperatorVisitor {
	Analyses &analyses;
	const Projections &projections;

	CastReplace(Analyses &analyses, const Projections &aliases);
	std::unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *ptr) override;
	std::unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, std::unique_ptr<Expression> *ptr) override;
};

void FindGetsAndProjections(LogicalOperator &op, Analyses &analyses, Projections &aliases);

struct GetBinding {
	GetAnalysis &analysis;
	// Column index within LogicalGet
	ProjectionIndex column_index;
	// If column binding was part of a projection, this is non-nullptr
	LogicalProjection *projection;
	// If column binding was part of projection, column index within
	// LogicalProjection wrapping a LogicalGet
	ProjectionIndex projection_column_index;
};

/*
 * Given a column binding, resolve it to a GET and a GET's column scan index.
 * Returns nullopt for virtual columns and columns which are neither part of
 * GET nor part of PROJECTION wrapping a GET.
 */
std::optional<GetBinding> Resolve(ColumnBinding binding, Analyses &analyses, const Projections &projections);

//! The filters of the GET as expressions of its columns (GetAnalysis::filters)
void BuildGetFilters(GetAnalysis &analysis);
//! Whether the GET reads the column for its filters only - it does not produce it
bool OnlyFiltersRead(const LogicalGet &get, ProjectionIndex column_index);
//! Whether the filter reads a column the GET now reads as an expression
bool ReadsPushedColumn(const GetAnalysis &analysis, const GetFilter &filter);
//! Put the filter back into the GET, its expression referring to its columns again
void WriteBackGetFilter(GetFilter &filter, const LogicalGet &get);

//! Collect the uses of the GET's columns in its filters. A column the GET produces may be read as it is by a projection
//! the collection does not visit (see CastCollect::VisitOperator), so the filters of such a column only confirm or
//! conflict with the uses the plan has - a pushdown starts from the filters only for a column read by them alone
template <class Collect>
void CollectGetFilters(Collect &collect, GetAnalysis &analysis) {
	BuildGetFilters(analysis);
	irs::containers::NodeHashSet<ProjectionIndex> plan_columns;
	for (auto &[column_index, _] : analysis.col_to_expr) {
		plan_columns.insert(column_index);
	}
	for (auto &filter : analysis.filters) {
		collect.VisitExpression(&filter.expr);
	}
	for (auto &[column_index, expr] : analysis.col_to_expr) {
		if (!plan_columns.count(column_index) && !OnlyFiltersRead(analysis.get, column_index)) {
			expr = nullptr;
		}
	}
}

//! Rewrite the filters of the pushed columns onto what the GET now reads, as the plan is rewritten
template <class Replace>
void ReplaceGetFilters(Replace &replace, GetAnalysis &analysis) {
	for (auto &filter : analysis.filters) {
		if (ReadsPushedColumn(analysis, filter)) {
			replace.VisitExpression(&filter.expr);
			WriteBackGetFilter(filter, analysis.get);
		}
	}
}

template <class Collect, class Replace>
std::unique_ptr<LogicalOperator> PushdownOptimize(ClientContext &context, std::unique_ptr<LogicalOperator> op) {
	Analyses analyses;
	Projections projections;
	FindGetsAndProjections(*op, analyses, projections);
	if (analyses.empty()) {
		return op;
	}
	Collect collect(analyses, projections);
	collect.VisitOperator(*op);
	for (auto &[_, analysis] : analyses) {
		CollectGetFilters(collect, analysis);
	}

	bool any_pushed = false;
	for (auto &[_, analysis] : analyses) {
		for (auto &[column_index, expr] : analysis.col_to_expr) {
			if (expr == nullptr) { // Conflict for column
				continue;
			}
			if (analysis.get.GetColumnIds()[column_index].IsVirtualColumn()) {
				continue;
			}
			TableFunctionProjectionExpressionInput input {analysis.get, *expr, column_index};
			if (analysis.get.function.projection_expression_pushdown(context, input)) {
				analysis.get.has_pushed_projection = true;
				analysis.get.returned_types[analysis.StorageIndex(column_index)] = expr->GetReturnType();
				if (!analysis.get.types.empty()) {
					analysis.get.ResolveOperatorTypes();
				}
				any_pushed = true;
			} else { // failed to push down expression, can't replace it
				expr = nullptr;
			}
		}
	}

	if (any_pushed) {
		Replace replace(analyses, projections);
		for (auto &[_, analysis] : analyses) {
			ReplaceGetFilters(replace, analysis);
		}
		replace.VisitOperator(*op);
	}
	return op;
}

class TypePushdown {
public:
	explicit inline TypePushdown(ClientContext &context) : context(context) {
	}
	inline std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op) {
		return PushdownOptimize<CastCollect, CastReplace>(context, std::move(op));
	}

private:
	ClientContext &context;
};

bool CanPushdownColumn(const GetAnalysis &analysis, ProjectionIndex idx);
} // namespace duckdb

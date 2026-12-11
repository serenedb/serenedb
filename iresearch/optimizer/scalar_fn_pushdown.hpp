//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/scalar_fn_pushdown.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "iresearch/optimizer/type_pushdown.hpp"

namespace duckdb {

struct ScalarFnCollect final : LogicalOperatorVisitor {
	static constexpr bool COMPUTING_PROJECTIONS = true;
	static constexpr bool CASTS = false;

	Analyses &analyses;
	const Projections &projections;
	unordered_map<const GetAnalysis *, unordered_set<ProjectionIndex>> null_checked;

	ScalarFnCollect(Analyses &analyses, const Projections &projections);
	void VisitOperator(LogicalOperator &op) override;
	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *ptr) override;
	unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, unique_ptr<Expression> *ptr) override;
	unique_ptr<Expression> VisitReplace(BoundOperatorExpression &expr, unique_ptr<Expression> *ptr) override;
};

struct ScalarFnReplace final : LogicalOperatorVisitor {
	Analyses &analyses;
	const Projections &projections;

	ScalarFnReplace(Analyses &analyses, const Projections &aliases);
	unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *ptr) override;
	unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, unique_ptr<Expression> *ptr) override;
};

class ScalarFnPushdown {
public:
	explicit inline ScalarFnPushdown(ClientContext &context) : context(context) {
	}
	unique_ptr<LogicalOperator> Optimize(unique_ptr<LogicalOperator> op);

private:
	ClientContext &context;
};
} // namespace duckdb

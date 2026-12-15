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
	static constexpr bool CASTS = false;

	Analyses &analyses;
	const Projections &projections;
	irs::containers::NodeHashMap<const GetAnalysis *, irs::containers::NodeHashSet<ProjectionIndex>> null_checked;

	ScalarFnCollect(Analyses &analyses, const Projections &projections);
	void VisitOperator(LogicalOperator &op) override;
	std::unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *ptr) override;
	std::unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, std::unique_ptr<Expression> *ptr) override;
	std::unique_ptr<Expression> VisitReplace(BoundOperatorExpression &expr, std::unique_ptr<Expression> *ptr) override;
};

struct ScalarFnReplace final : LogicalOperatorVisitor {
	Analyses &analyses;
	const Projections &projections;

	ScalarFnReplace(Analyses &analyses, const Projections &aliases);
	std::unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, std::unique_ptr<Expression> *ptr) override;
	std::unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, std::unique_ptr<Expression> *ptr) override;
};

class ScalarFnPushdown {
public:
	explicit inline ScalarFnPushdown(ClientContext &context) : context(context) {
	}
	std::unique_ptr<LogicalOperator> Optimize(std::unique_ptr<LogicalOperator> op) {
		return PushdownOptimize<ScalarFnCollect, ScalarFnReplace>(context, std::move(op));
	}

private:
	ClientContext &context;
};
} // namespace duckdb

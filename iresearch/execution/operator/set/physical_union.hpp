//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/set/physical_union.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

class PhysicalUnion : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::UNION;

public:
	PhysicalUnion(PhysicalPlan &physical_plan, std::vector<LogicalType> types,
	              const ArenaLinkedList<std::reference_wrapper<PhysicalOperator>> &children_p, idx_t estimated_cardinality,
	              bool allow_out_of_order);

	bool allow_out_of_order;

public:
	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override;
	std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources() const override;
};

} // namespace duckdb

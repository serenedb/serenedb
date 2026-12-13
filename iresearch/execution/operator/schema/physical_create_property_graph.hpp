//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/schema/physical_create_property_graph.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parser/parsed_data/create_property_graph_info.hpp"

namespace duckdb {

class PhysicalCreatePropertyGraph : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::CREATE_PROPERTY_GRAPH;

	PhysicalCreatePropertyGraph(PhysicalPlan &physical_plan, std::unique_ptr<CreatePropertyGraphInfo> info,
	                            idx_t estimated_cardinality)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::CREATE_PROPERTY_GRAPH, {LogicalType::BIGINT},
	                       estimated_cardinality),
	      info(std::move(info)) {
	}

	std::unique_ptr<CreatePropertyGraphInfo> info;

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const final;

	bool IsSource() const final {
		return true;
	}
};

} // namespace duckdb

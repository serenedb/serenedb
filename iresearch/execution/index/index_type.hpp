//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/index/index_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"
#include <vector>
#include <memory>
#include <string>
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class PhysicalOperator;
class PhysicalPlanGenerator;
class LogicalCreateIndex;
class ClientContext;

struct IndexTypeInfo : public irs::utils::Castable {
	DUCKDB_API virtual ~IndexTypeInfo() = default;
};

struct PlanIndexInput {
	ClientContext &context;
	LogicalCreateIndex &op;
	PhysicalPlanGenerator &planner;
	PhysicalOperator &table_scan;
	std::shared_ptr<IndexTypeInfo> index_info;

	PlanIndexInput(ClientContext &context_p, LogicalCreateIndex &op_p, PhysicalPlanGenerator &planner,
	               PhysicalOperator &table_scan_p, std::shared_ptr<IndexTypeInfo> index_info_p = nullptr)
	    : context(context_p), op(op_p), planner(planner), table_scan(table_scan_p),
	      index_info(std::move(index_info_p)) {
	}
};

typedef PhysicalOperator &(*index_build_plan_t)(PlanIndexInput &input);

//! A index "type"
class IndexType {
public:
	// The name of the index type
	std::string name;

	//! Extra information for the index type
	std::shared_ptr<IndexTypeInfo> index_info = nullptr;

	index_build_plan_t create_plan = nullptr;
};

} // namespace duckdb

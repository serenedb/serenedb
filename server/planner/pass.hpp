#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/planner/bound_statement.hpp"

namespace duckdb {
class Binder;
class ClientContext;

enum class GetSQLValueFunctionReturnType { CONTINUE_BINDING, FINISH_BINDING };

struct PlannerPassInput {
	ClientContext &context;
	Binder &binder;
};

} // namespace duckdb

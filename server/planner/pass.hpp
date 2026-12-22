#pragma once

#include "iresearch/utils/basics.hpp"
#include "server/planner/bound_statement.hpp"

namespace duckdb {
class Binder;
class ClientContext;

enum class GetSQLValueFunctionReturnType { CONTINUE_BINDING, FINISH_BINDING };

struct PlannerPassInput {
	ClientContext &context;
	Binder &binder;
};

} // namespace duckdb

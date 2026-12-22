#include "iresearch/core_functions/aggregate/algebraic_functions.hpp"
#include "iresearch/core_functions/aggregate/algebraic/covar.hpp"
#include "iresearch/core_functions/aggregate/algebraic/stddev.hpp"
#include "iresearch/core_functions/aggregate/algebraic/corr.hpp"
#include "iresearch/function/function_set.hpp"

namespace duckdb {

AggregateFunction CorrFun::GetFunction() {
	auto fun = AggregateFunction::BinaryAggregate<CorrState, double, double, double, CorrOperation>(
	    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
	fun.GetSignature().GetParameter(0).SetName("y");
	fun.GetSignature().GetParameter(1).SetName("x");
	return fun;
}
} // namespace duckdb

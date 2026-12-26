#include "iresearch/core_functions/aggregate/distributive_functions.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/function/aggregate/distributive_function_utils.hpp"
#include "iresearch/function/aggregate_state_layout.hpp"
#include "iresearch/function/function_set.hpp"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

namespace duckdb {

namespace {

struct ProductState {
	using STATE_TYPE = OptionalStateType<StructStateType<double, int64_t>>;
	static constexpr const char *STATE_NAMES[] = {"mantissa", "exponent"};

	double mantissa;
	int64_t exponent;
	bool is_set;

	void Multiply(double factor) {
		const double product = mantissa * factor;
		if (IsFarFromLimits(product) || mantissa == 0 || factor == 0) [[likely]] {
			mantissa = product;
			return;
		}
		ProductState scaled = *this;
		scaled.MultiplyScaled(factor);
		*this = scaled;
	}

	double Value() const {
		constexpr int64_t LARGEST = std::numeric_limits<int>::max();
		return exponent == 0 ? mantissa
		                     : std::ldexp(mantissa, static_cast<int>(std::clamp(exponent, -LARGEST, LARGEST)));
	}

private:
	static bool IsFarFromLimits(double value) {
		constexpr uint64_t SMALLEST = std::bit_cast<uint64_t>(0x1p-512) << 1;
		constexpr uint64_t LARGEST = std::bit_cast<uint64_t>(0x1p512) << 1;
		return (std::bit_cast<uint64_t>(value) << 1) - SMALLEST < LARGEST - SMALLEST;
	}

	[[gnu::noinline]] void MultiplyScaled(double factor) {
		int mantissa_exponent = 0;
		int factor_exponent = 0;
		mantissa = std::frexp(mantissa, &mantissa_exponent) * std::frexp(factor, &factor_exponent);
		if (std::isfinite(mantissa)) {
			exponent += mantissa_exponent + factor_exponent;
		}
	}
};

struct ProductFunction : public ClusteredStateCopy {
	static constexpr bool PLAIN_STATE = true;

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local.is_set = true;
		local.Multiply(input);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		for (idx_t i = 0; i < count; i++) {
			UpdateClusteredLocal(local, input);
		}
	}

	template <class STATE>
	static void Initialize(STATE &state) {
		state.mantissa = 1;
		state.exponent = 0;
		state.is_set = false;
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		target.Multiply(source.mantissa);
		target.exponent += source.exponent;
		target.is_set = target.is_set || source.is_set;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
			return;
		}
		target = state.Value();
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		UpdateClusteredLocal(state, input);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		UpdateClusteredLocal(state, input, count);
	}

	static bool IgnoreNull() {
		return true;
	}
};

} // namespace

AggregateFunction ProductFun::GetFunction() {
	auto fun = AggregateFunction::UnaryAggregate<ProductState, double, double, ProductFunction>(
	    LogicalType(LogicalTypeId::DOUBLE), LogicalType::DOUBLE);
	fun.GetSignature().GetParameter(0).SetName("arg");
	return fun;
}

} // namespace duckdb

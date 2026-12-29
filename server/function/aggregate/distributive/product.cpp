////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate_state_layout.hpp"
#include "server/function/set.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {
namespace {

struct ProductState {
  using STATE_TYPE = OptionalStateType<StructStateType<double, int64_t>>;
  static constexpr const char* STATE_NAMES[] = {"mantissa", "exponent"};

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
    return exponent == 0
             ? mantissa
             : std::ldexp(mantissa, static_cast<int>(
                                      std::clamp(exponent, -LARGEST, LARGEST)));
  }

 private:
  static bool IsFarFromLimits(double value) {
    constexpr uint64_t SMALLEST = std::bit_cast<uint64_t>(0x1p-512) << 1;
    constexpr uint64_t LARGEST = std::bit_cast<uint64_t>(0x1p512) << 1;
    return (std::bit_cast<uint64_t>(value) << 1) - SMALLEST <
           LARGEST - SMALLEST;
  }

  [[gnu::noinline]] void MultiplyScaled(double factor) {
    int mantissa_exponent = 0;
    int factor_exponent = 0;
    mantissa = std::frexp(mantissa, &mantissa_exponent) *
               std::frexp(factor, &factor_exponent);
    if (std::isfinite(mantissa)) {
      exponent += mantissa_exponent + factor_exponent;
    }
  }
};

struct ProductFunction : public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    local.is_set = true;
    local.Multiply(input);
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      UpdateClusteredLocal(local, input);
    }
  }

  template<typename STATE>
  static void Initialize(STATE& state) {
    state.mantissa = 1;
    state.exponent = 0;
    state.is_set = false;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    target.Multiply(source.mantissa);
    target.exponent += source.exponent;
    target.is_set = target.is_set || source.is_set;
  }

  static void CheckCombined(const ProductState&, ProductState& target) {
    constexpr int64_t kLargest = int64_t{1} << 61;
    target.exponent = std::clamp(target.exponent, -kLargest, kLargest);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
      return;
    }
    target = state.Value();
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    UpdateClusteredLocal(state, input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    UpdateClusteredLocal(state, input, count);
  }

  static bool IgnoreNull() { return true; }
};

}  // namespace

AggregateFunction ProductFun::GetFunction() {
  auto fun = AggregateFunction::UnaryAggregate<ProductState, double, double,
                                               ProductFunction>(
    LogicalType(LogicalTypeId::DOUBLE), LogicalType::DOUBLE);
  fun.GetSignature().GetParameter(0).SetName("arg");
  return fun;
}

}  // namespace duckdb

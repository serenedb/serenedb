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

#include <optional>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/containers/owning_string_map.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate/histogram_helpers.hpp"
#include "server/function/aggregate/list_aggregate.hpp"
#include "server/function/aggregate/nested/functions.hpp"
#include "server/function/aggregate/sql_value_map.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/optimizer/aggregate_rewrite.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"

namespace duckdb {
namespace {

template<typename T, typename Map>
struct HistogramAggState {
  Map* hist;
};

template<typename Map>
struct HistogramFunction {
  template<typename STATE>
  static void Destroy(STATE& state, AggregateInputData&) {
    if (state.hist) {
      delete state.hist;
    }
  }

  static bool IgnoreNull() { return true; }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (!source.hist) {
      return;
    }
    if (!target.hist) {
      target.hist = Map::CreateEmpty(input_data.allocator);
    }
    for (auto& entry : *source.hist) {
      Map::GetOrCreate(*target.hist, entry.first, input_data.allocator) +=
        entry.second;
    }
  }
};

template<typename TYPE>
struct DefaultMapType {
  using Type = TYPE;

  static TYPE* CreateEmpty(ArenaAllocator&) { return new TYPE(); }

  static auto& GetOrCreate(TYPE& map, const auto& key, ArenaAllocator&) {
    return map[key];
  }
};

template<typename TYPE>
struct StringMapType {
  using Type = TYPE;

  static TYPE* CreateEmpty(ArenaAllocator&) { return new TYPE(); }

  static auto& GetOrCreate(TYPE& map, const string_t& key,
                           ArenaAllocator& arena) {
    return map.GetOrCreate(key, arena);
  }
};

template<typename OP, typename T, typename Map>
void HistogramUpdateFunction(Vector inputs[], AggregateInputData& aggr_input,
                             idx_t input_count, Vector& state_vector,
                             idx_t count) {
  D_ASSERT(input_count == 1);

  auto& input = inputs[0];

  auto extra_state = OP::CreateExtraState();
  UnifiedVectorFormat input_data;
  OP::PrepareData(input, extra_state, input_data);

  auto states =
    state_vector.Values<HistogramAggState<T, typename Map::Type>*>();
  auto input_values = UnifiedVectorFormat::GetData<T>(input_data);
  for (idx_t i = 0; i < count; i++) {
    auto idx = input_data.sel->get_index(i);
    if (!input_data.validity.RowIsValid(idx)) {
      continue;
    }
    auto& state = *states[i].GetValue();
    if (!state.hist) {
      state.hist = Map::CreateEmpty(aggr_input.allocator);
    }
    auto& input_value = input_values[idx];
    ++Map::GetOrCreate(*state.hist, input_value, aggr_input.allocator);
  }
}

template<typename OP, typename T, typename Map>
void HistogramFinalizeFunction(Vector& state_vector,
                               AggregateFinalizeInputData&, Vector& result,
                               idx_t count, idx_t offset) {
  using HIST_STATE = HistogramAggState<T, typename Map::Type>;

  FinalizeLists<HIST_STATE>(
    state_vector, result, count, offset,
    [](const HIST_STATE& state) -> std::optional<idx_t> {
      if (!state.hist) {
        return {};
      }
      return state.hist->size();
    },
    [&] {
      return [&keys = MapVector::GetKeys(result),
              counts = FlatVector::GetDataMutable<uint64_t>(
                MapVector::GetValues(result))](const HIST_STATE& state,
                                               idx_t row) {
        for (auto& entry : *state.hist) {
          OP::template HistogramFinalize<T>(entry.first, keys, row);
          counts[row] = entry.second;
          row++;
        }
        return row;
      };
    });
}

template<typename OP, typename T, typename Map>
AggregateFunction GetHistogramFunction(const LogicalType& type) {
  using STATE_TYPE = HistogramAggState<T, typename Map::Type>;
  using HIST_FUNC = HistogramFunction<Map>;

  auto struct_type = LogicalType::MAP(type, LogicalType::UBIGINT);
  auto function = AggregateFunction(
    "histogram", {}, struct_type, AggregateFunction::StateSize<STATE_TYPE>,
    AggregateFunction::StateInitialize<STATE_TYPE, HIST_FUNC>,
    HistogramUpdateFunction<OP, T, Map>,
    AggregateFunction::StateCombine<STATE_TYPE, HIST_FUNC>,
    HistogramFinalizeFunction<OP, T, Map>, nullptr, nullptr,
    AggregateFunction::StateDestroy<STATE_TYPE, HIST_FUNC>);
  function.GetSignature().AddParameter("arg", type);
  function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  return function;
}

template<typename OP, typename T>
AggregateFunction GetMapType(const LogicalType& type) {
  return GetHistogramFunction<
    OP, T, DefaultMapType<sql_value_ordered_map_t<T, idx_t>>>(type);
}

template<typename OP>
AggregateFunction GetStringMapType(const LogicalType& type) {
  return GetHistogramFunction<OP, string_t,
                              StringMapType<OrderedOwningStringMap<idx_t>>>(
    type);
}

AggregateFunction GetHistogramFunction(const LogicalType& type) {
  return irs::ResolveOr<IntegerTypes::With<bool, float, double, string_t>>(
    type.InternalType(),
    [&]<typename T> {
      if constexpr (std::is_same_v<T, string_t>) {
        return GetStringMapType<HistogramStringFunctor>(type);
      } else {
        return GetMapType<HistogramFunctor, T>(type);
      }
    },
    [&] { return GetStringMapType<HistogramGenericFunctor>(type); });
}

FrequencyAggregateFinalizeResult FinalizeHistogramRewrite(
  FrequencyAggregateFinalizeInput& input) {
  auto& context = input.rewrite_input.context;
  auto frequency = BoundCastExpression::AddCastToType(
    context, std::move(input.frequency), LogicalType::UBIGINT);
  std::vector<std::unique_ptr<Expression>> entry_children;
  entry_children.push_back(std::move(input.value));
  entry_children.push_back(std::move(frequency));
  auto entry =
    BindBuiltinScalarExpression(context, "row", std::move(entry_children));

  std::vector<std::unique_ptr<Expression>> list_children;
  list_children.push_back(std::move(entry));
  auto list = BindBuiltinAggregate(context, "list", std::move(list_children),
                                   std::move(input.filter));
  auto list_type = list->GetReturnType();

  FrequencyAggregateFinalizeResult result;
  result.aggregates.push_back(std::move(list));
  auto list_ref = std::make_unique<BoundColumnRefExpression>(
    list_type, ColumnBinding(input.aggregate_index,
                             ProjectionIndex(result.aggregates.size() - 1)));
  std::vector<std::unique_ptr<Expression>> sort_children;
  sort_children.push_back(std::move(list_ref));
  auto sorted_entries =
    BindBuiltinScalarExpression(context, "list_sort", std::move(sort_children));
  std::vector<std::unique_ptr<Expression>> map_children;
  map_children.push_back(std::move(sorted_entries));
  result.result = BindBuiltinScalarExpression(context, "map_from_entries",
                                              std::move(map_children));
  D_ASSERT(result.result->GetReturnType() ==
           input.rewrite_input.aggregate.GetReturnType());
  return result;
}

std::unique_ptr<AggregateRewritePlan> RewriteHistogram(
  AggregateRewriteInput& input) {
  return FrequencyAggregateRewrite::Create(input, true, false,
                                           FinalizeHistogramRewrite);
}

std::unique_ptr<FunctionData> HistogramBindFunction(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(arguments.size() == 1);

  if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  function.ReplaceImplementation(
    GetHistogramFunction(arguments[0]->GetReturnType()));
  function.SetRewriteCallback(RewriteHistogram,
                              AggregateRewritePolicy::MANDATORY);
  return std::make_unique<VariableReturnBindData>(function.GetReturnType());
}

}  // namespace

AggregateFunctionSet HistogramFun::GetFunctions() {
  AggregateFunctionSet fun;
  AggregateFunction histogram_function(
    "histogram", {}, LogicalTypeId::MAP, nullptr, nullptr, nullptr, nullptr,
    nullptr, nullptr, HistogramBindFunction, nullptr);
  histogram_function.GetSignature().AddParameter("arg", LogicalType::ANY);
  fun.AddFunction(HistogramFun::BinnedHistogramFunction());
  fun.AddFunction(histogram_function);
  return fun;
}

}  // namespace duckdb

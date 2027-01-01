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

#include <bit>
#include <cmath>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/containers/owning_string_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "server/function/aggregate/arena_value.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/holistic/functions.hpp"
#include "server/function/aggregate/sort_key_helpers.hpp"
#include "server/function/aggregate/sql_value_map.hpp"
#include "server/function/aggregate/value_access.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/window/column_cursor.hpp"
#include "server/optimizer/aggregate_rewrite.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/operator.hpp"

// MODE( <expr1> )
// Returns the most frequent value for the values within expr1.
// NULL values are ignored. If all the values are NULL, or there are 0 rows,
// then the function returns NULL.

namespace duckdb {
namespace {

std::unique_ptr<Expression> BindScalar(ClientContext& context,
                                       std::string_view name,
                                       std::unique_ptr<Expression> child) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(child));
  return BindBuiltinScalarExpression(context, name, std::move(children));
}

std::unique_ptr<Expression> BindScalar(ClientContext& context,
                                       std::string_view name,
                                       std::unique_ptr<Expression> left,
                                       std::unique_ptr<Expression> right) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(left));
  children.push_back(std::move(right));
  return BindBuiltinScalarExpression(context, name, std::move(children));
}

FrequencyAggregateFinalizeResult FinalizeModeRewrite(
  FrequencyAggregateFinalizeInput& input) {
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(input.value));
  const char* aggregate_name;
  if (input.order_key) {
    std::vector<std::unique_ptr<Expression>> sort_children;
    sort_children.push_back(std::move(input.frequency));
    sort_children.push_back(
      std::make_unique<BoundConstantExpression>(Value("DESC NULLS LAST")));
    sort_children.push_back(std::move(input.order_key));
    sort_children.push_back(
      std::make_unique<BoundConstantExpression>(Value("ASC NULLS LAST")));
    auto sort_key = BindBuiltinScalarExpression(
      input.rewrite_input.context, "create_sort_key", std::move(sort_children));
    children.push_back(std::move(sort_key));
    aggregate_name = "arg_min";
  } else {
    children.push_back(std::move(input.frequency));
    aggregate_name = "arg_max";
  }

  FrequencyAggregateFinalizeResult result;
  auto aggregate =
    BindBuiltinAggregate(input.rewrite_input.context, aggregate_name,
                         std::move(children), std::move(input.filter));
  D_ASSERT(aggregate->GetReturnType() ==
           input.rewrite_input.aggregate.GetReturnType());
  result.aggregates.push_back(std::move(aggregate));
  result.result = std::make_unique<BoundColumnRefExpression>(
    input.rewrite_input.aggregate.GetReturnType(),
    ColumnBinding(input.aggregate_index, ProjectionIndex(0)));
  return result;
}

std::unique_ptr<AggregateRewritePlan> RewriteMode(
  AggregateRewriteInput& input) {
  return FrequencyAggregateRewrite::Create(input, true, true,
                                           FinalizeModeRewrite);
}

struct ModeAttr {
  ModeAttr() : first_row(std::numeric_limits<idx_t>::max()) {}
  size_t count{0};
  idx_t first_row;
};

template<typename KEY_TYPE>
struct ModeState {
  using Counts = std::conditional_t<std::is_same_v<KEY_TYPE, string_t>,
                                    OwningStringMap<ModeAttr>,
                                    sql_value_map_t<KEY_TYPE, ModeAttr>>;

  ModeState() {}

  SubFrames prevs;
  Counts* frequency_map = nullptr;
  ArenaValue<KEY_TYPE> mode{};
  size_t nonzero = 0;
  bool valid = false;
  size_t count = 0;

  //! The cursor used for reading the collection on this thread
  std::unique_ptr<WindowColumnCursor<KEY_TYPE>> cursor;

  ~ModeState() {
    if (frequency_map) {
      delete frequency_map;
    }
  }

  WindowColumnCursor<KEY_TYPE>& GetOrCreateCursor(
    const WindowPartitionInput& partition) {
    if (!cursor) {
      D_ASSERT(partition.inputs);
      D_ASSERT(partition.column_ids.size() == 1);
      cursor = std::make_unique<WindowColumnCursor<KEY_TYPE>>(partition);
    }
    return *cursor;
  }

  void Reset() {
    if (frequency_map) {
      frequency_map->clear();
    }
    nonzero = 0;
    count = 0;
    valid = false;
  }

  void ModeAdd(idx_t row, AggregateInputData& aggr_input_data) {
    const auto& key = (*cursor)[row];
    auto& attr = (*frequency_map)[key];
    auto new_count = (attr.count += 1);
    nonzero += size_t(new_count == 1);
    if (new_count > count) {
      valid = true;
      count = new_count;
      Update(key, aggr_input_data);
    } else if (new_count == count) {
      // The key now ties the mode, so the tie must be broken by frame position
      valid = false;
    }
  }

  void ModeRm(idx_t frame) {
    const auto& key = (*cursor)[frame];
    auto& attr = (*frequency_map)[key];
    auto old_count = attr.count;
    nonzero -= size_t(old_count == 1);

    attr.count -= 1;
    if (count == old_count && Equals::Operation(key, mode.value)) {
      valid = false;
    }
  }

  void Update(const KEY_TYPE& key, AggregateInputData& aggr_input_data) {
    mode.Assign(aggr_input_data.allocator, key);
  }

  //! Rescan the frequency map, breaking ties by the first tied value in the
  //! frames. The per-value first_row is not tracked by ModeRm, so it cannot be
  //! used here.
  template<typename INCLUDED>
  void ScanFrames(std::span<const FrameBounds> frames, const INCLUDED& included,
                  AggregateInputData& aggr_input_data) {
    auto highest_frequency = frequency_map->begin();
    size_t n_ties = 0;
    for (auto i = frequency_map->begin(); i != frequency_map->end(); ++i) {
      if (i == highest_frequency ||
          i->second.count > highest_frequency->second.count) {
        highest_frequency = i;
        n_ties = 1;
      } else if (i->second.count == highest_frequency->second.count) {
        ++n_ties;
      }
    }
    valid = highest_frequency != frequency_map->end() &&
            highest_frequency->second.count > 0;
    if (!valid) {
      return;
    }
    count = highest_frequency->second.count;
    if (n_ties == 1) {
      Update(highest_frequency->first, aggr_input_data);
      return;
    }
    for (const auto& frame : frames) {
      for (auto i = frame.start; i < frame.end; ++i) {
        if (!included(i)) {
          continue;
        }
        const auto& key = (*cursor)[i];
        const auto attr = frequency_map->find(key);
        if (attr != frequency_map->end() && attr->second.count == count) {
          Update(key, aggr_input_data);
          return;
        }
      }
    }
  }

  Counts::const_iterator Scan() const {
    //! Initialize control variables to first variable of the frequency map
    auto highest_frequency = frequency_map->begin();
    for (auto i = highest_frequency; i != frequency_map->end(); ++i) {
      // Tie break with the lowest insert position
      if (i->second.count > highest_frequency->second.count ||
          (i->second.count == highest_frequency->second.count &&
           i->second.first_row < highest_frequency->second.first_row)) {
        highest_frequency = i;
      }
    }
    return highest_frequency;
  }
};

struct BaseModeFunction {
  template<typename STATE>
  static void Initialize(STATE& state) {
    new (&state) STATE();
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Execute(STATE& state, const INPUT_TYPE& key,
                      AggregateInputData& input_data) {
    if (!state.frequency_map) {
      state.frequency_map = new STATE::Counts();
    }
    auto& i = GetOrCreate(*state.frequency_map, key, input_data.allocator);
    ++i.count;
    i.first_row = std::min<idx_t>(i.first_row, state.count);
    ++state.count;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& key,
                        AggregateUnaryInput& aggr_input) {
    Execute<INPUT_TYPE, STATE, OP>(state, key, aggr_input.input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& key,
                                AggregateUnaryInput& aggr_input, idx_t count) {
    if (!state.frequency_map) {
      state.frequency_map = new STATE::Counts();
    }
    auto& i =
      GetOrCreate(*state.frequency_map, key, aggr_input.input.allocator);
    i.count += count;
    i.first_row = std::min<idx_t>(i.first_row, state.count);
    state.count += count;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    if (!source.frequency_map) {
      return;
    }
    if (!target.frequency_map) {
      target.frequency_map = new STATE::Counts();
    }
    for (auto& val : *source.frequency_map) {
      auto& i = GetOrCreate(*target.frequency_map, val.first,
                            aggr_input_data.allocator);
      i.count += val.second.count;
      i.first_row = std::min(i.first_row, target.count + val.second.first_row);
    }
    target.count += source.count;
  }

  static bool IgnoreNull() { return true; }

  template<typename STATE>
  static void Destroy(STATE& state, AggregateInputData& aggr_input_data) {
    state.~STATE();
  }
};

struct ModeFunction : BaseModeFunction {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    FinalizeMode(state, finalize_data, [&](const T& value) {
      target = KeepIn(finalize_data.result, value);
    });
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    FinalizeMode(state, finalize_data, [&](const string_t& sort_key) {
      SortKeyValue::Assign(finalize_data.result, finalize_data.result_idx,
                           sort_key);
    });
  }

  template<typename STATE, typename WRITE>
  static void FinalizeMode(const STATE& state,
                           AggregateFinalizeData& finalize_data, WRITE write) {
    if (!state.frequency_map || state.frequency_map->empty()) {
      finalize_data.ReturnNull();
      return;
    }
    write(state.Scan()->first);
  }

  template<typename STATE, typename INPUT_TYPE>
  struct UpdateWindowState {
    STATE& state;
    WindowIncludedRows<INPUT_TYPE>& included;
    AggregateInputData& aggr_input_data;

    UpdateWindowState(STATE& state, WindowIncludedRows<INPUT_TYPE>& included,
                      AggregateInputData& aggr_input_data)
      : state(state), included(included), aggr_input_data(aggr_input_data) {}

    void Neither(idx_t begin, idx_t end) {}

    inline void Left(idx_t begin, idx_t end) {
      for (; begin < end; ++begin) {
        if (included(begin)) {
          state.ModeRm(begin);
        }
      }
    }

    inline void Right(idx_t begin, idx_t end) {
      for (; begin < end; ++begin) {
        if (included(begin)) {
          state.ModeAdd(begin, aggr_input_data);
        }
      }
    }

    void Both(idx_t begin, idx_t end) {}
  };

  template<typename STATE, typename INPUT_TYPE, typename RESULT_TYPE>
  static void Window(AggregateInputData& aggr_input_data,
                     const WindowPartitionInput& partition,
                     const_data_ptr_t g_state, data_ptr_t l_state,
                     const SubFrames* subframes_per_row, idx_t count,
                     Vector& result, idx_t row_idx) {
    auto& state = *reinterpret_cast<STATE*>(l_state);

    auto& cursor = state.GetOrCreateCursor(partition);
    const auto& fmask = partition.filter_mask;

    auto rdata = FlatVector::GetDataMutable<RESULT_TYPE>(result);
    auto& rmask = FlatVector::ValidityMutable(result);
    auto& prevs = state.prevs;
    if (prevs.empty()) {
      prevs.resize(1);
    }

    WindowIncludedRows<INPUT_TYPE> included{fmask, cursor};

    using Updater = UpdateWindowState<STATE, INPUT_TYPE>;
    Updater updater(state, included, aggr_input_data);

    if (!state.frequency_map) {
      if constexpr (std::is_same_v<INPUT_TYPE, string_t>) {
        state.frequency_map = new STATE::Counts(Allocator::DefaultAllocator());
      } else {
        state.frequency_map = new STATE::Counts();
      }
    }
    const size_t tau_inverse = 4;  // tau==0.25
    for (idx_t rid = 0; rid < count; ++rid) {
      const auto& frames = subframes_per_row[rid];

      if (state.nonzero <= (state.frequency_map->size() / tau_inverse) ||
          prevs.back().end <= frames.front().start ||
          frames.back().end <= prevs.front().start) {
        state.Reset();
        // for f ∈ F do
        for (const auto& frame : frames) {
          for (auto i = frame.start; i < frame.end; ++i) {
            if (included(i)) {
              state.ModeAdd(i, aggr_input_data);
            }
          }
        }
      } else {
        AggregateExecutor::IntersectFrames(prevs, frames, updater);
      }

      if (!state.valid) {
        state.ScanFrames(frames, included, aggr_input_data);
      }

      if (state.valid) {
        rdata[rid] = KeepIn(result, state.mode.value);
      } else {
        rmask.Set(rid, false);
      }

      prevs = frames;
    }
  }
};

AggregateFunction GetFallbackModeFunction(const LogicalType& type) {
  using STATE = ModeState<string_t>;
  using OP = ModeFunction;
  AggregateFunction aggr(
    {type}, type, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP,
                                       AggregateDestructorType::LEGACY>,
    AggregateSortKeyHelpers::UnaryUpdate<STATE, OP>,
    AggregateFunction::StateCombine<STATE, OP>,
    AggregateFunction::StateVoidFinalize<STATE, OP>);
  aggr.SetStateDestructorCallback(AggregateFunction::StateDestroy<STATE, OP>);
  aggr.SetIsHolistic(true);
  return aggr;
}

template<typename INPUT_TYPE>
AggregateFunction GetTypedModeFunction(const LogicalType& type) {
  using STATE = ModeState<INPUT_TYPE>;
  using OP = ModeFunction;
  auto func =
    AggregateFunction::UnaryAggregate<STATE, INPUT_TYPE, INPUT_TYPE, OP,
                                      AggregateDestructorType::LEGACY>(type,
                                                                       type);
  func.SetWindowBatchCallback(
    OP::template Window<STATE, INPUT_TYPE, INPUT_TYPE>);
  func.SetIsHolistic(true);
  return func;
}

AggregateFunction GetModeAggregate(const LogicalType& type) {
  return irs::ResolveOr<NumericTypes::With<interval_t, string_t>>(
    type.InternalType(),
    [&]<typename T> { return GetTypedModeFunction<T>(type); },
    [&] { return GetFallbackModeFunction(type); });
}

std::unique_ptr<FunctionData> BindModeAggregate(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  function.ReplaceImplementation(
    GetModeAggregate(arguments[0]->GetReturnType()));
  function.SetName("mode");
  function.SetRewriteCallback(RewriteMode, AggregateRewritePolicy::MANDATORY);
  function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
  return nullptr;
}

}  // namespace

AggregateFunctionSet ModeFun::GetFunctions() {
  AggregateFunctionSet mode("mode");
  AggregateFunction fun(
    {}, LogicalTypeId::ANY, nullptr, nullptr, nullptr, nullptr, nullptr,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, BindModeAggregate);
  fun.GetSignature().AddParameter("x", LogicalTypeId::ANY);
  mode.AddFunction(fun);
  return mode;
}

//===--------------------------------------------------------------------===//
// Entropy
//===--------------------------------------------------------------------===//
namespace {

FrequencyAggregateFinalizeResult FinalizeEntropyRewrite(
  FrequencyAggregateFinalizeInput& input) {
  auto& context = input.rewrite_input.context;
  std::vector<std::unique_ptr<Expression>> total_children;
  total_children.push_back(input.frequency->Copy());
  auto total =
    BindBuiltinAggregate(context, "sum", std::move(total_children),
                         input.filter ? input.filter->Copy() : nullptr);

  auto log_frequency = BindScalar(context, "log2", input.frequency->Copy());
  auto weighted_frequency = BindScalar(context, "*", std::move(input.frequency),
                                       std::move(log_frequency));
  std::vector<std::unique_ptr<Expression>> weighted_children;
  weighted_children.push_back(std::move(weighted_frequency));
  auto weighted = BindBuiltinAggregate(
    context, "sum", std::move(weighted_children), std::move(input.filter));

  FrequencyAggregateFinalizeResult result;
  auto total_type = total->GetReturnType();
  auto weighted_type = weighted->GetReturnType();
  result.aggregates.push_back(std::move(total));
  result.aggregates.push_back(std::move(weighted));

  auto total_ref = std::make_unique<BoundColumnRefExpression>(
    total_type, ColumnBinding(input.aggregate_index, ProjectionIndex(0)));
  auto weighted_ref = std::make_unique<BoundColumnRefExpression>(
    weighted_type, ColumnBinding(input.aggregate_index, ProjectionIndex(1)));
  auto log_total = BindScalar(context, "log2", total_ref->Copy());
  auto normalized =
    BindScalar(context, "/", std::move(weighted_ref), std::move(total_ref));
  auto entropy =
    BindScalar(context, "-", std::move(log_total), std::move(normalized));
  result.result = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_COALESCE, LogicalType::DOUBLE, std::move(entropy),
    std::make_unique<BoundConstantExpression>(Value::DOUBLE(0)));
  return result;
}

std::unique_ptr<AggregateRewritePlan> RewriteEntropy(
  AggregateRewriteInput& input) {
  return FrequencyAggregateRewrite::Create(input, true, false,
                                           FinalizeEntropyRewrite);
}

template<typename STATE>
double FinalizeEntropy(STATE& state) {
  if (!state.frequency_map) {
    return 0;
  }
  std::vector<size_t> frequencies;
  frequencies.reserve(state.frequency_map->size());
  for (const auto& [_, seen] : *state.frequency_map) {
    frequencies.push_back(seen.count);
  }
  // the sum of doubles depends on their order, that of the map on the process
  irs::ordering::UnstableSort(std::span{frequencies});
  const auto count = static_cast<double>(state.count);
  double entropy = 0;
  double part = 0;
  size_t last = 0;
  for (const auto frequency : frequencies) {
    if (frequency != last) {
      const auto share = static_cast<double>(frequency) / count;
      part = share * std::log2(count / static_cast<double>(frequency));
      last = frequency;
    }
    entropy += part;
  }
  return entropy;
}

struct EntropyFunction : BaseModeFunction {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    target = FinalizeEntropy(state);
  }
};

template<typename INPUT_TYPE>
AggregateFunction GetTypedEntropyFunction(const LogicalType& type) {
  using STATE = ModeState<INPUT_TYPE>;
  using OP = EntropyFunction;
  auto func =
    AggregateFunction::UnaryAggregate<STATE, INPUT_TYPE, double, OP,
                                      AggregateDestructorType::LEGACY>(
      type, LogicalType::DOUBLE);
  func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  func.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  return func;
}

AggregateFunction GetFallbackEntropyFunction(const LogicalType& type) {
  using STATE = ModeState<string_t>;
  using OP = EntropyFunction;
  AggregateFunction func(
    {type}, LogicalType::DOUBLE, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP,
                                       AggregateDestructorType::LEGACY>,
    AggregateSortKeyHelpers::UnaryUpdate<STATE, OP>,
    AggregateFunction::StateCombine<STATE, OP>,
    AggregateFunction::StateFinalize<STATE, double, OP>,
    FunctionNullHandling::SPECIAL_HANDLING);
  func.SetStateDestructorCallback(AggregateFunction::StateDestroy<STATE, OP>);
  func.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  return func;
}

AggregateFunction GetEntropyFunction(const LogicalType& type) {
  return irs::ResolveOr<
    PhysicalTypeAxis<uint16_t, uint32_t, uint64_t, int16_t, int32_t, int64_t,
                     float, double, string_t>>(
    type.InternalType(),
    [&]<typename T> { return GetTypedEntropyFunction<T>(type); },
    [&] { return GetFallbackEntropyFunction(type); });
}

std::unique_ptr<FunctionData> BindEntropyAggregate(
  BindAggregateFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  function.ReplaceImplementation(
    GetEntropyFunction(arguments[0]->GetReturnType()));
  function.SetName("entropy");
  function.SetRewriteCallback(RewriteEntropy,
                              AggregateRewritePolicy::MANDATORY);
  return nullptr;
}

}  // namespace

AggregateFunctionSet EntropyFun::GetFunctions() {
  AggregateFunctionSet entropy("entropy");
  AggregateFunction fun(
    {}, LogicalType::DOUBLE, nullptr, nullptr, nullptr, nullptr, nullptr,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, BindEntropyAggregate);
  fun.GetSignature().AddParameter("x", LogicalTypeId::ANY);
  fun.SetCollationHandling(FunctionCollationHandling::COMPARE_ARGUMENTS);
  entropy.AddFunction(fun);
  return entropy;
}

}  // namespace duckdb

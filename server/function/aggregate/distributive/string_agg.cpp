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
#include <string_view>

#include "iresearch/types/null_value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {
namespace {

struct StringAggState {
  using STATE_TYPE = OptionalStateType<StateString<StateReturnType>>;

  string_t value;
  bool is_set;
  uint32_t alloc_size;
};

struct StringAggBindData : public FunctionData {
  explicit StringAggBindData(std::string sep_p) : sep(std::move(sep_p)) {}

  std::string sep;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StringAggBindData>(sep);
  }
  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<StringAggBindData>(other_p);
    return sep == other.sep;
  }
};

struct StringAggFunction {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = state.value;
    }
  }

  static bool IgnoreNull() { return true; }

  static inline void PerformOperation(StringAggState& state,
                                      ArenaAllocator& allocator,
                                      const char* str, const char* sep,
                                      idx_t str_size, idx_t sep_size,
                                      idx_t expected_size = 0) {
    idx_t new_size;
    auto current_size = state.value.GetSize();
    if (!state.is_set) {
      new_size = str_size;
    } else {
      new_size = current_size + sep_size + str_size;
    }
    char* target_data;
    if (new_size > state.alloc_size && new_size > string_t::INLINE_LENGTH) {
      // need to (re-)allocate space
      if (new_size > std::numeric_limits<uint32_t>::max()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG("string_agg string size exceeds maximum string size"));
      }
      const auto is_known = state.alloc_size == 0 && expected_size >= new_size;
      state.alloc_size =
        std::min<idx_t>(is_known ? expected_size : std::bit_ceil(new_size),
                        string_t::MAX_STRING_SIZE);
      target_data = char_ptr_cast(allocator.Allocate(state.alloc_size));
      if (current_size > 0) {
        // copy over the current data
        memcpy(target_data, state.value.GetData(), current_size);
      }
      state.value = string_t(target_data, new_size);
    } else {
      target_data = state.value.GetDataWriteable();
    }
    if (!state.is_set) {
      memcpy(target_data, str, str_size);
      state.is_set = true;
    } else {
      // copy the separator
      target_data += current_size;
      memcpy(target_data, sep, sep_size);
      // copy the string
      target_data += sep_size;
      memcpy(target_data, str, str_size);
    }
    state.value.SetSizeAndFinalize(new_size, state.alloc_size);
  }

  static void PerformOperation(StringAggState& state, ArenaAllocator& allocator,
                               string_t str,
                               optional_ptr<FunctionData> data_p) {
    auto& data = downCast<StringAggBindData>(*data_p);
    PerformOperation(state, allocator, str.GetData(), data.sep.c_str(),
                     str.GetSize(), data.sep.size());
  }

  static void Update(Vector inputs[], AggregateInputData& input,
                     const idx_t input_count, Vector& states,
                     const idx_t count) {
    if (states.GetVectorType() != VectorType::CONSTANT_VECTOR) {
      AggregateFunction::UnaryScatterUpdate<StringAggState, string_t,
                                            StringAggFunction>(
        inputs, input, input_count, states, count);
      return;
    }
    auto& state = **ConstantVector::GetData<StringAggState*>(states);
    const auto texts = inputs[0].Values<string_t>();
    const std::string_view sep =
      downCast<StringAggBindData>(*input.bind_data).sep;
    idx_t size = state.value.GetSize();
    for (idx_t i = 0; i < count && state.alloc_size == 0; ++i) {
      size += texts[i].IsValid()
                ? sep.size() + texts[i].GetValueUnsafe().GetSize()
                : 0;
    }
    for (idx_t i = 0; i < count; ++i) {
      if (texts[i].IsValid()) {
        const auto& text = texts[i].GetValueUnsafe();
        PerformOperation(state, input.allocator, text.GetData(), sep.data(),
                         text.GetSize(), sep.size(), size);
      }
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    PerformOperation(state, unary_input.input.allocator, input,
                     unary_input.input.bind_data);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& aggr_input_data) {
    if (!source.is_set) {
      // source is not set: skip combining
      return;
    }
    PerformOperation(target, aggr_input_data.allocator, source.value,
                     aggr_input_data.bind_data);
  }

  static void CombineStates(Vector& source, Vector& target,
                            AggregateInputData& input, const idx_t count) {
    if (input.combine_multiplicities) {
      AggregateFunction::StateCombine<StringAggState, StringAggFunction>(
        source, target, input, count);
      return;
    }
    const auto sources = source.Values<const StringAggState*>();
    const auto targets = target.Values<StringAggState*>();
    const std::string_view sep =
      downCast<StringAggBindData>(*input.bind_data).sep;
    for (idx_t begin = 0, end = 0; begin < count; begin = end) {
      auto& into = *targets[begin].GetValueUnsafe();
      idx_t size = into.value.GetSize();
      for (end = begin; end < count && targets[end].GetValueUnsafe() == &into;
           ++end) {
        size += sep.size() + sources[end].GetValueUnsafe()->value.GetSize();
      }
      for (auto i = begin; i < end; ++i) {
        if (const auto& from = *sources[i].GetValueUnsafe(); from.is_set) {
          PerformOperation(into, input.allocator, from.value.GetData(),
                           sep.data(), from.value.GetSize(), sep.size(), size);
        }
      }
    }
  }
};

//! Binds the separator into the bind data. It stays part of the expression
//! tree, and the aggregate is handed it along with the input - the update
//! callback only consumes the leading input argument
std::unique_ptr<FunctionData> StringAggBind(BindAggregateFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() == 1) {
    // single argument: default to comma
    return std::make_unique<StringAggBindData>(",");
  }
  D_ASSERT(arguments.size() == 2);
  // Check if any argument is of UNKNOWN type (parameter not yet bound)
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
  }
  auto separator_val = input.GetConstant(1);
  std::string separator_string = ",";
  if (separator_val.IsNull()) {
    arguments[0] =
      std::make_unique<BoundConstantExpression>(Value(LogicalType::VARCHAR));
  } else {
    separator_string = separator_val.ToString();
  }
  return std::make_unique<StringAggBindData>(std::move(separator_string));
}

void StringAggSerialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data_p,
                        const BoundAggregateFunction& function) {
  auto bind_data = downCast<StringAggBindData>(*bind_data_p);
  serializer.WriteProperty(100, "separator", bind_data.sep);
}

std::unique_ptr<FunctionData> StringAggDeserialize(
  Deserializer& deserializer, BoundAggregateFunction& bound_function) {
  auto sep = deserializer.ReadProperty<std::string>(100, "separator");
  return std::make_unique<StringAggBindData>(std::move(sep));
}

AggregateStateLayout StringAggStateType(AggregateLayoutInput& input) {
  auto& function = input.function;
  using ST = StringAggState::STATE_TYPE;
  AggregateStateLayout layout;
  layout.type =
    AggregateFunction::BuildStateLogical<ST, StringAggState>(function);
  layout.total_state_size = AlignValue<idx_t>(sizeof(StringAggState));
  layout.field = BuildStateField<ST>();
  if (function.GetArguments().size() == 2) {
    // record the value of the separator if explicitly provided
    layout.constant_parameters.emplace(
      1, Value(downCast<StringAggBindData>(*input.bind_data).sep));
  }
  return layout;
}

}  // namespace

AggregateFunctionSet StringAggFun::GetFunctions() {
  AggregateFunctionSet string_agg;
  AggregateFunction string_agg_param(
    {LogicalType::ANY_PARAMS(LogicalType::VARCHAR)}, LogicalType::VARCHAR,
    AggregateFunction::StateSize<StringAggState>,
    AggregateFunction::StateInitialize<StringAggState, StringAggFunction>,
    StringAggFunction::Update, StringAggFunction::CombineStates,
    AggregateFunction::StateFinalize<StringAggState, string_t,
                                     StringAggFunction>,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, StringAggBind);

  string_agg_param.GetSignature().GetParameter(0).SetName("str");
  string_agg_param.SetSerializeCallback(StringAggSerialize);
  string_agg_param.SetDeserializeCallback(StringAggDeserialize);
  string_agg_param.SetStructStateExport(StringAggStateType);
  string_agg_param.SetNeedsOrder(true);
  string_agg_param.SetConcatenation(AggregateConcatenation::COPIES);
  string_agg.AddFunction(string_agg_param);
  string_agg_param.GetSignature().AddParameter("arg", LogicalType::VARCHAR);
  string_agg.AddFunction(string_agg_param);
  return string_agg;
}

}  // namespace duckdb

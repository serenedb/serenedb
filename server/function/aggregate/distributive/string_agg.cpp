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
#include <cstring>
#include <numeric>
#include <string_view>

#include "iresearch/types/null_value.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/flat.hpp"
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

[[noreturn]] IRS_NO_INLINE void ThrowTooLong() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("string_agg string size exceeds maximum string size"));
}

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

  static char* Reserve(StringAggState& state, ArenaAllocator& allocator,
                       idx_t size, idx_t expected_size) {
    if (size <= state.alloc_size || size <= string_t::INLINE_LENGTH) {
      return state.value.GetDataWriteable();
    }
    if (size > string_t::MAX_STRING_SIZE) {
      ThrowTooLong();
    }
    const auto is_known = state.alloc_size == 0 && expected_size >= size;
    state.alloc_size =
      std::min<idx_t>(is_known ? expected_size : std::bit_ceil(size),
                      string_t::MAX_STRING_SIZE);
    auto* const data = char_ptr_cast(allocator.Allocate(state.alloc_size));
    if (const auto written = state.value.GetSize()) {
      memcpy(data, state.value.GetData(), written);
    }
    state.value = string_t(data, UnsafeNumericCast<uint32_t>(size));
    return data;
  }

  static char* Write(char* out, bool is_first, std::string_view text,
                     std::string_view sep, idx_t copies) {
    auto* const begin = out;
    if (!is_first) {
      memcpy(out, sep.data(), sep.size());
      out += sep.size();
    }
    memcpy(out, text.data(), text.size());
    out += text.size();
    if (copies == 1) {
      return out;
    }
    auto* end = begin + copies * (sep.size() + text.size());
    if (is_first) {
      memcpy(out, sep.data(), sep.size());
      out += sep.size();
      end -= sep.size();
    }
    while (out < end) {
      const auto chunk = std::min(out - begin, end - out);
      memcpy(out, begin, chunk);
      out += chunk;
    }
    return end;
  }

  static void Append(StringAggState& state, ArenaAllocator& allocator,
                     std::string_view text, std::string_view sep,
                     idx_t expected_size = 0) {
    const idx_t old_size = state.value.GetSize();
    const idx_t new_size =
      old_size + (state.is_set ? sep.size() : 0) + text.size();
    auto* const data = Reserve(state, allocator, new_size, expected_size);
    Write(data + old_size, !state.is_set, text, sep, 1);
    state.is_set = true;
    state.value.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(new_size),
                                   state.alloc_size);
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
        Append(state, input.allocator, texts[i].GetValueUnsafe().AsView(), sep,
               size);
      }
    }
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    Append(state, unary_input.input.allocator, input.AsView(),
           downCast<StringAggBindData>(*unary_input.input.bind_data).sep);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  static void CombineStates(Vector& source, Vector& target,
                            AggregateInputData& input, const idx_t count) {
    CombineExported(FlatVector::GetData<data_ptr_t>(source),
                    FlatVector::GetData<data_ptr_t>(target), nullptr, input,
                    count);
  }

  static void CombineExported(const data_ptr_t* sources,
                              const data_ptr_t* targets,
                              const idx_t* multiplicities,
                              AggregateInputData& input, idx_t count) {
    const std::string_view sep =
      downCast<StringAggBindData>(*input.bind_data).sep;
    const auto source_at = [&](idx_t i) -> const StringAggState& {
      return *reinterpret_cast<const StringAggState*>(sources[i]);
    };
    const auto copies_at = [&](idx_t i) -> idx_t {
      if (!source_at(i).is_set) {
        return 0;
      }
      return multiplicities ? multiplicities[i] : 1;
    };
    for (idx_t begin = 0, end = 0; begin < count; begin = end) {
      auto& into = *reinterpret_cast<StringAggState*>(targets[begin]);
      const idx_t old_size = into.value.GetSize();
      bool is_set = into.is_set;
      idx_t size = old_size;
      for (end = begin; end < count && targets[end] == targets[begin]; ++end) {
        if (const auto copies = copies_at(end); copies != 0) {
          const auto text_size = source_at(end).value.GetSize();
          size = std::saturating_add(
            size, std::saturating_mul(copies, sep.size() + text_size));
          size -= is_set ? 0 : sep.size();
          is_set = true;
        }
      }
      if (size != old_size) {
        auto* out = Reserve(into, input.allocator, size, size) + old_size;
        bool is_first = !into.is_set;
        for (auto i = begin; i < end; ++i) {
          if (const auto copies = copies_at(i); copies != 0) {
            out =
              Write(out, is_first, source_at(i).value.AsView(), sep, copies);
            is_first = false;
          }
        }
        into.value.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(size),
                                      into.alloc_size);
      }
      into.is_set = is_set;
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

  string_agg_param.SetCombineExportedCallback(
    StringAggFunction::CombineExported);
  string_agg_param.GetSignature().GetParameter(0).SetName("str");
  string_agg_param.SetSerializeCallback(StringAggSerialize);
  string_agg_param.SetDeserializeCallback(StringAggDeserialize);
  string_agg_param.SetStructStateExport(StringAggStateType);
  string_agg_param.SetConcatenation(AggregateConcatenation::COPIES);
  string_agg.AddFunction(string_agg_param);
  string_agg_param.GetSignature().AddParameter("arg", LogicalType::VARCHAR);
  string_agg.AddFunction(string_agg_param);
  return string_agg;
}

}  // namespace duckdb

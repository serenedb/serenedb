////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <bit>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/pg/types/mapping.hpp"
#include "iresearch/pg/types/range.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct ConcatFunctionData : public FunctionData {
  ConcatFunctionData(const LogicalType& return_type_p, bool is_operator_p)
    : return_type(return_type_p), is_operator(is_operator_p) {}

  LogicalType return_type;

  bool is_operator = false;

 public:
  bool Equals(const FunctionData& other_p) const override;
  std::unique_ptr<FunctionData> Copy() const override;
};

bool ConcatFunctionData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<ConcatFunctionData>(other_p);
  return return_type == other.return_type && is_operator == other.is_operator;
}

std::unique_ptr<FunctionData> ConcatFunctionData::Copy() const {
  return std::make_unique<ConcatFunctionData>(return_type, is_operator);
}

void StringConcatFunction(DataChunk& args, Vector& result,
                          bool null_if_any_null) {
  // iterate over the vectors to count how large the final string will be
  idx_t constant_lengths = 0;
  bool constant_null = false;
  std::vector<idx_t> result_lengths(args.size(), 0);
  std::vector<bool> row_null(null_if_any_null ? args.size() : 0, false);
  for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
    const auto& input = args.data[col_idx];
    D_ASSERT(input.GetType().InternalType() == PhysicalType::VARCHAR);
    if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(input)) {
        // constant null, skip
        constant_null = true;
        continue;
      }
      auto input_data = ConstantVector::GetData<string_t>(input);
      constant_lengths += input_data->GetSize();
    } else {
      // now get the lengths of each of the input elements
      for (auto entry : input.Values<string_t>()) {
        if (!entry.IsValid()) {
          if (null_if_any_null) {
            row_null[entry.GetIndex()] = true;
          }
          continue;
        }
        result_lengths[entry.GetIndex()] += entry.GetValue().GetSize();
      }
    }
  }
  if (null_if_any_null && constant_null) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }

  // first we allocate the empty strings for each of the values
  auto result_data = FlatVector::ScatterWriter<string_t>(result);
  for (idx_t i = 0; i < args.size(); i++) {
    if (null_if_any_null && row_null[i]) {
      result_data.SetInvalid(i);
      continue;
    }
    // allocate an empty string of the required size
    idx_t str_length = constant_lengths + result_lengths[i];
    result_data[i].EmptyString(str_length);
    // we reuse the result_lengths vector to store the currently appended size
    result_lengths[i] = 0;
  }

  // now that the empty space for the strings has been allocated, perform the
  // concatenation
  for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
    const auto& input = args.data[col_idx];

    // loop over the vector and concat to all results
    if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      // constant vector
      if (ConstantVector::IsNull(input)) {
        // constant null, skip
        continue;
      }
      // append the constant vector to each of the strings
      auto input_data = ConstantVector::GetData<string_t>(input);
      auto input_ptr = input_data->GetData();
      auto input_len = input_data->GetSize();
      for (idx_t i = 0; i < args.size(); i++) {
        if (null_if_any_null && row_null[i]) {
          continue;
        }
        memcpy(result_data[i].GetDataWriteable() + result_lengths[i], input_ptr,
               input_len);
        result_lengths[i] += input_len;
      }
    } else {
      for (auto entry : input.Values<string_t>()) {
        if (!entry.IsValid()) {
          continue;
        }
        auto i = entry.GetIndex();
        if (null_if_any_null && row_null[i]) {
          continue;
        }
        auto& input_str = entry.GetValue();
        auto input_ptr = input_str.GetData();
        auto input_len = input_str.GetSize();
        memcpy(result_data[i].GetDataWriteable() + result_lengths[i], input_ptr,
               input_len);
        result_lengths[i] += input_len;
      }
    }
  }
  for (idx_t i = 0; i < args.size(); i++) {
    if (null_if_any_null && row_null[i]) {
      continue;
    }
    result_data[i].Finalize();
  }
}

string_t ConcatInlined(const string_t& a, const string_t& b) {
  D_ASSERT(a.GetSize() + b.GetSize() <= string_t::INLINE_LENGTH);
  constexpr auto LENGTH_BITS = 8 * (sizeof(string_t) - string_t::INLINE_LENGTH);
  const auto appended = std::bit_cast<__uint128_t>(b) >>
                        LENGTH_BITS << (8 * a.GetSize()) << LENGTH_BITS;
  return std::bit_cast<string_t>(std::bit_cast<__uint128_t>(a) + b.GetSize() +
                                 appended);
}

void ConcatOperator(DataChunk& args, ExpressionState& state, Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result,
    [&](const string_t& a, const string_t& b) {
      auto a_length = a.GetSize();
      auto b_length = b.GetSize();

      auto target_length = a_length + b_length;
      if (target_length <= string_t::INLINE_LENGTH) {
        return ConcatInlined(a, b);
      }
      auto a_data = a.GetData();
      auto b_data = b.GetData();
      auto target = StringVector::EmptyString(result, target_length);
      auto target_data = target.GetDataWriteable();

      memcpy(target_data, a_data, a_length);
      memcpy(target_data + a_length, b_data, b_length);
      target.Finalize();
      return target;
    });
}

bitstring_t ConcatBitsInlined(const bitstring_t& a, idx_t a_bits,
                              const bitstring_t& b, idx_t b_bits) {
  constexpr auto PADDING_AT =
    8 * (sizeof(bitstring_t) - bitstring_t::INLINE_LENGTH);
  constexpr auto BITS_AT = PADDING_AT + 8;
  const auto load = [](const bitstring_t& value, idx_t bits) {
    const auto bytes = std::bit_cast<__uint128_t>(value) >> BITS_AT;
    return absl::gbswap_64(static_cast<uint64_t>(bytes)) << (-bits % 8);
  };
  const auto bits = a_bits + b_bits;
  const auto padding = -bits % 8;
  const auto joined = load(a, a_bits) | load(b, b_bits) >> a_bits;
  const auto padded = joined >> padding | ~(~uint64_t{0} >> padding);
  return std::bit_cast<bitstring_t>(
    __uint128_t{absl::gbswap_64(padded)} << BITS_AT | padding << PADDING_AT |
    ((bits + padding) / 8 + 1));
}

void BitConcatOperator(DataChunk& args, Vector& result) {
  BinaryExecutor::Execute<bitstring_t, bitstring_t, bitstring_t>(
    args.data[0], args.data[1], result,
    [&](const bitstring_t& a, const bitstring_t& b) {
      const auto a_bits = Bit::BitLength(a);
      const auto b_bits = Bit::BitLength(b);
      if (a_bits + b_bits <= 64 && b_bits != 0) {
        return ConcatBitsInlined(a, a_bits, b, b_bits);
      }
      auto target = StringVector::EmptyString(
        result, Bit::ComputeBitstringLen(a_bits + b_bits));
      Bit::Concat(a, b, target);
      return target;
    });
}

struct ListConcatInputData {
  ListConcatInputData(const Vector& input, idx_t size)
    : input(input),
      child_vec(ListVector::GetChild(input)),
      list_data(input.Values<list_entry_t>()) {}

  const Vector& input;
  const Vector& child_vec;
  VectorIterator<list_entry_t> list_data;
};

template<typename T>
void ListConcatTyped(const std::vector<ListConcatInputData>& input_data,
                     const std::vector<bool>& row_invalid, Vector& result,
                     idx_t count) {
  idx_t total = 0;
  for (idx_t r = 0; r < count; r++) {
    if (row_invalid[r]) {
      continue;
    }
    for (auto& input : input_data) {
      auto list_val = input.list_data[r];
      if (list_val.IsValid()) {
        total += list_val.GetValue().length;
      }
    }
  }
  std::vector<VectorIterator<T>> child_values;
  child_values.reserve(input_data.size());
  for (auto& input : input_data) {
    child_values.emplace_back(input.child_vec.template Values<T>());
  }
  const auto base = ListVector::GetListSize(result);
  ListVector::Reserve(result, base + total);
  auto& child = ListVector::GetChildMutable(result);
  {
    auto child_writer = FlatVector::Writer<T>(child, total, base);
    auto result_writer = FlatVector::Writer<list_entry_t>(result, count);
    idx_t offset = base;
    for (idx_t r = 0; r < count; r++) {
      if (row_invalid[r]) {
        result_writer.WriteNull();
        continue;
      }
      const auto start = offset;
      for (idx_t i = 0; i < input_data.size(); i++) {
        auto list_val = input_data[i].list_data[r];
        if (!list_val.IsValid()) {
          continue;
        }
        const auto& list_entry = list_val.GetValue();
        const auto& values = child_values[i];
        for (idx_t k = list_entry.offset;
             k < list_entry.offset + list_entry.length; k++) {
          auto value = values[k];
          if (!value.IsValid()) {
            child_writer.WriteNull();
          } else if constexpr (std::is_same_v<T, string_t>) {
            child_writer.WriteStringRef(value.GetValue());
          } else {
            child_writer.WriteValue(value.GetValue());
          }
        }
        offset += list_entry.length;
      }
      result_writer.WriteValue(list_entry_t(start, offset - start));
    }
  }
  if constexpr (std::is_same_v<T, string_t>) {
    for (auto& input : input_data) {
      StringVector::AddHeapReference(child, input.child_vec);
    }
  }
}

void ListConcatFunction(DataChunk& args, ExpressionState& state, Vector& result,
                        bool is_operator) {
  auto count = args.size();

  std::vector<ListConcatInputData> input_data;
  for (const auto& input : args.data) {
    if (!is_operator && input.GetType().id() == LogicalTypeId::SQLNULL) {
      // LIST_CONCAT ignores NULL values
      continue;
    }
    input_data.emplace_back(input, count);
  }

  // the || operator yields NULL when every input is NULL, while list_concat
  // skips NULLs
  std::vector<bool> row_invalid(count, is_operator);
  if (is_operator) {
    for (auto& input : input_data) {
      for (idx_t r = 0; r < count; r++) {
        if (input.list_data[r].IsValid()) {
          row_invalid[r] = false;
        }
      }
    }
  }

  switch (ListType::GetChildType(result.GetType()).InternalType()) {
    case PhysicalType::BOOL:
      return ListConcatTyped<bool>(input_data, row_invalid, result, count);
    case PhysicalType::INT8:
      return ListConcatTyped<int8_t>(input_data, row_invalid, result, count);
    case PhysicalType::INT16:
      return ListConcatTyped<int16_t>(input_data, row_invalid, result, count);
    case PhysicalType::INT32:
      return ListConcatTyped<int32_t>(input_data, row_invalid, result, count);
    case PhysicalType::INT64:
      return ListConcatTyped<int64_t>(input_data, row_invalid, result, count);
    case PhysicalType::INT128:
      return ListConcatTyped<hugeint_t>(input_data, row_invalid, result, count);
    case PhysicalType::UINT8:
      return ListConcatTyped<uint8_t>(input_data, row_invalid, result, count);
    case PhysicalType::UINT16:
      return ListConcatTyped<uint16_t>(input_data, row_invalid, result, count);
    case PhysicalType::UINT32:
      return ListConcatTyped<uint32_t>(input_data, row_invalid, result, count);
    case PhysicalType::UINT64:
      return ListConcatTyped<uint64_t>(input_data, row_invalid, result, count);
    case PhysicalType::UINT128:
      return ListConcatTyped<uhugeint_t>(input_data, row_invalid, result,
                                         count);
    case PhysicalType::FLOAT:
      return ListConcatTyped<float>(input_data, row_invalid, result, count);
    case PhysicalType::DOUBLE:
      return ListConcatTyped<double>(input_data, row_invalid, result, count);
    case PhysicalType::INTERVAL:
      return ListConcatTyped<interval_t>(input_data, row_invalid, result,
                                         count);
    case PhysicalType::VARCHAR:
      return ListConcatTyped<string_t>(input_data, row_invalid, result, count);
    default:
      break;
  }

  auto result_writer = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t r = 0; r < count; r++) {
    if (row_invalid[r]) {
      result_writer.WriteNull();
      continue;
    }
    auto list = result_writer.WriteDynamicList();
    for (auto& input : input_data) {
      auto list_val = input.list_data[r];
      if (!list_val.IsValid()) {
        continue;
      }
      const auto& list_entry = list_val.GetValue();
      list.Append(input.child_vec, *FlatVector::IncrementalSelectionVector(),
                  list_entry.offset + list_entry.length, list_entry.offset,
                  list_entry.length);
    }
  }
}

void ConcatFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ConcatFunctionData>(*func_expr.BindInfo());
  if (info.return_type.id() == LogicalTypeId::SQLNULL) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    return;
  }
  if (info.return_type.id() == LogicalTypeId::LIST) {
    return ListConcatFunction(args, state, result, info.is_operator);
  }
  if (info.return_type.id() == LogicalTypeId::BIT) {
    return BitConcatOperator(args, result);
  }
  if (info.is_operator) {
    if (args.ColumnCount() == 2) {
      return ConcatOperator(args, state, result);
    }
    return StringConcatFunction(args, result, true);
  }
  return StringConcatFunction(args, result, false);
}

void SetArgumentType(BoundScalarFunction& bound_function,
                     const LogicalType& type) {
  for (auto& arg : bound_function.GetArguments()) {
    arg = type;
  }
  bound_function.SetReturnType(type);
}

bool IsJoinedAsList(const BoundScalarFunction& function,
                    const LogicalType& type, bool is_operator) {
  if (type.id() != LogicalTypeId::LIST ||
      function.GetReturnType().id() == LogicalTypeId::LIST) {
    return type.id() == LogicalTypeId::LIST ||
           type.id() == LogicalTypeId::ARRAY;
  }
  return is_operator ? !irs::pg::IsMultirange(type)
                     : irs::pg::IsArrayDimension(type);
}

std::unique_ptr<FunctionData> BindListConcat(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::vector<std::unique_ptr<Expression>>& arguments, bool is_operator) {
  LogicalType child_type = LogicalType::SQLNULL;
  bool all_null = true;
  for (auto& arg : arguments) {
    auto& return_type = arg->GetReturnType();
    if (return_type == LogicalTypeId::SQLNULL) {
      // we mimic postgres behaviour: list_concat(NULL, my_list) = my_list
      continue;
    }
    all_null = false;
    if (return_type.id() == LogicalTypeId::UNKNOWN) {
      throw ParameterNotResolvedException();
    }
    if (!IsJoinedAsList(bound_function, return_type, is_operator)) {
      std::string type_list;
      for (idx_t arg_idx = 0; arg_idx < arguments.size(); arg_idx++) {
        absl::StrAppend(&type_list,
                        type_list.empty()                 ? ""
                        : arg_idx + 1 == arguments.size() ? " and "
                                                          : ", ",
                        arguments[arg_idx]->GetReturnType().ToString());
      }
      throw BinderException(
        *arg, "Cannot concatenate types %s - an explicit cast is required",
        type_list);
    }
    const auto& next_type = return_type.id() == LogicalTypeId::LIST
                              ? ListType::GetChildType(return_type)
                              : ArrayType::GetChildType(return_type);
    if (!LogicalType::TryGetMaxLogicalType(context, child_type, next_type,
                                           child_type)) {
      throw BinderException(*arg,
                            "Cannot concatenate lists of types %s[] and %s[] - "
                            "an explicit cast is required",
                            child_type.ToString(), next_type.ToString());
    }
  }
  if (all_null) {
    // all arguments are NULL
    SetArgumentType(bound_function, LogicalTypeId::SQLNULL);
    return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                                is_operator);
  }
  auto list_type = LogicalType::LIST(child_type);

  SetArgumentType(bound_function, list_type);
  return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                              is_operator);
}

bool IsBitStringLiteral(const Expression& literal) {
  return literal.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
         downCast<BoundConstantExpression>(literal).GetValue().DefaultTryCastAs(
           LogicalType::BIT);
}

std::unique_ptr<FunctionData> BindConcatFunctionInternal(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::vector<std::unique_ptr<Expression>>& arguments, bool is_operator) {
  bool list_concat = false;
  bool all_null = true;
  bool has_unknown = false;
  // blob and bit string concat is only supported for the concat operator -
  // regular concat converts to varchar
  auto bytes_type = LogicalTypeId::VARCHAR;
  bool joins_text = !is_operator;
  bool has_text_literal = false;
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      has_unknown = true;
      all_null = false;
      continue;
    }
    if (ExpressionBinder::GetExpressionReturnType(*arg).id() ==
        LogicalTypeId::STRING_LITERAL) {
      all_null = false;
      has_text_literal = has_text_literal || !IsBitStringLiteral(*arg);
      continue;
    }
    if (IsJoinedAsList(bound_function, arg->GetReturnType(), is_operator)) {
      list_concat = true;
    }
    const auto type = arg->GetReturnType().id();
    if (type == LogicalTypeId::SQLNULL) {
      continue;
    }
    all_null = false;
    if ((type == LogicalTypeId::BLOB || type == LogicalTypeId::BIT) &&
        (bytes_type == LogicalTypeId::VARCHAR || bytes_type == type)) {
      bytes_type = type;
    } else {
      joins_text = true;
    }
  }
  if (list_concat) {
    if (has_unknown) {
      throw ParameterNotResolvedException();
    }
    return BindListConcat(context, bound_function, arguments, is_operator);
  }
  if (is_operator) {
    bound_function.SetNullHandling(FunctionNullHandling::DEFAULT_NULL_HANDLING);
  }
  if (all_null) {
    if (is_operator) {
      SetArgumentType(bound_function, LogicalTypeId::SQLNULL);
      return std::make_unique<ConcatFunctionData>(
        bound_function.GetReturnType(), is_operator);
    }

    const auto& func_args = bound_function.GetArguments();
    if (!func_args.empty() && (func_args[0].id() == LogicalTypeId::LIST ||
                               func_args[0].id() == LogicalTypeId::ARRAY)) {
      SetArgumentType(bound_function, LogicalTypeId::SQLNULL);
      return std::make_unique<ConcatFunctionData>(
        bound_function.GetReturnType(), is_operator);
    }

    SetArgumentType(bound_function, LogicalTypeId::VARCHAR);
    return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                                is_operator);
  }
  if (joins_text || (bytes_type == LogicalTypeId::BIT && has_text_literal)) {
    bytes_type = LogicalTypeId::VARCHAR;
  }

  // we can now assume that the input is a string or castable to a string
  SetArgumentType(bound_function, bytes_type);
  return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                              is_operator);
}

std::unique_ptr<FunctionData> BindConcatFunction(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  return BindConcatFunctionInternal(context, bound_function, arguments, false);
}

std::unique_ptr<FunctionData> BindConcatOperator(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  return BindConcatFunctionInternal(context, bound_function, arguments, true);
}

std::unique_ptr<BaseStatistics> ListConcatStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto stats = child_stats[0].ToUnique();
  for (idx_t i = 1; i < child_stats.size(); i++) {
    stats->Merge(child_stats[i]);
  }
  return stats;
}

}  // namespace

ScalarFunction ListConcatFun::GetFunction() {
  // The arguments and return types are set in the binder function.
  auto fun =
    ScalarFunction({}, LogicalType::LIST(LogicalType::ANY), ConcatFunction,
                   BindConcatFunction, ListConcatStats);
  fun.GetSignature().AddArgs("args", LogicalType::LIST(LogicalType::ANY));
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

// the concat operator and concat function have different behavior regarding
// NULLs this is strange but seems consistent with postgresql and mysql (sqlite
// does not support the concat function, only the concat operator)

// the concat operator behaves as one would expect: any NULL value present
// results in a NULL i.e. NULL || 'hello' = NULL the concat function, however,
// treats NULL values as an empty string i.e. concat(NULL, 'hello') = 'hello'
ScalarFunction ConcatFun::GetFunction() {
  ScalarFunction concat = ScalarFunction("concat", {}, LogicalType::ANY,
                                         ConcatFunction, BindConcatFunction);
  concat.GetSignature().AddParameter("value", LogicalType::ANY);
  concat.GetSignature().AddArgs("args", LogicalType::ANY);
  concat.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return concat;
}

ScalarFunction ConcatOperatorFun::GetFunction() {
  ScalarFunction concat_op = ScalarFunction("||", {}, LogicalType::ANY,
                                            ConcatFunction, BindConcatOperator);
  concat_op.GetSignature()
    .AddParameter("arg1", LogicalType::ANY)
    .AddParameter("arg2", LogicalType::ANY)
    .AddArgs("args", LogicalType::ANY);
  concat_op.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return concat_op;
}

}  // namespace duckdb

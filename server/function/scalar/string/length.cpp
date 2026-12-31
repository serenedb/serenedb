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

#include "iresearch/types/bit.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {
namespace {

constexpr auto kSizeInCodepoints = [](const string_t& input) {
  return Length<string_t, int64_t>(input);
};
constexpr auto kSizeInGraphemes = [](const string_t& input) {
  return GraphemeCount<string_t, int64_t>(input);
};
constexpr auto kSizeInBytes = [](const string_t& input) {
  return UnsafeNumericCast<int64_t>(input.GetSize());
};
constexpr auto kSizeInBits = [](const string_t& input) {
  return UnsafeNumericCast<int64_t>(8 * input.GetSize());
};
constexpr auto kBitsOfBitString = [](const string_t& input) {
  return UnsafeNumericCast<int64_t>(Bit::BitLength(input));
};
constexpr auto kBytesOfBitString = [](const string_t& input) {
  return UnsafeNumericCast<int64_t>(Bit::OctetLength(input));
};

template<auto SIZE_OF>
void SizeFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::Execute<string_t, int64_t>(args.data[0], result, SIZE_OF);
}

template<typename RANGE>
std::unique_ptr<BaseStatistics> SizeStats(FunctionStatisticsInput& input,
                                          const std::optional<RANGE>& range,
                                          int64_t units) {
  auto result = NumericStats::CreateUnknown(input.expr.GetReturnType());
  if (range) {
    NumericStats::SetMin(
      result, Value::BIGINT(NumericCast<int64_t>(range->min) * units));
    NumericStats::SetMax(
      result, Value::BIGINT(NumericCast<int64_t>(range->max) * units));
  }
  result.CopyValidity(input.child_stats[0]);
  return result.ToUnique();
}

std::unique_ptr<BaseStatistics> CodepointsPropagateStats(
  ClientContext&, FunctionStatisticsInput& input) {
  const auto& child = input.child_stats[0];
  if (!StringStats::CanContainUnicode(child)) {
    input.expr.FunctionMutable().SetFunctionCallback(
      SizeFunction<kSizeInBytes>);
  }
  return SizeStats(input, StringStats::TryGetCodePointRange(child), 1);
}

std::unique_ptr<BaseStatistics> GraphemesPropagateStats(
  ClientContext&, FunctionStatisticsInput& input) {
  auto range = StringStats::TryGetCodePointRange(input.child_stats[0]);
  if (range) {
    range->min = std::min<idx_t>(range->min, 1);
  }
  return SizeStats(input, range, 1);
}

template<int64_t UNITS_PER_BYTE>
std::unique_ptr<BaseStatistics> BytesPropagateStats(
  ClientContext&, FunctionStatisticsInput& input) {
  return SizeStats(input, StringStats::TryGetLengthRange(input.child_stats[0]),
                   UNITS_PER_BYTE);
}

ScalarFunction MakeSizeFunction(Identifier parameter, const LogicalType& type,
                                scalar_function_t function,
                                function_statistics_t statistics = nullptr) {
  ScalarFunction result({}, LogicalType::BIGINT, std::move(function), nullptr,
                        statistics);
  result.GetSignature().AddParameter(std::move(parameter), type);
  return result;
}

//------------------------------------------------------------------
// ARRAY / LIST LENGTH
//------------------------------------------------------------------
void ListLengthFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  const auto& input = args.data[0];
  D_ASSERT(input.GetType().id() == LogicalTypeId::LIST);
  UnaryExecutor::Execute<list_entry_t, int64_t>(
    input, result, [](list_entry_t input) {
      return UnsafeNumericCast<int64_t>(input.length);
    });
}

void ArrayLengthFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  const auto& input = args.data[0];
  auto array_size = static_cast<int64_t>(ArrayType::GetSize(input.GetType()));
  auto validity_entries = input.Validity();

  if (!validity_entries.CanHaveNull()) {
    // for arrays the length is constant
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    ConstantVector::GetData<int64_t>(result)[0] = array_size;
    FlatVector::SetSize(result, args.size());
    return;
  }
  // we need to inherit the null values of the parent
  auto result_data = FlatVector::Writer<int64_t>(result, args.size());
  for (idx_t r = 0; r < args.size(); r++) {
    if (!validity_entries.IsValid(r)) {
      result_data.WriteNull();
    } else {
      result_data.WriteValue(array_size);
    }
  }
}

std::unique_ptr<FunctionData> ArrayOrListLengthBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments[0]->HasParameter() ||
      arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }

  const auto& arg_type = arguments[0]->GetReturnType().id();
  if (arg_type == LogicalTypeId::ARRAY) {
    bound_function.SetFunctionCallback(ArrayLengthFunction);
  } else if (arg_type == LogicalTypeId::LIST) {
    bound_function.SetFunctionCallback(ListLengthFunction);
  } else {
    // Unreachable
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("length can only be used on arrays or lists"));
  }
  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
  return nullptr;
}

//------------------------------------------------------------------
// ARRAY / LIST WITH DIMENSION
//------------------------------------------------------------------
void ListLengthBinaryFunction(DataChunk& args, ExpressionState&,
                              Vector& result) {
  auto& input = args.data[0];
  auto& dim_vec = args.data[1];
  auto count = args.size();

  UnifiedVectorFormat input_data, dim_data;
  input.ToUnifiedFormat(input_data);
  dim_vec.ToUnifiedFormat(dim_data);

  auto* result_data = FlatVector::GetDataMutable<int64_t>(result);
  auto& result_validity = FlatVector::ValidityMutable(result);

  for (idx_t i = 0; i < count; i++) {
    auto input_idx = input_data.sel->get_index(i);
    auto dim_idx = dim_data.sel->get_index(i);

    if (!input_data.validity.RowIsValid(input_idx) ||
        !dim_data.validity.RowIsValid(dim_idx)) {
      result_validity.SetInvalid(i);
      continue;
    }

    auto dim = UnifiedVectorFormat::GetData<int64_t>(dim_data)[dim_idx];
    if (dim <= 0) {
      result_validity.SetInvalid(i);
      continue;
    }

    // Walk down dim-1 levels of nesting to find the target list
    auto entry =
      UnifiedVectorFormat::GetData<list_entry_t>(input_data)[input_idx];
    Vector* current_vec = &input;
    bool valid = true;

    for (int64_t d = 1; d < dim; d++) {
      if (entry.length == 0) {
        valid = false;
        break;
      }
      // Descend into the first element of this list
      auto& child = ListVector::GetChildMutable(*current_vec);
      if (child.GetType().id() != LogicalTypeId::LIST ||
          child.GetType().IsNamed()) {
        valid = false;
        break;
      }
      UnifiedVectorFormat child_data;
      child.ToUnifiedFormat(child_data);
      auto child_idx = child_data.sel->get_index(entry.offset);
      if (!child_data.validity.RowIsValid(child_idx)) {
        valid = false;
        break;
      }
      entry = UnifiedVectorFormat::GetData<list_entry_t>(child_data)[child_idx];
      current_vec = &child;
    }

    if (!valid || entry.length == 0) {
      result_validity.SetInvalid(i);
      continue;
    }
    result_data[i] = UnsafeNumericCast<int64_t>(entry.length);
  }
}

std::unique_ptr<FunctionData> ArrayOrListLengthBinaryBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments[0]->HasParameter() ||
      arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  const auto list_type =
    ArrayType::ConvertDimensionsToList(arguments[0]->GetReturnType());
  if (list_type.id() == LogicalTypeId::LIST) {
    bound_function.GetArguments()[0] = list_type;
  }
  return nullptr;
}

}  // namespace

ScalarFunctionSet LengthFun::GetFunctions() {
  ScalarFunctionSet length("length");

  length.AddFunction(MakeSizeFunction("string", LogicalType::VARCHAR,
                                      SizeFunction<kSizeInCodepoints>,
                                      CodepointsPropagateStats));
  length.AddFunction(MakeSizeFunction("bit", LogicalType::BIT,
                                      SizeFunction<kBitsOfBitString>));

  ScalarFunction list_fun({}, LogicalType::BIGINT, nullptr,
                          ArrayOrListLengthBind);
  list_fun.GetSignature().AddParameter("list",
                                       LogicalType::LIST(LogicalType::ANY));
  length.AddFunction(list_fun);

  length.AddFunction(MakeSizeFunction("blob", LogicalType::BLOB,
                                      SizeFunction<kSizeInBytes>,
                                      BytesPropagateStats<1>));

  return (length);
}

ScalarFunctionSet LengthGraphemeFun::GetFunctions() {
  ScalarFunctionSet length_grapheme("length_grapheme");
  length_grapheme.AddFunction(MakeSizeFunction("string", LogicalType::VARCHAR,
                                               SizeFunction<kSizeInGraphemes>,
                                               GraphemesPropagateStats));
  return (length_grapheme);
}

ScalarFunctionSet ArrayLengthFun::GetFunctions() {
  ScalarFunctionSet array_length("array_length");

  ScalarFunction unary({}, LogicalType::BIGINT, nullptr, ArrayOrListLengthBind);
  unary.GetSignature().AddParameter("list",
                                    LogicalType::LIST(LogicalType::ANY));
  array_length.AddFunction(unary);

  ScalarFunction binary({}, LogicalType::BIGINT, ListLengthBinaryFunction,
                        ArrayOrListLengthBinaryBind);
  binary.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
    .AddParameter("dimension", LogicalType::BIGINT);
  array_length.AddFunction(binary);

  array_length.SetFallible();
  return (array_length);
}

ScalarFunction StrlenFun::GetFunction() {
  return MakeSizeFunction("string", LogicalType::VARCHAR,
                          SizeFunction<kSizeInBytes>, BytesPropagateStats<1>);
}

ScalarFunctionSet BitLengthFun::GetFunctions() {
  ScalarFunctionSet bit_length("bit_length");
  bit_length.AddFunction(MakeSizeFunction("string", LogicalType::VARCHAR,
                                          SizeFunction<kSizeInBits>,
                                          BytesPropagateStats<8>));
  bit_length.AddFunction(MakeSizeFunction("blob", LogicalType::BLOB,
                                          SizeFunction<kSizeInBits>,
                                          BytesPropagateStats<8>));
  bit_length.AddFunction(MakeSizeFunction("bit", LogicalType::BIT,
                                          SizeFunction<kBitsOfBitString>));
  return (bit_length);
}

ScalarFunctionSet OctetLengthFun::GetFunctions() {
  ScalarFunctionSet octet_length("octet_length");
  octet_length.AddFunction(MakeSizeFunction("string", LogicalType::VARCHAR,
                                            SizeFunction<kSizeInBytes>,
                                            BytesPropagateStats<1>));
  octet_length.AddFunction(MakeSizeFunction("blob", LogicalType::BLOB,
                                            SizeFunction<kSizeInBytes>,
                                            BytesPropagateStats<1>));
  octet_length.AddFunction(MakeSizeFunction("bitstring", LogicalType::BIT,
                                            SizeFunction<kBytesOfBitString>));
  return (octet_length);
}

}  // namespace duckdb

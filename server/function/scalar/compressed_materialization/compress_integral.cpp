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

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/function/scalar/compressed_materialization/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/function/set.hpp"

namespace duckdb {
namespace {

constexpr std::string_view kCompress = "__internal_compress_integral_";
constexpr std::string_view kDecompress = "__internal_decompress_integral_";

using WideTypes = PhysicalTypeAxis<int16_t, int32_t, int64_t, hugeint_t,
                                   uint16_t, uint32_t, uint64_t, uhugeint_t>;
using NarrowTypes = PhysicalTypeAxis<uint8_t, uint16_t, uint32_t, uint64_t>;

template<typename WIDE, typename NARROW>
void IntegralCompressFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  D_ASSERT(args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR);
  const auto min_val = ConstantVector::GetData<WIDE>(args.data[1])[0];
  UnaryExecutor::Execute<WIDE, NARROW>(
    args.data[0], result,
    [&](const WIDE& input) {
      D_ASSERT(min_val <= input);
      if constexpr (sizeof(WIDE) > sizeof(uint64_t)) {
        return UnsafeNumericCast<NARROW>((input - min_val).lower);
      } else {
        return UnsafeNumericCast<NARROW>(input - min_val);
      }
    },
    CMUtils::COMPRESS_ERRORS);
}

template<typename WIDE, typename NARROW>
void IntegralDecompressFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  D_ASSERT(args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR);
  D_ASSERT(args.data[1].GetType() == result.GetType());
  const auto min_val = ConstantVector::GetData<WIDE>(args.data[1])[0];
  UnaryExecutor::Execute<NARROW, WIDE>(
    args.data[0], result,
    [&](const NARROW& input) -> WIDE {
      if constexpr (sizeof(WIDE) > sizeof(uint64_t)) {
        return min_val + WIDE(0, input);
      } else {
        return min_val + UnsafeNumericCast<WIDE>(input);
      }
    },
    FunctionErrors::CANNOT_ERROR);
}

template<typename F>
scalar_function_t ResolveWidths(const LogicalType& wide,
                                const LogicalType& narrow, F&& function) {
  return irs::Resolve<WideTypes>(wide.InternalType(), [&]<typename WIDE> {
    return irs::Resolve<NarrowTypes>(
      narrow.InternalType(), [&]<typename NARROW> -> scalar_function_t {
        if constexpr (sizeof(NARROW) < sizeof(WIDE)) {
          return function.template operator()<WIDE, NARROW>();
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG(wide.ToString(), " is not wider than ",
                                  narrow.ToString()));
        }
      });
  });
}

ScalarFunctionSet GetIntegralCompressFunctionSet(
  const LogicalType& result_type) {
  ScalarFunctionSet set{Identifier(CMUtils::NameFor(kCompress, result_type))};
  for (const auto& input_type : LogicalType::Integral()) {
    if (GetTypeIdSize(result_type.InternalType()) <
        GetTypeIdSize(input_type.InternalType())) {
      set.AddFunction(
        CMIntegralCompressFun::GetFunction(input_type, result_type));
    }
  }
  return set;
}

ScalarFunctionSet GetIntegralDecompressFunctionSet(
  const LogicalType& result_type) {
  ScalarFunctionSet set{Identifier(CMUtils::NameFor(kDecompress, result_type))};
  for (const auto& input_type : CMUtils::IntegralTypes()) {
    if (GetTypeIdSize(result_type.InternalType()) >
        GetTypeIdSize(input_type.InternalType())) {
      set.AddFunction(
        CMIntegralDecompressFun::GetFunction(input_type, result_type));
    }
  }
  return set;
}

}  // namespace

ScalarFunction CMIntegralCompressFun::GetFunction(
  const LogicalType& input_type, const LogicalType& result_type) {
  auto result = CMUtils::Create(
    CMUtils::NameFor(kCompress, result_type), {input_type, input_type},
    result_type,
    ResolveWidths(input_type, result_type, []<typename WIDE, typename NARROW> {
      return IntegralCompressFunction<WIDE, NARROW>;
    }));
  result.SetErrorMode(CMUtils::COMPRESS_ERRORS);
  return result;
}

ScalarFunction CMIntegralDecompressFun::GetFunction(
  const LogicalType& input_type, const LogicalType& result_type) {
  return CMUtils::Create(
    CMUtils::NameFor(kDecompress, result_type), {input_type, result_type},
    result_type,
    ResolveWidths(result_type, input_type, []<typename WIDE, typename NARROW> {
      return IntegralDecompressFunction<WIDE, NARROW>;
    }));
}

ScalarFunctionSet InternalCompressIntegralUtinyintFun::GetFunctions() {
  return GetIntegralCompressFunctionSet(LogicalType::UTINYINT);
}

ScalarFunctionSet InternalCompressIntegralUsmallintFun::GetFunctions() {
  return GetIntegralCompressFunctionSet(LogicalType::USMALLINT);
}

ScalarFunctionSet InternalCompressIntegralUintegerFun::GetFunctions() {
  return GetIntegralCompressFunctionSet(LogicalType::UINTEGER);
}

ScalarFunctionSet InternalCompressIntegralUbigintFun::GetFunctions() {
  return GetIntegralCompressFunctionSet(LogicalType::UBIGINT);
}

ScalarFunctionSet InternalDecompressIntegralSmallintFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::SMALLINT);
}

ScalarFunctionSet InternalDecompressIntegralIntegerFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::INTEGER);
}

ScalarFunctionSet InternalDecompressIntegralBigintFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::BIGINT);
}

ScalarFunctionSet InternalDecompressIntegralHugeintFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::HUGEINT);
}

ScalarFunctionSet InternalDecompressIntegralUsmallintFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::USMALLINT);
}

ScalarFunctionSet InternalDecompressIntegralUintegerFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::UINTEGER);
}

ScalarFunctionSet InternalDecompressIntegralUbigintFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::UBIGINT);
}

ScalarFunctionSet InternalDecompressIntegralUhugeintFun::GetFunctions() {
  return GetIntegralDecompressFunctionSet(LogicalType::UHUGEINT);
}

}  // namespace duckdb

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

// Iceberg scalar functions: iceberg_bucket and iceberg_truncate
// These implement the Iceberg partition transform algorithms as callable SQL
// functions, matching the spec at:
// https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements

#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/iceberg/core/expression/iceberg_hash.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// iceberg_bucket(num_buckets, value) -> INTEGER
// Iceberg spec: bucket = (murmur3_hash(value) & 0x7FFFFFFF) % num_buckets
//===--------------------------------------------------------------------===//

static std::unique_ptr<FunctionData> IcebergBucketBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& context = input.GetClientContext();

  D_ASSERT(arguments.size() == 2);
  auto& num_buckets_expr = *arguments[0];
  Value num_buckets_val;
  if (num_buckets_expr.IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(
        input.GetClientContext(), num_buckets_expr, num_buckets_val)) {
    if (!num_buckets_val.IsNull() && num_buckets_val.GetValue<int32_t>() <= 0) {
      throw InvalidInputException(
        "iceberg_bucket: modulo must be a positive integer, got %d",
        num_buckets_val.GetValue<int32_t>());
    }
  }
  return nullptr;
}

static int32_t IcebergBucketOf(int32_t n, int32_t hash) {
  if (n <= 0) {
    throw InvalidInputException(
      "iceberg_bucket: modulo must be a positive integer, got %d", n);
  }
  return (hash & 0x7FFFFFFF) % n;
}

static void IcebergBucketInteger(DataChunk& input, ExpressionState& state,
                                 Vector& result) {
  BinaryExecutor::Execute<int32_t, int32_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, int32_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashInt32(val));
    });
}

static void IcebergBucketBigInt(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  BinaryExecutor::Execute<int32_t, int64_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, int64_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashInt64(val));
    });
}

static void IcebergBucketVarchar(DataChunk& input, ExpressionState& state,
                                 Vector& result) {
  BinaryExecutor::Execute<int32_t, string_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, string_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashString(val));
    });
}

static void IcebergBucketBlob(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  BinaryExecutor::Execute<int32_t, string_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, string_t val) -> int32_t {
      int32_t h = IcebergHash::Murmur3Hash32(
        reinterpret_cast<const uint8_t*>(val.GetData()), val.GetSize(), 0);
      return IcebergBucketOf(n, h);
    });
}

static void IcebergBucketDate(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  BinaryExecutor::Execute<int32_t, date_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, date_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashDate(val));
    });
}

static void IcebergBucketTimestamp(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  BinaryExecutor::Execute<int32_t, timestamp_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, timestamp_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashInt64(val.value));
    });
}

static void IcebergBucketTimestampTz(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  BinaryExecutor::Execute<int32_t, timestamp_tz_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, timestamp_tz_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashInt64(val.value));
    });
}

static void IcebergBucketTimestampNs(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  BinaryExecutor::Execute<int32_t, timestamp_ns_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, timestamp_ns_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashTimestampNs(val));
    });
}

static void IcebergBucketTimestampTzNs(DataChunk& input, ExpressionState& state,
                                       Vector& result) {
  BinaryExecutor::Execute<int32_t, timestamp_tz_ns_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, timestamp_tz_ns_t val) -> int32_t {
      return (IcebergHash::HashTimestampTzNs(val) & 0x7FFFFFFF) % n;
    });
}

static void IcebergBucketTime(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  BinaryExecutor::Execute<int32_t, dtime_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, dtime_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashTime(val));
    });
}

static void IcebergBucketUUID(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  BinaryExecutor::Execute<int32_t, hugeint_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, hugeint_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashUUID(val));
    });
}

static void IcebergBucketDecimalInt16(DataChunk& input, ExpressionState& state,
                                      Vector& result) {
  BinaryExecutor::Execute<int32_t, int16_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, int16_t val) -> int32_t {
      return IcebergBucketOf(
        n, IcebergHash::HashDecimalInt64(static_cast<int64_t>(val)));
    });
}

static void IcebergBucketDecimalInt32(DataChunk& input, ExpressionState& state,
                                      Vector& result) {
  BinaryExecutor::Execute<int32_t, int32_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, int32_t val) -> int32_t {
      return IcebergBucketOf(
        n, IcebergHash::HashDecimalInt64(static_cast<int64_t>(val)));
    });
}

static void IcebergBucketDecimalInt64(DataChunk& input, ExpressionState& state,
                                      Vector& result) {
  BinaryExecutor::Execute<int32_t, int64_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, int64_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashDecimalInt64(val));
    });
}

static void IcebergBucketDecimalHugeInt(DataChunk& input,
                                        ExpressionState& state,
                                        Vector& result) {
  BinaryExecutor::Execute<int32_t, hugeint_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t n, hugeint_t val) -> int32_t {
      return IcebergBucketOf(n, IcebergHash::HashDecimalHugeInt(val));
    });
}

static std::unique_ptr<FunctionData> IcebergBucketDecimalBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();

  D_ASSERT(arguments.size() == 2);
  auto& num_buckets_expr = *arguments[0];
  Value num_buckets_val;
  if (num_buckets_expr.IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(
        input.GetClientContext(), num_buckets_expr, num_buckets_val)) {
    if (!num_buckets_val.IsNull() && num_buckets_val.GetValue<int32_t>() <= 0) {
      throw InvalidInputException(
        "iceberg_bucket: modulo must be a positive integer, got %d",
        num_buckets_val.GetValue<int32_t>());
    }
  }
  auto& decimal_type = arguments[1]->GetReturnType();
  bound_function.GetArguments()[1] = decimal_type;
  switch (decimal_type.InternalType()) {
    case PhysicalType::INT16:
      bound_function.SetFunctionCallback(IcebergBucketDecimalInt16);
      break;
    case PhysicalType::INT32:
      bound_function.SetFunctionCallback(IcebergBucketDecimalInt32);
      break;
    case PhysicalType::INT64:
      bound_function.SetFunctionCallback(IcebergBucketDecimalInt64);
      break;
    default:  // INT128
      bound_function.SetFunctionCallback(IcebergBucketDecimalHugeInt);
      break;
  }
  return nullptr;
}

static ScalarFunctionSet BucketFunctions() {
  ScalarFunctionSet set("iceberg_bucket");
  // (num_buckets, value) -> INTEGER
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::INTEGER},
                                 LogicalType::INTEGER, IcebergBucketInteger,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BIGINT},
                                 LogicalType::INTEGER, IcebergBucketBigInt,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::VARCHAR},
                                 LogicalType::INTEGER, IcebergBucketVarchar,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BLOB},
                                 LogicalType::INTEGER, IcebergBucketBlob,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::DATE},
                                 LogicalType::INTEGER, IcebergBucketDate,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::TIMESTAMP},
                                 LogicalType::INTEGER, IcebergBucketTimestamp,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP_TZ}, LogicalType::INTEGER,
    IcebergBucketTimestampTz, IcebergBucketBind));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP_NS}, LogicalType::INTEGER,
    IcebergBucketTimestampNs, IcebergBucketBind));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP_TZ_NS}, LogicalType::INTEGER,
    IcebergBucketTimestampTzNs, IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::TIME},
                                 LogicalType::INTEGER, IcebergBucketTime,
                                 IcebergBucketBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::UUID},
                                 LogicalType::INTEGER, IcebergBucketUUID,
                                 IcebergBucketBind));
  {
    scalar_function_t null_fn;
    set.AddFunction(ScalarFunction(
      {LogicalType::INTEGER, LogicalType(LogicalTypeId::DECIMAL)},
      LogicalType::INTEGER, null_fn, IcebergBucketDecimalBind));
  }
  set.SetFallible();
  return set;
}

//===--------------------------------------------------------------------===//
// iceberg_truncate(width, value) -> same type as value
// Iceberg spec:
//   integers:  v - (((v % W) + W) % W)      (floor to nearest multiple of W)
//   strings:   first L code points
//   binary:    first L bytes
//===--------------------------------------------------------------------===//

static std::unique_ptr<FunctionData> IcebergTruncateBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& context = input.GetClientContext();

  D_ASSERT(arguments.size() == 2);
  auto& width_expr = *arguments[0];
  Value width_val;
  if (width_expr.IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(input.GetClientContext(),
                                              width_expr, width_val)) {
    if (!width_val.IsNull()) {
      IcebergHash::TruncateWidth(width_val.GetValue<int32_t>());
    }
  }
  return nullptr;
}

static void IcebergTruncateInteger(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  BinaryExecutor::Execute<int32_t, int32_t, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t W, int32_t v) -> int32_t {
      return IcebergHash::TruncateInteger(W, v);
    });
}

static void IcebergTruncateBigInt(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  BinaryExecutor::Execute<int32_t, int64_t, int64_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t W, int64_t v) -> int64_t {
      return IcebergHash::TruncateInteger(W, v);
    });
}

static void IcebergTruncateVarchar(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  BinaryExecutor::Execute<int32_t, string_t, string_t>(
    input.data[0], input.data[1], result, input.size(),
    [&result](int32_t L, string_t val) -> string_t {
      auto data = val.GetData();
      auto length = IcebergHash::TruncatedStringLength(
        data, val.GetSize(), static_cast<idx_t>(IcebergHash::TruncateWidth(L)));
      return StringVector::AddString(result, data, length);
    });
}

static void IcebergTruncateBlob(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  BinaryExecutor::Execute<int32_t, string_t, string_t>(
    input.data[0], input.data[1], result, input.size(),
    [&result](int32_t L, string_t val) -> string_t {
      auto size = val.GetSize();
      auto width = static_cast<idx_t>(IcebergHash::TruncateWidth(L));
      auto truncated = width < size ? width : size;
      return StringVector::AddStringOrBlob(result, val.GetData(), truncated);
    });
}

template<typename T>
static void IcebergTruncateDecimal(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  BinaryExecutor::Execute<int32_t, T, T>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t W, T v) -> T { return IcebergHash::TruncateDecimal(W, v); });
}

static std::unique_ptr<FunctionData> IcebergTruncateDecimalBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();

  D_ASSERT(arguments.size() == 2);
  auto& width_expr = *arguments[0];
  Value width_val;
  if (width_expr.IsFoldable() &&
      ExpressionExecutor::TryEvaluateFoldable(input.GetClientContext(),
                                              width_expr, width_val)) {
    if (!width_val.IsNull()) {
      IcebergHash::TruncateWidth(width_val.GetValue<int32_t>());
    }
  }
  auto& decimal_type = arguments[1]->GetReturnType();
  bound_function.GetArguments()[1] = decimal_type;
  bound_function.SetReturnType(decimal_type);
  switch (decimal_type.InternalType()) {
    case PhysicalType::INT16:
      bound_function.SetFunctionCallback(IcebergTruncateDecimal<int16_t>);
      break;
    case PhysicalType::INT32:
      bound_function.SetFunctionCallback(IcebergTruncateDecimal<int32_t>);
      break;
    case PhysicalType::INT64:
      bound_function.SetFunctionCallback(IcebergTruncateDecimal<int64_t>);
      break;
    default:  // INT128
      bound_function.SetFunctionCallback(IcebergTruncateDecimal<hugeint_t>);
      break;
  }
  return nullptr;
}

static ScalarFunctionSet TruncateFunctions() {
  ScalarFunctionSet set("iceberg_truncate");
  // (width, value) -> same type as value
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::INTEGER},
                                 LogicalType::INTEGER, IcebergTruncateInteger,
                                 IcebergTruncateBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BIGINT},
                                 LogicalType::BIGINT, IcebergTruncateBigInt,
                                 IcebergTruncateBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::VARCHAR},
                                 LogicalType::VARCHAR, IcebergTruncateVarchar,
                                 IcebergTruncateBind));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BLOB},
                                 LogicalType::BLOB, IcebergTruncateBlob,
                                 IcebergTruncateBind));
  {
    scalar_function_t null_fn;
    set.AddFunction(ScalarFunction(
      {LogicalType::INTEGER, LogicalType(LogicalTypeId::DECIMAL)},
      LogicalType(LogicalTypeId::DECIMAL), null_fn,
      IcebergTruncateDecimalBind));
  }
  set.SetFallible();
  return set;
}

void AddIcebergTransforms(BuiltinFunctions& loader) {
  loader.AddFunction(BucketFunctions());
  loader.AddFunction(TruncateFunctions());
}

}  // namespace duckdb

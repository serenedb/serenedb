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

// Iceberg scalar functions: iceberg_bucket and iceberg_truncate
// These implement the Iceberg partition transform algorithms as callable SQL
// functions, matching the spec at:
// https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements

#include "iresearch/types/hugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/remote/iceberg/expression/hash.hpp"
#include "server/remote/iceberg/function/functions.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// iceberg_bucket(num_buckets, value) -> INTEGER
// Iceberg spec: bucket = (murmur3_hash(value) & 0x7FFFFFFF) % num_buckets
//===--------------------------------------------------------------------===//

namespace {

[[noreturn]] IRS_NO_INLINE void ThrowInvalidBucketCount(int32_t num_buckets) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("iceberg_bucket: modulo must be a positive integer, got ",
            num_buckets));
}

template<typename T, auto Hash>
void IcebergBucket(DataChunk& input, ExpressionState& state, Vector& result) {
  BinaryExecutor::Execute<int32_t, T, int32_t>(
    input.data[0], input.data[1], result, input.size(),
    [](int32_t num_buckets, T value) -> int32_t {
      if (num_buckets <= 0) {
        ThrowInvalidBucketCount(num_buckets);
      }
      return (Hash(value) & 0x7FFFFFFF) % num_buckets;
    });
}

int32_t HashBlob(string_t value) {
  return IcebergHash::Murmur3Hash32(const_data_ptr_cast(value.GetData()),
                                    value.GetSize());
}

template<typename T>
int32_t HashMicros(T value) {
  return IcebergHash::HashInt64(value.value);
}

}  // namespace

static std::unique_ptr<FunctionData> IcebergBucketDecimalBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& decimal_type = input.GetArguments()[1]->GetReturnType();
  bound_function.GetArguments()[1] = decimal_type;
  switch (decimal_type.InternalType()) {
    case PhysicalType::INT16:
      bound_function.SetFunctionCallback(
        IcebergBucket<int16_t, IcebergHash::HashDecimalInt64>);
      break;
    case PhysicalType::INT32:
      bound_function.SetFunctionCallback(
        IcebergBucket<int32_t, IcebergHash::HashDecimalInt64>);
      break;
    case PhysicalType::INT64:
      bound_function.SetFunctionCallback(
        IcebergBucket<int64_t, IcebergHash::HashDecimalInt64>);
      break;
    default:  // INT128
      bound_function.SetFunctionCallback(
        IcebergBucket<hugeint_t, IcebergHash::HashDecimalHugeInt>);
      break;
  }
  return nullptr;
}

static ScalarFunctionSet BucketFunctions() {
  ScalarFunctionSet set("iceberg_bucket");
  // (num_buckets, value) -> INTEGER
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::INTEGER,
    IcebergBucket<int32_t, IcebergHash::HashInt32>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::BIGINT}, LogicalType::INTEGER,
    IcebergBucket<int64_t, IcebergHash::HashInt64>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::VARCHAR}, LogicalType::INTEGER,
    IcebergBucket<string_t, IcebergHash::HashString>));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BLOB},
                                 LogicalType::INTEGER,
                                 IcebergBucket<string_t, HashBlob>));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::DATE},
                                 LogicalType::INTEGER,
                                 IcebergBucket<date_t, IcebergHash::HashDate>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP}, LogicalType::INTEGER,
    IcebergBucket<timestamp_t, HashMicros<timestamp_t>>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP_TZ}, LogicalType::INTEGER,
    IcebergBucket<timestamp_tz_t, HashMicros<timestamp_tz_t>>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP_NS}, LogicalType::INTEGER,
    IcebergBucket<timestamp_ns_t, IcebergHash::HashTimestampNs>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIMESTAMP_TZ_NS}, LogicalType::INTEGER,
    IcebergBucket<timestamp_tz_ns_t, IcebergHash::HashTimestampTzNs>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::TIME}, LogicalType::INTEGER,
    IcebergBucket<dtime_t, IcebergHash::HashTime>));
  set.AddFunction(ScalarFunction(
    {LogicalType::INTEGER, LogicalType::UUID}, LogicalType::INTEGER,
    IcebergBucket<hugeint_t, IcebergHash::HashUUID>));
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
  auto& bound_function = input.GetBoundFunction();
  auto& decimal_type = input.GetArguments()[1]->GetReturnType();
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
                                 LogicalType::INTEGER, IcebergTruncateInteger));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BIGINT},
                                 LogicalType::BIGINT, IcebergTruncateBigInt));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::VARCHAR},
                                 LogicalType::VARCHAR, IcebergTruncateVarchar));
  set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::BLOB},
                                 LogicalType::BLOB, IcebergTruncateBlob));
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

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
#include <optional>
#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/random/functions.hpp"
#include "server/function/scalar/random/random_state.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/scalar_fast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

std::optional<uint32_t> VersionOf(hugeint_t uuid) {
  const bool standard = uuid.lower >> 62 == 0b10;
  return standard ? std::optional(static_cast<uint32_t>(
                      BaseUUID::UpperBits(uuid) >> 12 & 0xF))
                  : std::nullopt;
}

std::optional<timestamp_t> TimestampOf(hugeint_t uuid) {
  const auto bits = BaseUUID::UpperBits(uuid);
  switch (VersionOf(uuid).value_or(0)) {
    case 1: {
      constexpr int64_t gregorian_to_unix_epoch =
        141427 * Interval::MICROS_PER_DAY;
      const auto ticks =
        (bits & 0xFFF) << 48 | (bits >> 16 & 0xFFFF) << 32 | bits >> 32;
      return timestamp_t{static_cast<int64_t>(ticks / 10) -
                         gregorian_to_unix_epoch};
    }
    case 7:
      return timestamp_t{static_cast<int64_t>(bits >> 16) *
                         Interval::MICROS_PER_MSEC};
    default:
      return std::nullopt;
  }
}

void ExtractVersionFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::Execute<hugeint_t, uint32_t>(
    args.data[0], result, [](hugeint_t uuid) { return VersionOf(uuid); });
}

void ExtractTimestampFunction(DataChunk& args, ExpressionState&,
                              Vector& result) {
  UnaryExecutor::Execute<hugeint_t, timestamp_t>(
    args.data[0], result, [](hugeint_t uuid) { return TimestampOf(uuid); });
}

RandomEngine& RandomOf(ExpressionState& state) {
  return downCast<sdb::connector::RandomState>(
           *ExecuteFunctionState::GetFunctionState(state))
    .random;
}

constexpr auto kFillDoubles = [](RandomEngine& random, double* rows,
                                 idx_t count) {
  random.NextRandom(rows, count);
};

constexpr auto kFillUUIDv7 = [](RandomEngine& random, hugeint_t* rows,
                                idx_t count) {
  const auto millis = Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp());
  for (auto& row : std::span{rows, count}) {
    row = UUIDv7::GenerateRandomUUID(random, millis);
  }
};

template<typename T, auto FILL>
void FillFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  D_ASSERT(args.ColumnCount() == 0);
  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(result, args.size());
  FILL(RandomOf(state), FlatVector::GetDataMutable<T>(result), args.size());
}

template<typename T>
T RandomBetween(RandomEngine& engine, T min, T max) {
  if (min > max) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("lower bound must be less than or equal to upper bound"));
  }
  const auto range = static_cast<uint64_t>(max) - static_cast<uint64_t>(min);
  const auto mask = ~uint64_t{0} >> std::countl_zero(range | 1);
  uint64_t offset;
  do {
    offset = engine.NextRandomInteger64() & mask;
  } while (offset > range);
  return static_cast<T>(static_cast<uint64_t>(min) + offset);
}

template<typename T>
void RandomBetweenFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& engine = RandomOf(state);
  const auto mins = args.data[0].Values<T>();
  const auto maxs = args.data[1].Values<T>();
  auto rows = FlatVector::Writer<T>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    const auto min = mins[row];
    const auto max = maxs[row];
    if (min.IsValid() && max.IsValid()) {
      rows.WriteValue(RandomBetween(engine, min.GetValue(), max.GetValue()));
    } else {
      rows.WriteNull();
    }
  }
}

void GenerateShiftedUUIDv7Function(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto& engine = RandomOf(state);
  const auto& info = downCast<ICUDateFunc::BindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  const timestamp_tz_t now{Timestamp::GetCurrentTimestamp()};
  const auto moment =
    info.lut ? ICUScalarFast::Moment::Of(*info.lut, now.value) : std::nullopt;
  std::optional<TZCalendar> calendar;
  const auto shifts = args.data[0].Values<interval_t>();
  auto rows = FlatVector::Writer<hugeint_t>(result, args.size());
  std::optional<interval_exact_t> added;
  uint64_t millis = 0;
  for (idx_t row = 0; row < args.size(); row++) {
    const auto entry = shifts[row];
    if (!entry.IsValid()) {
      rows.WriteNull();
      continue;
    }
    const interval_exact_t shift{entry.GetValue()};
    if (!added || *added != shift) {
      timestamp_tz_t at;
      if (!moment || (!moment->TryAddWithinPeriod(shift, at.value) &&
                      !moment->TryAdd(*info.lut, shift, at.value))) {
        if (!calendar) {
          calendar.emplace(*info.calendar, info.cal_setting);
        }
        at = ICUDateFunc::Add(*calendar, now, shift);
      }
      millis = static_cast<uint64_t>(at.value) /
               static_cast<uint64_t>(Interval::MICROS_PER_MSEC);
      if (millis >= uint64_t{1} << 48) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
          ERR_MSG("timestamp out of range for UUID version 7"),
          ERR_DETAIL("UUID version 7 supports timestamps from 1970-01-01 to "
                     "approximately year 10889."));
      }
      added = shift;
    }
    rows.WriteValue(UUIDv7::GenerateRandomUUID(engine, millis));
  }
}

ScalarFunction VolatileFunction(std::vector<LogicalType> arguments,
                                const LogicalType& type,
                                scalar_function_t function) {
  ScalarFunction result(std::move(arguments), type, std::move(function),
                        nullptr, nullptr, sdb::connector::InitRandomState);
  result.SetStability(FunctionStability::VOLATILE);
  return result;
}

}  // namespace

ScalarFunctionSet RandomFun::GetFunctions() {
  ScalarFunctionSet set("random");
  set.AddFunction(VolatileFunction({}, LogicalType::DOUBLE,
                                   FillFunction<double, kFillDoubles>));
  for (const auto& [type, function] : {
         std::pair{LogicalType::INTEGER, RandomBetweenFunction<int32_t>},
         std::pair{LogicalType::BIGINT, RandomBetweenFunction<int64_t>},
       }) {
    auto between = VolatileFunction({}, type, function);
    between.GetSignature().AddParameter("min", type).AddParameter("max", type);
    between.SetFallible();
    set.AddFunction(std::move(between));
  }
  return set;
}

ScalarFunction UUIDFun::GetFunction() { return UUIDv4Fun::GetFunction(); }

ScalarFunction UUIDv4Fun::GetFunction() {
  return VolatileFunction(
    {}, LogicalType::UUID,
    FillFunction<hugeint_t, &UUIDv4::GenerateRandomUUIDs>);
}

ScalarFunctionSet UUIDv7Fun::GetFunctions() {
  ScalarFunctionSet set("uuidv7");
  set.AddFunction(VolatileFunction({}, LogicalType::UUID,
                                   FillFunction<hugeint_t, kFillUUIDv7>));
  auto shifted =
    VolatileFunction({}, LogicalType::UUID, GenerateShiftedUUIDv7Function);
  shifted.GetSignature().AddParameter("shift", LogicalType::INTERVAL);
  shifted.SetBindCallback(ICUDateFunc::Bind);
  shifted.SetFallible();
  set.AddFunction(std::move(shifted));
  return set;
}

ScalarFunction UUIDExtractVersionFun::GetFunction() {
  ScalarFunction function({}, LogicalType::UINTEGER, ExtractVersionFunction);
  function.GetSignature().AddParameter("uuid", LogicalType::UUID);
  return function;
}

ScalarFunction UUIDExtractTimestampFun::GetFunction() {
  ScalarFunction function({}, LogicalType::TIMESTAMP_TZ,
                          ExtractTimestampFunction);
  function.GetSignature().AddParameter("uuid", LogicalType::UUID);
  return function;
}

}  // namespace duckdb

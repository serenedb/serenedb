////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/timestamptz/bucket.hpp"

#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <numeric>
#include <optional>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/date/bucket_batch.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/timestamptz/constant_args.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/origin_day.hpp"
#include "server/function/scalar/timestamptz/time_bucket_fast.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/function/scalar/timestamptz/zoned_timestamp.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

struct ICUBucket : public ICUDateFunc {
  struct BucketSpec {
    enum class Kind : uint8_t {
      INSTANT,
      LOCAL_TIME,
      LOCAL_DAY,
      LOCAL_MONTH,
    };
    Kind kind = Kind::INSTANT;
    DatePartSpecifier part = DatePartSpecifier::HOUR;
    int64_t width = 1;
    int64_t anchor = 0;
    bool origin_days = false;

    int64_t OriginDay() const {
      return kind == Kind::LOCAL_MONTH ? DateTrunc::MonthIndexStartDays(anchor)
                                       : anchor;
    }
  };

  static constexpr std::string_view TIME_BUCKET_DAY = "time_bucket_day";
  static constexpr std::string_view TIME_BUCKET_MONTH = "time_bucket_month";
  static constexpr std::string_view LOCAL_PREFIX = "local_";

  static bool TryParseBucketPart(std::string_view name, BucketSpec& spec) {
    if (name == TIME_BUCKET_DAY || name == TIME_BUCKET_MONTH) {
      const auto part = name == TIME_BUCKET_DAY ? DatePartSpecifier::DAY
                                                : DatePartSpecifier::MONTH;
      TryGetBucketSpec(part, spec);
      spec.origin_days = true;
      return true;
    }
    const bool local = absl::ConsumePrefix(&name, LOCAL_PREFIX);
    if (!TryGetBucketSpec(GetDatePartSpecifier(name), spec)) {
      return false;
    }
    if (local && spec.kind == BucketSpec::Kind::INSTANT) {
      spec.kind = BucketSpec::Kind::LOCAL_TIME;
    }
    return true;
  }

  static bool TryCountLocally(const ZoneLUT& lut, BucketSpec& spec) {
    if (spec.kind != BucketSpec::Kind::INSTANT ||
        (lut.HasFixedOffset() && BucketFirstDay(lut, spec) == 0)) {
      return false;
    }
    spec.kind = BucketSpec::Kind::LOCAL_TIME;
    return true;
  }

  static bool TryGetBucketSpec(DatePartSpecifier part, BucketSpec& spec) {
    spec = BucketSpec();
    spec.part = part;
    DateTruncUnit unit;
    if (!DateTrunc::TryGetUnit(part, unit)) {
      return false;
    }
    switch (unit.unit) {
      case DateTruncUnit::Unit::MICROS:
        spec.kind = BucketSpec::Kind::INSTANT;
        break;
      case DateTruncUnit::Unit::DAYS:
        spec.kind = BucketSpec::Kind::LOCAL_DAY;
        break;
      case DateTruncUnit::Unit::MONTHS:
        spec.kind = BucketSpec::Kind::LOCAL_MONTH;
        break;
    }
    spec.width = unit.width;
    spec.anchor = unit.anchor;
    return true;
  }

  [[noreturn]] static void ThrowBucketRange() {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
      ERR_MSG("Time zone bucket outside the supported range: the statistics of "
              "the input may be corrupt (PRAGMA disable_optimizer to disable "
              "optimizations that rely on them)"));
  }

  [[gnu::always_inline]] static inline int64_t LocalMicros(const ZoneLUT& lut,
                                                           int64_t micros) {
    int64_t offset = 0;
    if (!lut.TryOffset(micros, offset)) {
      ThrowBucketRange();
    }
    return micros + offset;
  }

  [[gnu::always_inline]] static inline int64_t LocalDay(const ZoneLUT& lut,
                                                        int64_t micros) {
    return DateTrunc::FloorDiv(LocalMicros(lut, micros),
                               Interval::MICROS_PER_DAY);
  }

  [[gnu::always_inline]] static inline int64_t OriginDay(const ZoneLUT& lut,
                                                         int64_t micros) {
    int64_t day = 0;
    if (!ICUOriginDay::TryOriginDay(lut, micros, day)) {
      ThrowBucketRange();
    }
    return day;
  }

  struct InstantBucket : BucketNumberBatch {
    using BucketNumberBatch::operator();

    int64_t operator()(int64_t micros) const {
      return DateTrunc::FloorDiv(micros - anchor, width);
    }
  };

  template<typename FUNC>
  static void DispatchBucket(const ZoneLUT& lut, const BucketSpec& spec,
                             FUNC&& func) {
    const auto width = spec.width;
    const auto anchor = spec.anchor;
    switch (spec.kind) {
      case BucketSpec::Kind::INSTANT:
        func(InstantBucket{{width, anchor}});
        break;
      case BucketSpec::Kind::LOCAL_TIME:
        func([&](int64_t micros) {
          return DateTrunc::FloorDiv(LocalMicros(lut, micros) - anchor, width);
        });
        break;
      case BucketSpec::Kind::LOCAL_DAY:
        if (spec.origin_days) {
          func([&](int64_t micros) {
            return DateTrunc::FloorDiv(OriginDay(lut, micros) - anchor, width);
          });
        } else {
          func([&](int64_t micros) {
            return DateTrunc::FloorDiv(LocalDay(lut, micros) - anchor, width);
          });
        }
        break;
      default:
        if (spec.origin_days) {
          func([&](int64_t micros) {
            return DateTrunc::FloorDiv(
              DateTrunc::MonthIndex(OriginDay(lut, micros)) - anchor, width);
          });
        } else {
          func([&](int64_t micros) {
            return DateTrunc::FloorDiv(
              DateTrunc::MonthIndex(LocalDay(lut, micros)) - anchor, width);
          });
        }
        break;
    }
  }

  static int64_t BucketOf(const ZoneLUT& lut, const BucketSpec& spec,
                          int64_t micros) {
    int64_t result = 0;
    DispatchBucket(lut, spec, [&](auto bucket) { result = bucket(micros); });
    return result;
  }

  static int64_t BucketOf(const BucketSpec& spec, const LocalTimestamp& local) {
    int64_t value = local.date.days;
    if (spec.kind == BucketSpec::Kind::LOCAL_TIME) {
      value = value * Interval::MICROS_PER_DAY + local.time.value;
    } else if (spec.kind == BucketSpec::Kind::LOCAL_MONTH) {
      value = DateTrunc::MonthIndex(value);
    }
    return DateTrunc::FloorDiv(value - spec.anchor, spec.width);
  }

  static timestamp_tz_t UnbucketOf(const BindData& info, const BucketSpec& spec,
                                   int64_t bucket) {
    int64_t value = 0;
    if (!TryMultiplyOperator::Operation(bucket, spec.width, value) ||
        !TryAddOperator::Operation(value, spec.anchor, value)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Time zone bucket ", bucket, " of width ",
                              spec.width, " is out of range"));
    }
    int64_t day = 0;
    switch (spec.kind) {
      case BucketSpec::Kind::INSTANT:
        return timestamp_tz_t(value);
      case BucketSpec::Kind::LOCAL_TIME:
        if (!info.lut->TryFirstInstant(value, value)) {
          ThrowBucketRange();
        }
        return timestamp_tz_t(value);
      case BucketSpec::Kind::LOCAL_DAY:
        day = value;
        break;
      default:
        day = DateTrunc::MonthIndexStartDays(value);
        break;
    }
    timestamp_tz_t start;
    if (!ZonedTimestamp::TryDayStart(day, info.zone.get(), start)) {
      ThrowBucketRange();
    }
    if (spec.origin_days) {
      start.value += Interval::MICROS_PER_DAY / 2;
    }
    return start;
  }

  static int64_t BucketFirstDay(const ZoneLUT& lut, const BucketSpec& spec) {
    switch (spec.kind) {
      case BucketSpec::Kind::INSTANT:
        if (spec.part == DatePartSpecifier::HOUR) {
          return lut.HourBucketFirstDay();
        }
        if (spec.part == DatePartSpecifier::MINUTE) {
          return lut.MinuteBucketFirstDay();
        }
        return lut.HasFixedOffset() &&
                   lut.FixedOffset() % Interval::MICROS_PER_SEC != 0
                 ? DateTruncTable::DAY_COUNT
                 : 0;
      default:
        return lut.DayBucketFirstDay();
    }
  }

  static int64_t ConstantArgument(Vector& arg, const char* what) {
    int64_t value = 0;
    if (!ICUConstantArgs::TryGet(arg, value)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Time zone bucket functions need a constant ", what));
    }
    return value;
  }

  static BucketSpec GetBucketSpec(DataChunk& args) {
    std::string_view part_name;
    if (!ICUConstantArgs::TryGetView(args.data[0], part_name)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Time zone bucket functions need a constant part"));
    }
    BucketSpec spec;
    if (!TryParseBucketPart(part_name, spec)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Time zone bucket functions do not support this part"));
    }
    if (args.ColumnCount() == 4) {
      spec.width = ConstantArgument(args.data[2], "width");
      spec.anchor = ConstantArgument(args.data[3], "anchor");
      if (spec.width <= 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Time zone bucket width must be positive"));
      }
    }
    return spec;
  }

  static optional_ptr<BindData> ZonedBindData(
    const BoundFunctionExpression& expr, idx_t input_index, idx_t min_children,
    idx_t max_children) {
    auto& children = expr.GetChildren();
    if (children.size() < min_children || children.size() > max_children ||
        children[input_index]->GetReturnType().id() !=
          LogicalTypeId::TIMESTAMP_TZ ||
        !expr.BindInfo()) {
      return nullptr;
    }
    auto& info = downCast<BindData>(*expr.BindInfo());
    if (!info.lut || !info.lut->IsValid()) {
      return nullptr;
    }
    return &info;
  }

  static const BindData& GetBucketBindData(ExpressionState& state) {
    auto& info = downCast<BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());
    if (!info.lut || !info.lut->IsValid()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Time zone bucket functions need a Gregorian calendar"));
    }
    return info;
  }

  static void BucketFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    const auto& info = GetBucketBindData(state);
    const auto spec = GetBucketSpec(args);
    const auto& lut = *info.lut;
    DispatchBucket(lut, spec, [&](auto bucket) {
      UnaryExecutor::Execute<timestamp_tz_t, int64_t>(
        args.data[1], result, args.size(),
        absl::Overload{
          bucket, [&](timestamp_tz_t input) { return bucket(input.value); }});
    });
  }

  static void UnbucketFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
    const auto& info = GetBucketBindData(state);
    const auto spec = GetBucketSpec(args);
    UnaryExecutor::Execute<int64_t, timestamp_tz_t>(
      args.data[1], result, args.size(),
      [&](int64_t bucket) { return UnbucketOf(info, spec, bucket); });
  }

  static ScalarFunctionSet BucketFunctions(const char* name,
                                           const LogicalType& input,
                                           const LogicalType& output,
                                           scalar_function_t function) {
    ScalarFunctionSet set(name);
    set.AddFunction(ScalarFunction(
      Identifier(name), {LogicalType::VARCHAR, input}, output, function, Bind));
    set.AddFunction(ScalarFunction(
      Identifier(name),
      {LogicalType::VARCHAR, input, LogicalType::BIGINT, LogicalType::BIGINT},
      output, function, Bind));
    set.SetFallible();
    return set;
  }

  static ScalarFunctionSet GetBucketFunctions() {
    return BucketFunctions("__internal_icu_date_trunc_bucket",
                           LogicalType::TIMESTAMP_TZ, LogicalType::BIGINT,
                           BucketFunction);
  }

  static ScalarFunctionSet GetUnbucketFunctions() {
    return BucketFunctions("__internal_icu_date_trunc_unbucket",
                           LogicalType::BIGINT, LogicalType::TIMESTAMP_TZ,
                           UnbucketFunction);
  }

  static ScalarFunction GetBucketFunction(bool bounded = false) {
    return *GetBucketFunctions().functions[bounded ? 1 : 0];
  }

  static ScalarFunction GetUnbucketFunction(bool bounded = false) {
    return *GetUnbucketFunctions().functions[bounded ? 1 : 0];
  }

  class Rewrite : public BucketRewrite {
   public:
    Rewrite(BucketSpec spec_p, const BindData& info_p, Value part_p)
      : asked(spec_p),
        spec(spec_p),
        info(std::make_unique<BindData>(info_p)),
        part(std::move(part_p)) {}

    idx_t InputIndex() const override { return 1; }
    BucketGrid Grid() const override {
      BucketGrid grid;
      grid.family = BucketGrid::Family::ZONED;
      grid.variant = static_cast<uint8_t>(spec.kind);
      grid.width = spec.width;
      grid.anchor = spec.anchor;
      grid.origin_days = spec.origin_days;
      grid.fixed_offset = info->lut && info->lut->HasFixedOffset();
      grid.identity = info->tz_setting;
      return grid;
    }
    bool Contains(const BucketGrid& finer) const override {
      if (finer.family != BucketGrid::Family::ZONED ||
          spec.origin_days != finer.origin_days ||
          info->tz_setting != finer.identity) {
        return false;
      }
      const auto fine_kind = static_cast<BucketSpec::Kind>(finer.variant);
      switch (spec.kind) {
        case BucketSpec::Kind::INSTANT:
        case BucketSpec::Kind::LOCAL_TIME:
          return fine_kind <= spec.kind && Grid().Nests(finer);
        case BucketSpec::Kind::LOCAL_DAY:
          if (fine_kind == BucketSpec::Kind::LOCAL_DAY) {
            return Grid().Nests(finer);
          }
          return fine_kind < BucketSpec::Kind::LOCAL_DAY;
        default:
          if (fine_kind == BucketSpec::Kind::LOCAL_MONTH) {
            return Grid().Nests(finer);
          }
          return fine_kind < BucketSpec::Kind::LOCAL_DAY || finer.width == 1;
      }
    }
    int64_t GranularityMicros() const override {
      if (spec.kind >= BucketSpec::Kind::LOCAL_DAY) {
        return Interval::MICROS_PER_DAY;
      }
      return std::gcd(spec.width, spec.anchor);
    }
    std::unique_ptr<BucketRewrite> TryLocalTime() const override {
      auto local = spec;
      if (!TryCountLocally(*info->lut, local)) {
        return nullptr;
      }
      return std::make_unique<Rewrite>(local, *info, Value(PartName(local)));
    }
    std::unique_ptr<BucketRewrite> TryTimeOfDay(
      ClientContext& context, Expression& input) const override {
      Value session_zone;
      if (!sdb::ConnectionContext::Get(context).TryGetCurrentSetting(
            "TimeZone", session_zone) ||
          session_zone.IsNull() ||
          session_zone.ToString() != info->tz_setting || !info->lut) {
        return nullptr;
      }
      if (spec.kind != BucketSpec::Kind::INSTANT ||
          BucketFirstDay(*info->lut, spec) != 0 ||
          !TimeOfDayGrid(spec.width, spec.anchor)) {
        return nullptr;
      }
      return ZonedTimeOfDay(context, *info, spec.width, Value(), &input);
    }
    void RequireYearSpanBelow(int64_t years) { max_year_span = years; }
    bool TryBucketRange(const BaseStatistics& stats, int64_t& min_bucket,
                        int64_t& max_bucket) override {
      int64_t min_micros = 0;
      int64_t max_micros = 0;
      bool zoned = false;
      if (!TryGetMicrosRange(stats, min_micros, max_micros, zoned)) {
        return false;
      }
      if (!zoned && (!TrySubtractOperator::Operation(
                       min_micros, Interval::MICROS_PER_DAY, min_micros) ||
                     !TryAddOperator::Operation(
                       max_micros, Interval::MICROS_PER_DAY, max_micros))) {
        return false;
      }
      const timestamp_tz_t min(min_micros);
      const timestamp_tz_t max(max_micros);
      if (max_year_span &&
          DateTrunc::ToYearDay(DateTrunc::ToDays(timestamp_t(max.value))).year -
              DateTrunc::ToYearDay(DateTrunc::ToDays(timestamp_t(min.value)))
                .year >=
            max_year_span - 1) {
        return false;
      }
      spec = asked;
      const auto& lut = *info->lut;
      const auto first_day = std::max<int64_t>(BucketFirstDay(lut, spec), 1);
      const auto min_day =
        DateTrunc::FloorDiv(min.value, Interval::MICROS_PER_DAY) -
        DateTruncTable::FIRST_DAY;
      const auto max_day =
        DateTrunc::FloorDiv(max.value, Interval::MICROS_PER_DAY) -
        DateTruncTable::FIRST_DAY;
      if (min_day < first_day || max_day + 1 >= DateTruncTable::DAY_COUNT) {
        return false;
      }
      if (spec.origin_days &&
          !lut.OriginDaysSupported(spec.OriginDay(),
                                   min_day + DateTruncTable::FIRST_DAY - 1,
                                   max_day + DateTruncTable::FIRST_DAY + 1)) {
        return false;
      }
      if (spec.kind == BucketSpec::Kind::LOCAL_TIME) {
        const auto offsets =
          lut.Offsets(min.value - Interval::MICROS_PER_DAY, max.value);
        if (offsets.min == offsets.max) {
          spec.kind = BucketSpec::Kind::INSTANT;
          spec.anchor -= offsets.min;
        }
        part = Value(PartName(spec));
      }
      if (spec.kind == BucketSpec::Kind::INSTANT || spec.origin_days) {
        min_bucket = BucketOf(lut, spec, min.value);
        max_bucket = BucketOf(lut, spec, max.value);
        return true;
      }
      const LocalRange range(min.value, max.value, info->zone.get());
      min_bucket = BucketOf(spec, range.min);
      max_bucket = BucketOf(spec, range.max);
      return true;
    }
    std::unique_ptr<Expression> Bucket(
      std::unique_ptr<Expression> input) const override {
      return MakeCall(GetBucketFunction(HasExplicitBounds()), std::move(input));
    }
    std::unique_ptr<Expression> Unbucket(
      std::unique_ptr<Expression> bucket) const override {
      return MakeCall(GetUnbucketFunction(HasExplicitBounds()),
                      std::move(bucket));
    }

   protected:
    bool HasExplicitBounds() const {
      BucketSpec base;
      return !TryGetBucketSpec(spec.part, base) || base.width != spec.width ||
             base.anchor != spec.anchor;
    }

    std::unique_ptr<Expression> MakeCall(
      const ScalarFunction& function, std::unique_ptr<Expression> input) const {
      std::vector<std::unique_ptr<Expression>> arguments;
      arguments.push_back(std::make_unique<BoundConstantExpression>(part));
      arguments.push_back(std::move(input));
      if (HasExplicitBounds()) {
        arguments.push_back(
          std::make_unique<BoundConstantExpression>(Value::BIGINT(spec.width)));
        arguments.push_back(std::make_unique<BoundConstantExpression>(
          Value::BIGINT(spec.anchor)));
      }
      return MakeBucketCall(function, std::move(arguments),
                            std::make_unique<BindData>(*info));
    }

    const BucketSpec asked;
    BucketSpec spec;
    std::unique_ptr<BindData> info;
    Value part;
    int64_t max_year_span = 0;
  };

  class DateCastRewrite : public Rewrite {
   public:
    DateCastRewrite(ClientContext& context_p, BucketSpec spec_p,
                    const BindData& info_p)
      : Rewrite(spec_p, info_p, Value("day")), context(context_p) {}

    idx_t InputIndex() const override { return 0; }
    std::unique_ptr<Expression> Unbucket(
      std::unique_ptr<Expression> bucket) const override {
      return BoundCastExpression::AddCastToType(
        context, Rewrite::Unbucket(std::move(bucket)), LogicalType::DATE);
    }

   private:
    ClientContext& context;
  };

  static void CyclicFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    GetBucketBindData(state);
    std::string_view part;
    if (!ICUConstantArgs::TryGetView(args.data[0], part)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Time zone cyclic buckets need a constant part"));
    }
    const bool month = part == "month";
    if (!month && part != "dow") {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Time zone cyclic buckets support month and dow"));
    }
    ZonedDatePart::Function(month
                              ? DatePartSpecifier::MONTH
                              : DatePartSpecifier::DOW)(args, state, result);
  }

  static void TimeOfDayFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
    const auto& info = GetBucketBindData(state);
    const auto width = ConstantArgument(args.data[1], "width");
    if (width <= 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Time of day bucket width must be positive"));
    }
    UnaryExecutor::Execute<timestamp_tz_t, int64_t>(
      args.data[0], result, args.size(),
      [width,
       zone = info.zone.get()](timestamp_tz_t input) -> std::optional<int64_t> {
        if (!input.IsFinite()) {
          return std::nullopt;
        }
        return ZonedTimestamp(input, zone).time.value / width;
      });
  }

  static ScalarFunction GetTimeOfDayFunction() {
    ScalarFunction function(Identifier("__internal_icu_time_of_day_bucket"),
                            {LogicalType::TIMESTAMP_TZ, LogicalType::BIGINT},
                            LogicalType::BIGINT, TimeOfDayFunction, Bind);
    function.SetFallible();
    return function;
  }

  static std::unique_ptr<BucketRewrite> ZonedTimeOfDay(
    ClientContext& context, const BindData& info, int64_t width,
    const Value& format, optional_ptr<Expression> input) {
    return TimeOfDayRewrite(context, GetTimeOfDayFunction(),
                            std::make_unique<BindData>(info), 0, width, format,
                            input);
  }

  static ScalarFunction GetCyclicFunction() {
    ScalarFunction function(Identifier("__internal_icu_cyclic_bucket"),
                            {LogicalType::VARCHAR, LogicalType::TIMESTAMP_TZ},
                            LogicalType::BIGINT, CyclicFunction, Bind);
    function.SetFallible();
    return function;
  }

  class CyclicRewrite : public CyclicBucketRewrite {
   public:
    CyclicRewrite(const BindData& info_p, std::string_view part_p,
                  ScalarFunction unbucket, int64_t lo, int64_t hi)
      : CyclicBucketRewrite(std::move(unbucket), lo, hi),
        info(std::make_unique<BindData>(info_p)),
        part(part_p) {}

    std::unique_ptr<Expression> Bucket(
      std::unique_ptr<Expression> input) const override {
      std::vector<std::unique_ptr<Expression>> arguments;
      arguments.push_back(
        std::make_unique<BoundConstantExpression>(Value(part)));
      arguments.push_back(std::move(input));
      return MakeBucketCall(GetCyclicFunction(), std::move(arguments),
                            std::make_unique<BindData>(*info));
    }

   private:
    std::unique_ptr<BindData> info;
    std::string part;
  };

  static std::unique_ptr<BucketRewrite> NameRewrite(
    const BoundFunctionExpression& expr, std::string_view part,
    ScalarFunction unbucket, int64_t lo, int64_t hi) {
    auto info = ZonedBindData(expr, 0, 1, 1);
    if (!info) {
      return nullptr;
    }
    return std::make_unique<CyclicRewrite>(*info, part, std::move(unbucket), lo,
                                           hi);
  }

  static std::string PartName(const BucketSpec& spec) {
    if (spec.origin_days) {
      return std::string(spec.kind == BucketSpec::Kind::LOCAL_MONTH
                           ? TIME_BUCKET_MONTH
                           : TIME_BUCKET_DAY);
    }
    return absl::StrCat(
      spec.kind == BucketSpec::Kind::LOCAL_TIME ? LOCAL_PREFIX : "",
      DateTruncPartName(spec.part));
  }

  static std::unique_ptr<BucketRewrite> StrfTimeRewrite(
    ClientContext& context, const BoundFunctionExpression& expr) {
    auto& children = expr.GetChildren();
    auto info = ZonedBindData(expr, 0, 2, 2);
    if (!info ||
        children[1]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }
    const auto& format_value =
      downCast<BoundConstantExpression>(*children[1]).GetValue();
    if (format_value.IsNull() ||
        format_value.type().id() != LogicalTypeId::VARCHAR) {
      return nullptr;
    }
    DatePartSpecifier part;
    BucketSpec spec;
    bool two_digit_year = false;
    if (!TryGetStrfTimeGranularity(StringValue::Get(format_value), false, part,
                                   two_digit_year) ||
        !TryGetBucketSpec(part, spec)) {
      int64_t width = 0;
      if (!TryGetTimeOfDayWidth(StringValue::Get(format_value), width)) {
        return nullptr;
      }
      return ZonedTimeOfDay(context, *info, width, format_value, nullptr);
    }
    TryCountLocally(*info->lut, spec);
    auto inner = std::make_unique<Rewrite>(spec, *info, Value(PartName(spec)));
    if (two_digit_year) {
      inner->RequireYearSpanBelow(100);
    }
    return std::make_unique<FunctionBucketRewrite>(std::move(inner), expr, 0);
  }

  static std::unique_ptr<BucketRewrite> LastDayRewrite(
    const BoundFunctionExpression& expr) {
    auto info = ZonedBindData(expr, 0, 1, 1);
    if (!info) {
      return nullptr;
    }
    BucketSpec spec;
    TryGetBucketSpec(DatePartSpecifier::MONTH, spec);
    auto inner = std::make_unique<Rewrite>(spec, *info, Value("month"));
    return std::make_unique<FunctionBucketRewrite>(std::move(inner), expr, 0);
  }

  static std::unique_ptr<BucketRewrite> DateTruncRewrite(
    ClientContext& context, const BoundFunctionExpression& expr) {
    auto& children = expr.GetChildren();
    auto info = ZonedBindData(expr, 1, 2, 2);
    if (!info ||
        children[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
      return nullptr;
    }
    const auto& part =
      downCast<BoundConstantExpression>(*children[0]).GetValue();
    DatePartSpecifier specifier;
    BucketSpec spec;
    if (part.IsNull() ||
        !TryGetDatePartSpecifier(StringValue::Get(part), specifier) ||
        !TryGetBucketSpec(specifier, spec)) {
      return nullptr;
    }
    return std::make_unique<Rewrite>(spec, *info, part);
  }

  static std::unique_ptr<BucketRewrite> DateCastRewriteCallback(
    ClientContext& context, const BoundFunctionExpression& cast) {
    if (BoundCastExpression::Child(cast).GetReturnType().id() !=
          LogicalTypeId::TIMESTAMP_TZ ||
        cast.GetReturnType().id() != LogicalTypeId::DATE) {
      return nullptr;
    }
    auto cast_data = BoundCastExpression::GetBoundCast(cast).GetCastData();
    if (!cast_data) {
      return nullptr;
    }
    auto& info = downCast<BindData>(*downCast<CastData>(*cast_data).info);
    if (!info.lut || !info.lut->IsValid()) {
      return nullptr;
    }
    BucketSpec spec;
    TryGetBucketSpec(DatePartSpecifier::DAY, spec);
    return std::make_unique<DateCastRewrite>(context, spec, info);
  }

  static std::unique_ptr<BucketRewrite> TimeBucketRewrite(
    ClientContext& context, const BoundFunctionExpression& expr) {
    auto& children = expr.GetChildren();
    if (children.size() < 2 || children.size() > 4 ||
        children[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
        children[1]->GetReturnType().id() != LogicalTypeId::TIMESTAMP_TZ) {
      return nullptr;
    }
    const auto& width_value =
      downCast<BoundConstantExpression>(*children[0]).GetValue();
    if (width_value.IsNull() ||
        width_value.type().id() != LogicalTypeId::INTERVAL) {
      return nullptr;
    }
    const auto width = width_value.GetValue<interval_t>();
    DateBucketSpec spec;
    switch (ICUTimeBucketFast::Classify(width)) {
      case ICUTimeBucketFast::Kind::MICROS:
        spec.width = width.micros;
        spec.anchor = ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_1;
        break;
      case ICUTimeBucketFast::Kind::DAYS:
        spec.width = int64_t(width.days) * Interval::MICROS_PER_DAY;
        spec.anchor = ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_1;
        break;
      case ICUTimeBucketFast::Kind::MONTHS:
        spec.calendar = true;
        spec.width = width.months;
        spec.anchor = DateTrunc::MonthIndex(
          timestamp_t(ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_2));
        break;
      default:
        return nullptr;
    }
    if (children.size() == 3) {
      if (children[2]->GetExpressionClass() !=
          ExpressionClass::BOUND_CONSTANT) {
        return nullptr;
      }
      const auto& third =
        downCast<BoundConstantExpression>(*children[2]).GetValue();
      if (third.IsNull()) {
        return nullptr;
      }
      switch (third.type().id()) {
        case LogicalTypeId::INTERVAL: {
          const auto offset = third.GetValue<interval_t>();
          if (spec.calendar || offset.months != 0) {
            return nullptr;
          }
          spec.anchor += Interval::GetMicro(offset);
          break;
        }
        case LogicalTypeId::TIMESTAMP_TZ: {
          const auto origin = third.GetValue<timestamp_tz_t>();
          if (!origin.IsFinite() || !ICUTimeBucketFast::InRange(origin.value)) {
            return nullptr;
          }
          spec.anchor = spec.calendar
                          ? DateTrunc::MonthIndex(timestamp_t(origin.value))
                          : origin.value;
          break;
        }
        case LogicalTypeId::VARCHAR:
          return ZonedTimeBucketRewrite(context, expr, width,
                                        StringValue::Get(third),
                                        timestamp_tz_t(0), false);
        default:
          return nullptr;
      }
    }
    if (children.size() == 4) {
      if (children[2]->GetExpressionClass() !=
            ExpressionClass::BOUND_CONSTANT ||
          children[3]->GetExpressionClass() !=
            ExpressionClass::BOUND_CONSTANT) {
        return nullptr;
      }
      const auto& zone =
        downCast<BoundConstantExpression>(*children[2]).GetValue();
      const auto& origin_value =
        downCast<BoundConstantExpression>(*children[3]).GetValue();
      if (zone.IsNull() || origin_value.IsNull() ||
          zone.type().id() != LogicalTypeId::VARCHAR ||
          origin_value.type().id() != LogicalTypeId::TIMESTAMP_TZ) {
        return nullptr;
      }
      const auto origin = origin_value.GetValue<timestamp_tz_t>();
      if (!origin.IsFinite() || !ICUTimeBucketFast::InRange(origin.value)) {
        return nullptr;
      }
      return ZonedTimeBucketRewrite(context, expr, width,
                                    StringValue::Get(zone), origin, true);
    }
    return std::make_unique<DateBucketRewrite>(context, spec, 1,
                                               LogicalType::TIMESTAMP_TZ,
                                               LogicalType::TIMESTAMP_TZ, true);
  }

  static std::unique_ptr<BucketRewrite> ZonedTimeBucketRewrite(
    ClientContext& context, const BoundFunctionExpression& expr,
    interval_t width, std::string tz, timestamp_tz_t origin, bool has_origin) {
    std::string error;
    if (!ICUHelpers::GetTimeZone(tz, &error) || !expr.BindInfo()) {
      return nullptr;
    }
    const BindData zoned(tz, downCast<BindData>(*expr.BindInfo()).cal_setting);
    if (!zoned.lut || !zoned.lut->IsValid()) {
      return nullptr;
    }
    int64_t origin_day = 0;
    if (has_origin &&
        !ICUOriginDay::TryOriginDay(*zoned.lut, origin.value, origin_day)) {
      return nullptr;
    }
    const bool origin_at_midnight = [&] {
      int64_t start = 0;
      return zoned.lut->TryDayStart(origin_day, start) && start == origin.value;
    }();
    BucketSpec spec;
    switch (ICUTimeBucketFast::Classify(width)) {
      case ICUTimeBucketFast::Kind::MICROS: {
        const auto anchor =
          has_origin
            ? origin
            : FromNaive(
                zoned.calendar.get(),
                timestamp_t(ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_1));
        DateBucketSpec fixed;
        fixed.width = width.micros;
        fixed.anchor = anchor.value;
        return std::make_unique<DateBucketRewrite>(
          context, fixed, 1, LogicalType::TIMESTAMP_TZ,
          LogicalType::TIMESTAMP_TZ, true);
      }
      case ICUTimeBucketFast::Kind::DAYS:
        if (has_origin && !origin_at_midnight) {
          return nullptr;
        }
        TryParseBucketPart(TIME_BUCKET_DAY, spec);
        spec.width = width.days;
        spec.anchor = has_origin ? origin_day
                                 : ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_1 /
                                     Interval::MICROS_PER_DAY;
        break;
      case ICUTimeBucketFast::Kind::MONTHS:
        if (has_origin &&
            (!origin_at_midnight ||
             origin_day != DateTrunc::MonthIndexStartDays(
                             DateTrunc::MonthIndex(origin_day)))) {
          return nullptr;
        }
        TryParseBucketPart(TIME_BUCKET_MONTH, spec);
        spec.width = width.months;
        spec.anchor = has_origin
                        ? DateTrunc::MonthIndex(origin_day)
                        : DateTrunc::MonthIndex(timestamp_t(
                            ICUTimeBucketFast::DEFAULT_ORIGIN_MICROS_2));
        break;
      default:
        return nullptr;
    }
    auto inner = std::make_unique<Rewrite>(spec, zoned, Value(PartName(spec)));
    return std::make_unique<FunctionBucketRewrite>(std::move(inner), expr, 1);
  }
};

}  // namespace

std::unique_ptr<BucketRewrite> ICUDateTruncBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr) {
  return ICUBucket::DateTruncRewrite(context, expr);
}

std::unique_ptr<BucketRewrite> ICUTimeBucketBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr) {
  return ICUBucket::TimeBucketRewrite(context, expr);
}

std::unique_ptr<BucketRewrite> ICUDateCastBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& cast) {
  return ICUBucket::DateCastRewriteCallback(context, cast);
}

std::unique_ptr<BucketRewrite> ICUStrfTimeBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr) {
  return ICUBucket::StrfTimeRewrite(context, expr);
}

std::unique_ptr<BucketRewrite> ICUMonthNameBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr) {
  return ICUBucket::NameRewrite(expr, "month",
                                InternalMonthNameFun::GetFunction(), 1, 12);
}

std::unique_ptr<BucketRewrite> ICUDayNameBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr) {
  return ICUBucket::NameRewrite(expr, "dow", InternalDayNameFun::GetFunction(),
                                0, 6);
}

std::unique_ptr<BucketRewrite> ICULastDayBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr) {
  return ICUBucket::LastDayRewrite(expr);
}

void RegisterICUBucketFunctions(BuiltinFunctions& loader) {
  loader.AddFunction(ICUBucket::GetBucketFunctions());
  loader.AddFunction(ICUBucket::GetUnbucketFunctions());
  loader.AddFunction(ICUBucket::GetCyclicFunction());
  loader.AddFunction(ICUBucket::GetTimeOfDayFunction());
}

}  // namespace duckdb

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

#include "server/function/scalar/timestamptz/date_part.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/date/date_part_reader.hpp"
#include "server/function/scalar/timestamptz/bucket.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/zoned_date_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct ICUDatePart : public ICUDateFunc {
  static bool IsCalendarPart(DatePartSpecifier part) {
    switch (part) {
      case DatePartSpecifier::ERA:
      case DatePartSpecifier::YEAR:
      case DatePartSpecifier::DECADE:
      case DatePartSpecifier::CENTURY:
      case DatePartSpecifier::MILLENNIUM:
      case DatePartSpecifier::QUARTER:
      case DatePartSpecifier::MONTH:
      case DatePartSpecifier::DAY:
      case DatePartSpecifier::DOY:
      case DatePartSpecifier::WEEK:
      case DatePartSpecifier::ISOYEAR:
      case DatePartSpecifier::YEARWEEK:
        return true;
      default:
        return false;
    }
  }

  static int64_t ExtractYearPeriod(Calendar* calendar, int64_t years) {
    const auto period =
      (int64_t(ExtractField(calendar, CAL_YEAR)) - 1) / years + 1;
    return ExtractField(calendar, CAL_ERA) > 0 ? period : -period;
  }

  static int64_t ExtractISOField(Calendar* calendar, CalendarField field) {
    calendar->SetFirstDayOfWeek(CAL_MONDAY);
    calendar->SetMinimalDaysInFirstWeek(4);
    return ExtractField(calendar, field);
  }

  static int64_t ExtractPart(Calendar* calendar, DatePartSpecifier part) {
    switch (part) {
      case DatePartSpecifier::ERA:
        return ExtractField(calendar, CAL_ERA);
      case DatePartSpecifier::YEAR:
        return ExtractField(calendar, CAL_YEAR);
      case DatePartSpecifier::DECADE:
        return ExtractField(calendar, CAL_YEAR) / 10;
      case DatePartSpecifier::CENTURY:
        return ExtractYearPeriod(calendar, 100);
      case DatePartSpecifier::MILLENNIUM:
        return ExtractYearPeriod(calendar, 1000);
      case DatePartSpecifier::QUARTER:
        return ExtractField(calendar, CAL_MONTH) /
                 Interval::MONTHS_PER_QUARTER +
               1;
      case DatePartSpecifier::MONTH:
        return ExtractField(calendar, CAL_MONTH) + 1;
      case DatePartSpecifier::DAY:
        return ExtractField(calendar, CAL_DATE);
      case DatePartSpecifier::DOY:
        return ExtractField(calendar, CAL_DAY_OF_YEAR);
      case DatePartSpecifier::WEEK:
        return ExtractISOField(calendar, CAL_WEEK_OF_YEAR);
      case DatePartSpecifier::ISOYEAR:
        return ExtractISOField(calendar, CAL_YEAR_WOY);
      case DatePartSpecifier::YEARWEEK: {
        const auto iyyy = ExtractISOField(calendar, CAL_YEAR_WOY);
        const auto ww = ExtractISOField(calendar, CAL_WEEK_OF_YEAR);
        return iyyy * 100 + ((iyyy > 0) ? ww : -ww);
      }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported ICU date part"));
    }
  }

  static date_t MakeLastDay(Calendar* calendar) {
    // Set the calendar to midnight on the last day of the month
    calendar->Set(CAL_MILLISECOND, 0);
    calendar->Set(CAL_SECOND, 0);
    calendar->Set(CAL_MINUTE, 0);
    calendar->Set(CAL_HOUR_OF_DAY, 0);

    const auto dd = calendar->GetActualMaximum(CAL_DATE);
    if (calendar->HasFailed()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unable to extract last day."));
    }

    calendar->Set(CAL_DATE, dd);

    // Offset to UTC
    auto millis = calendar->GetTime();
    millis += ExtractField(calendar, CAL_ZONE_OFFSET);
    millis += ExtractField(calendar, CAL_DST_OFFSET);

    return Date::EpochToDate(millis / Interval::MSECS_PER_SEC);
  }

  static string_t MonthName(Calendar* calendar) {
    const auto mm = ExtractField(calendar, CAL_MONTH);
    if (mm == 12) {
      return "Undecimber";
    }
    return Date::MONTH_NAMES[mm];
  }

  template<typename RESULT_TYPE, typename EXTRACT>
  static scalar_function_t CalendarFunction(EXTRACT extract) {
    return [extract](DataChunk& args, ExpressionState& state, Vector& result) {
      const auto& info = downCast<BindData>(
        *downCast<BoundFunctionExpression>(state.expr).BindInfo());
      CalendarPtr calendar(info.calendar->Copy());
      UnaryExecutor::Execute<timestamp_tz_t, RESULT_TYPE>(
        args.data.back(), result,
        [&](timestamp_tz_t input) -> std::optional<RESULT_TYPE> {
          if (!input.IsFinite()) {
            return std::nullopt;
          }
          SetTime(calendar.get(), input);
          return extract(calendar.get());
        });
    };
  }

  static scalar_function_t PartFunction(const BindData& info,
                                        DatePartSpecifier part) {
    if (info.IsGregorian() || !IsCalendarPart(part)) {
      return ZonedDatePart::Function(part);
    }
    return CalendarFunction<int64_t>(
      [part](Calendar* calendar) { return ExtractPart(calendar, part); });
  }

  static std::unique_ptr<FunctionData> BindPart(BindScalarFunctionInput& input,
                                                DatePartSpecifier part) {
    auto& bound_function = input.GetBoundFunction();
    auto info = std::make_unique<BindData>(input.GetClientContext());
    bound_function.SetFunctionCallback(PartFunction(*info, part));
    if (info->IsGregorian() || !IsCalendarPart(part)) {
      bound_function.SetStatisticsCallback(ZonedDatePart::Statistics(part));
    } else {
      bound_function.DropArgProperties();
    }
    return info;
  }

  static std::unique_ptr<FunctionData> BindUnaryDatePart(
    BindScalarFunctionInput& input) {
    return BindPart(input,
                    GetDatePartSpecifier(
                      input.GetBoundFunction().GetName().GetIdentifierName()));
  }

  static std::unique_ptr<FunctionData> BindBinaryDatePart(
    BindScalarFunctionInput& input) {
    auto& bound_function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();

    // If we have a constant first argument, then patch in the unary function.
    auto part_constant = input.TryGetConstant(0);
    if (!part_constant || part_constant->IsNull()) {
      return Bind(input);
    }

    const auto part_code = GetDatePartSpecifier(part_constant->ToString());
    arguments.erase(arguments.begin());
    bound_function.GetArguments().erase(bound_function.GetArguments().begin());
    bound_function.SetName(Identifier(DatePartUnaryFunctionName(part_code)));
    bound_function.SetReturnType(
      IsBigintDatepart(part_code) ? LogicalType::BIGINT : LogicalType::DOUBLE);
    return BindPart(input, part_code);
  }

  static void BinaryFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    D_ASSERT(args.ColumnCount() == 2);
    const auto& info = downCast<BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());
    CalendarPtr calendar;
    if (!info.IsGregorian()) {
      calendar = info.calendar->Copy();
    }
    DatePartReader parts;
    BinaryExecutor::Execute<string_t, timestamp_tz_t, double>(
      args.data[0], args.data[1], result,
      [&](string_t specifier, timestamp_tz_t input) -> std::optional<double> {
        if (!input.IsFinite()) {
          return std::nullopt;
        }
        const auto part_code = parts.Read(specifier);
        if (!calendar || !IsCalendarPart(part_code)) {
          return ZonedDatePart::Extract(part_code, input, info.zone.get());
        }
        SetTime(calendar.get(), input);
        return ExtractPart(calendar.get(), part_code);
      });
  }

  struct BindStructData : public BindData {
    using part_codes_t = std::vector<DatePartSpecifier>;

    BindStructData(ClientContext& context, part_codes_t part_codes_p)
      : BindData(context), part_codes(std::move(part_codes_p)) {
      InitFunctions();
    }
    BindStructData(const std::string& tz_setting_p,
                   const std::string& cal_setting_p, part_codes_t part_codes_p)
      : BindData(tz_setting_p, cal_setting_p),
        part_codes(std::move(part_codes_p)) {
      InitFunctions();
    }

    part_codes_t part_codes;
    std::vector<scalar_function_t> functions;

    bool Equals(const FunctionData& other_p) const override {
      const auto& other = downCast<BindStructData>(other_p);
      return BindData::Equals(other_p) && part_codes == other.part_codes;
    }

    std::unique_ptr<FunctionData> Copy() const override {
      return std::make_unique<BindStructData>(*this);
    }

    void InitFunctions() {
      functions.reserve(part_codes.size());
      for (const auto part_code : part_codes) {
        functions.push_back(PartFunction(*this, part_code));
      }
    }
  };

  static void StructFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
    const auto& info = downCast<BindStructData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo());

    // the part list is folded into the bind data during the bind - only the
    // trailing temporal argument is read. plans written by versions that erased
    // the part list have a single argument
    D_ASSERT(args.ColumnCount() == 1 || args.ColumnCount() == 2);
    const auto& input = args.data.back();
    if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
      ConstantVector::SetNull(result, ConstantVector::IsNull(input));
    } else {
      result.SetVectorType(VectorType::FLAT_VECTOR);
      const auto validity = input.Validity();
      if (validity.CanHaveNull()) {
        auto& result_validity = FlatVector::ValidityMutable(result);
        for (idx_t i = 0; i < validity.size(); ++i) {
          if (!validity.IsValid(i)) {
            result_validity.SetInvalid(i);
          }
        }
      }
    }

    auto& child_entries = StructVector::GetEntries(result);
    for (idx_t col = 0; col < child_entries.size(); ++col) {
      info.functions[col](args, state, child_entries[col]);
    }

    result.Verify();
  }

  static std::unique_ptr<FunctionData> BindStruct(
    BindScalarFunctionInput& input) {
    return std::make_unique<BindStructData>(input.GetClientContext(),
                                            BindDatePartStruct(input));
  }

  static void SerializeStructFunction(
    Serializer& serializer, const optional_ptr<FunctionData> bind_data,
    const BoundScalarFunction& function) {
    D_ASSERT(bind_data);
    auto& info = downCast<BindStructData>(*bind_data);
    serializer.WriteProperty(100, "tz_setting", info.tz_setting);
    serializer.WriteProperty(101, "cal_setting", info.cal_setting);
    serializer.WriteProperty(102, "part_codes", info.part_codes);
  }

  static std::unique_ptr<FunctionData> DeserializeStructFunction(
    Deserializer& deserializer, BoundScalarFunction& bound_function) {
    auto tz_setting = deserializer.ReadProperty<std::string>(100, "tz_setting");
    auto cal_setting =
      deserializer.ReadProperty<std::string>(101, "cal_setting");
    auto part_codes = deserializer.ReadProperty<std::vector<DatePartSpecifier>>(
      102, "part_codes");
    return std::make_unique<BindStructData>(tz_setting, cal_setting,
                                            std::move(part_codes));
  }

  static void AddUnaryFunction(const Identifier& name, BuiltinFunctions& loader,
                               const LogicalType& result_type,
                               bind_scalar_function_t bind,
                               ArgProperties arg_props = {},
                               bucket_rewrite_t bucket_rewrite = nullptr) {
    ScalarFunction fun({}, result_type, nullptr, bind);
    fun.GetSignature().AddParameter("ts", LogicalType::TIMESTAMP_TZ);
    fun.SetBucketRewriteCallback(bucket_rewrite);
    ScalarFunctionSet set{name};
    set.AddFunction(fun);
    set.SetFallible();
    set.SetUnaryArgProperties(arg_props);
    loader.AddFunction(set);
  }

  static void AddUnaryPartCodeFunctions(
    const Identifier& name, BuiltinFunctions& loader,
    const LogicalType& result_type = LogicalType::BIGINT,
    ArgProperties arg_props = {}) {
    AddUnaryFunction(name, loader, result_type, BindUnaryDatePart, arg_props);
  }

  static ScalarFunction GetBinaryPartCodeFunction() {
    ScalarFunction fun({}, LogicalType::DOUBLE, BinaryFunction,
                       BindBinaryDatePart);
    fun.GetSignature()
      .AddParameter("part", LogicalType::VARCHAR)
      .AddParameter("ts", LogicalType::TIMESTAMP_TZ);
    return fun;
  }

  static ScalarFunction GetStructFunction() {
    ScalarFunction result({}, LogicalType::STRUCT({}), StructFunction,
                          BindStruct);
    result.GetSignature()
      .AddParameter("part_list", LogicalType::LIST(LogicalType::VARCHAR))
      .AddParameter("ts", LogicalType::TIMESTAMP_TZ);
    result.SetSerializeCallback(SerializeStructFunction);
    result.SetDeserializeCallback(DeserializeStructFunction);
    return result;
  }

  static void AddDatePartFunctions(const Identifier& name,
                                   BuiltinFunctions& loader,
                                   std::string_view alias_of = {}) {
    ScalarFunctionSet set{name};
    set.AddFunction(GetBinaryPartCodeFunction());
    set.AddFunction(GetStructFunction());
    set.SetFallible();
    loader.AddFunction(set, alias_of);
  }

  static std::unique_ptr<FunctionData> BindLastDay(
    BindScalarFunctionInput& input) {
    auto info = std::make_unique<BindData>(input.GetClientContext());
    input.GetBoundFunction().SetFunctionCallback(
      info->IsGregorian() ? ZonedDatePart::LastDayFunction()
                          : CalendarFunction<date_t>(MakeLastDay));
    return info;
  }

  static std::unique_ptr<FunctionData> BindMonthName(
    BindScalarFunctionInput& input) {
    auto info = std::make_unique<BindData>(input.GetClientContext());
    input.GetBoundFunction().SetFunctionCallback(
      info->IsGregorian() ? ZonedDatePart::MonthNameFunction()
                          : CalendarFunction<string_t>(MonthName));
    return info;
  }

  static std::unique_ptr<FunctionData> BindDayName(
    BindScalarFunctionInput& input) {
    input.GetBoundFunction().SetFunctionCallback(
      ZonedDatePart::DayNameFunction());
    return Bind(input);
  }
};

void RegisterICUDatePartFunctions(BuiltinFunctions& loader) {
  // register the individual operators

  // BIGINTs
  ICUDatePart::AddUnaryPartCodeFunctions("era", loader, LogicalType::BIGINT,
                                         ArgProperties().NonDecreasing());
  ICUDatePart::AddUnaryPartCodeFunctions("year", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("month", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("day", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("decade", loader, LogicalType::BIGINT,
                                         ArgProperties().NonDecreasing());
  ICUDatePart::AddUnaryPartCodeFunctions("century", loader, LogicalType::BIGINT,
                                         ArgProperties().NonDecreasing());
  ICUDatePart::AddUnaryPartCodeFunctions(
    "millennium", loader, LogicalType::BIGINT, ArgProperties().NonDecreasing());
  ICUDatePart::AddUnaryPartCodeFunctions("microsecond", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("millisecond", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("second", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("minute", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("hour", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("dayofweek", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("isodow", loader);
  ICUDatePart::AddUnaryPartCodeFunctions(
    "week", loader);  //  Note that WeekOperator is ISO-8601, not US
  ICUDatePart::AddUnaryPartCodeFunctions("dayofyear", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("quarter", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("isoyear", loader, LogicalType::BIGINT,
                                         ArgProperties().NonDecreasing());
  ICUDatePart::AddUnaryPartCodeFunctions("timezone", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("timezone_hour", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("timezone_minute", loader);

  // DOUBLEs
  ICUDatePart::AddUnaryPartCodeFunctions("epoch", loader, LogicalType::DOUBLE,
                                         ArgProperties().NonDecreasing());
  ICUDatePart::AddUnaryPartCodeFunctions("julian", loader, LogicalType::DOUBLE);

  //  register combinations
  ICUDatePart::AddUnaryPartCodeFunctions(
    "yearweek", loader, LogicalType::BIGINT,
    ArgProperties().NonDecreasingAboveZero());  //  ISO year and week

  //  register various aliases
  ICUDatePart::AddUnaryPartCodeFunctions("dayofmonth", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("weekday", loader);
  ICUDatePart::AddUnaryPartCodeFunctions("weekofyear", loader);

  //  register the last_day function
  ICUDatePart::AddUnaryFunction("last_day", loader, LogicalType::DATE,
                                ICUDatePart::BindLastDay, {},
                                ICULastDayBucketRewrite);

  // register the dayname/monthname functions
  ICUDatePart::AddUnaryFunction("monthname", loader, LogicalType::VARCHAR,
                                ICUDatePart::BindMonthName, {},
                                ICUMonthNameBucketRewrite);
  ICUDatePart::AddUnaryFunction("dayname", loader, LogicalType::VARCHAR,
                                ICUDatePart::BindDayName, {},
                                ICUDayNameBucketRewrite);

  // finally the actual date_part function
  ICUDatePart::AddDatePartFunctions("date_part", loader);
  ICUDatePart::AddDatePartFunctions("datepart", loader, "date_part");
}

}  // namespace duckdb

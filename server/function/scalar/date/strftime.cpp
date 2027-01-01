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

#include <cctype>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/date/civil_read.hpp"
#include "server/function/scalar/date/date_bucket_rewrite.hpp"
#include "server/function/scalar/date/fast_strftime.hpp"
#include "server/function/scalar/date/functions.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {
namespace {

struct StrfTimeBindData : public FunctionData {
  explicit StrfTimeBindData(StrfTimeFormat format_p,
                            std::string format_string_p, bool is_null)
    : format(std::move(format_p)),
      format_string(std::move(format_string_p)),
      is_null(is_null) {}

  StrfTimeFormat format;
  std::string format_string;
  bool is_null;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StrfTimeBindData>(format, format_string, is_null);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<StrfTimeBindData>(other_p);
    return format_string == other.format_string;
  }
};

template<bool REVERSED>
std::unique_ptr<FunctionData> StrfTimeBindFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  auto format_idx = REVERSED ? 0U : 1U;
  auto& format_arg = arguments[format_idx];
  Value options_str = input.GetConstant(format_idx);
  auto format_string = options_str.GetValue<std::string>();
  StrfTimeFormat format;
  bool is_null = options_str.IsNull();
  if (!is_null) {
    std::string error =
      StrTimeFormat::ParseFormatSpecifier(format_string, format);
    if (!error.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                      ERR_MSG("Failed to parse format specifier ",
                              format_string, ": ", error),
                      CURSOR_POS(*format_arg));
    }
  }
  return std::make_unique<StrfTimeBindData>(format, format_string, is_null);
}

template<bool REVERSED>
void StrfTimeFunctionDate(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<StrfTimeBindData>(*func_expr.BindInfo());

  if (info.is_null) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  info.format.ConvertDateVector(args.data[REVERSED ? 1 : 0], result);
}

template<bool REVERSED>
void StrfTimeFunctionTimestamp(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<StrfTimeBindData>(*func_expr.BindInfo());

  if (info.is_null) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  FastStrftime fast;
  if (fast.Compile(info.format_string)) {
    fast.Execute(args.data[REVERSED ? 1 : 0], result);
    return;
  }
  info.format.ConvertTimestampVector(args.data[REVERSED ? 1 : 0], result);
}

template<bool REVERSED>
void StrfTimeFunctionTimestampNS(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<StrfTimeBindData>(*func_expr.BindInfo());

  if (info.is_null) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  info.format.ConvertTimestampNSVector(args.data[REVERSED ? 1 : 0], result);
}

struct StrpTimeBindData : public FunctionData {
  StrpTimeBindData(const StrpTimeFormat& format,
                   const std::string& format_string)
    : formats(1, format), format_strings(1, format_string) {}

  StrpTimeBindData(std::vector<StrpTimeFormat> formats_p,
                   std::vector<std::string> format_strings_p)
    : formats(std::move(formats_p)),
      format_strings(std::move(format_strings_p)) {}

  std::vector<StrpTimeFormat> formats;
  std::vector<std::string> format_strings;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StrpTimeBindData>(formats, format_strings);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<StrpTimeBindData>(other_p);
    return format_strings == other.format_strings;
  }
};

template<typename T>
inline T StrpTimeResult(StrpTimeFormat::ParseResult& parsed) {
  return parsed.ToTimestamp();
}

template<>
inline timestamp_ns_t StrpTimeResult(StrpTimeFormat::ParseResult& parsed) {
  return parsed.ToTimestampNS();
}

struct StrpTimeFunction {
  template<typename T, typename ReadRow>
  static void Read(const StrpTimeBindData& info, DataChunk& args,
                   Vector& result, ReadRow&& read_row) {
    if constexpr (std::is_same_v<T, timestamp_t>) {
      irs::civil::ReadVector<T>(
        args.data[0], args.size(), result, info.formats[0].Plans(),
        [&](const string_t& input, idx_t) { return read_row(input); });
    } else {
      UnaryExecutor::Execute<string_t, T>(args.data[0], result, read_row);
    }
  }

  template<typename T>
  static void Parse(DataChunk& args, ExpressionState& state, Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<StrpTimeBindData>(*func_expr.BindInfo());

    // There is a bizarre situation where the format column is foldable but not
    // constant (i.e., the statistics tell us it has only one value) We have to
    // check whether that value is NULL
    auto format_entries = args.data[1].Validity();

    if (!format_entries.IsValid(0)) {
      ConstantVector::SetNull(result, count_t(args.size()));
      return;
    }
    Read<T>(info, args, result, [&](string_t input) {
      StrpTimeFormat::ParseResult result;
      for (auto& format : info.formats) {
        if (format.Parse(input, result)) {
          return StrpTimeResult<T>(result);
        }
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                      ERR_MSG(result.FormatError(
                        input.AsView(), info.formats[0].format_specifier)));
    });
  }

  template<typename T>
  static void TryParse(DataChunk& args, ExpressionState& state,
                       Vector& result) {
    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<StrpTimeBindData>(*func_expr.BindInfo());

    if (args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR &&
        ConstantVector::IsNull(args.data[1])) {
      ConstantVector::SetNull(result, count_t(args.size()));
      return;
    }

    StrpTimeFormat::ParseResult parsed;
    Read<T>(info, args, result, [&](string_t input) -> std::optional<T> {
      T result;
      for (auto& format : info.formats) {
        if (format.Parse(input, parsed) && parsed.TryTo(result)) {
          return result;
        }
      }

      return std::nullopt;
    });
  }

  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    auto& bound_function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    Value format_value = input.GetConstant(1);
    std::string format_string;
    StrpTimeFormat format;
    bound_function.SetReturnType(LogicalType::TIMESTAMP);
    if (format_value.IsNull()) {
      return std::make_unique<StrpTimeBindData>(format, format_string);
    } else if (format_value.type().id() == LogicalTypeId::VARCHAR) {
      format_string = format_value.ToString();
      format.format_specifier = format_string;
      std::string error =
        StrTimeFormat::ParseFormatSpecifier(format_string, format);
      if (!error.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                        ERR_MSG("Failed to parse format specifier ",
                                format_string, ": ", error),
                        CURSOR_POS(*arguments[0]));
      }
      if (format.HasFormatSpecifier(StrTimeSpecifier::NANOSECOND_PADDED)) {
        if (format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET)) {
          bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ_NS);
        } else {
          bound_function.SetReturnType(LogicalType::TIMESTAMP_NS);
        }
        if (bound_function.GetName() == "strptime") {
          bound_function.SetFunctionCallback(Parse<timestamp_ns_t>);
        } else {
          bound_function.SetFunctionCallback(TryParse<timestamp_ns_t>);
        }
      } else if (format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET)) {
        bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ);
      }
      return std::make_unique<StrpTimeBindData>(format, format_string);
    } else if (format_value.type() == LogicalType::LIST(LogicalType::VARCHAR)) {
      const auto& children = ListValue::GetChildren(format_value);
      if (children.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("strptime format list must not be empty"),
                        CURSOR_POS(*arguments[0]));
      }
      std::vector<std::string> format_strings;
      std::vector<StrpTimeFormat> formats;
      bool has_offset = false;
      bool has_nanos = false;

      for (const auto& child : children) {
        format_string = child.ToString();
        format.format_specifier = format_string;
        std::string error =
          StrTimeFormat::ParseFormatSpecifier(format_string, format);
        if (!error.empty()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                          ERR_MSG("Failed to parse format specifier ",
                                  format_string, ": ", error),
                          CURSOR_POS(*arguments[0]));
        }
        has_offset =
          has_offset || format.HasFormatSpecifier(StrTimeSpecifier::UTC_OFFSET);
        has_nanos = has_nanos || format.HasFormatSpecifier(
                                   StrTimeSpecifier::NANOSECOND_PADDED);
        format_strings.emplace_back(format_string);
        formats.emplace_back(format);
      }

      if (has_nanos) {
        // If any format has nanoseconds, then we have to produce TSNS
        if (has_offset) {
          // If any format has UTC offsets, then we have to produce TSTZ
          bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ_NS);
        } else {
          bound_function.SetReturnType(LogicalType::TIMESTAMP_NS);
        }
        if (bound_function.GetName() == "strptime") {
          bound_function.SetFunctionCallback(Parse<timestamp_ns_t>);
        } else {
          bound_function.SetFunctionCallback(TryParse<timestamp_ns_t>);
        }
      } else if (has_offset) {
        // If any format has UTC offsets, then we have to produce TSTZ
        bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ);
      }
      return std::make_unique<StrpTimeBindData>(formats, format_strings);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("strptime format must be a string"),
                      CURSOR_POS(*arguments[0]));
    }
  }
};

}  // namespace

ScalarFunctionSet StrfTimeFun::GetFunctions() {
  ScalarFunctionSet strftime("strftime");

  ScalarFunction data_format({}, LogicalType::VARCHAR,
                             StrfTimeFunctionDate<false>,
                             StrfTimeBindFunction<false>);
  data_format.GetSignature()
    .AddParameter("data", LogicalType::DATE)
    .AddParameter("format", LogicalType::VARCHAR);
  strftime.AddFunction(data_format);

  ScalarFunction format_data({}, LogicalType::VARCHAR,
                             StrfTimeFunctionDate<true>,
                             StrfTimeBindFunction<true>);
  format_data.GetSignature()
    .AddParameter("format", LogicalType::VARCHAR)
    .AddParameter("data", LogicalType::DATE);
  strftime.AddFunction(format_data);

  ScalarFunction ts_data_format({}, LogicalType::VARCHAR,
                                StrfTimeFunctionTimestamp<false>,
                                StrfTimeBindFunction<false>);
  ts_data_format.GetSignature()
    .AddParameter("data", LogicalType::TIMESTAMP)
    .AddParameter("format", LogicalType::VARCHAR);
  strftime.AddFunction(ts_data_format);

  ScalarFunction ts_format_data({}, LogicalType::VARCHAR,
                                StrfTimeFunctionTimestamp<true>,
                                StrfTimeBindFunction<true>);
  ts_format_data.GetSignature()
    .AddParameter("format", LogicalType::VARCHAR)
    .AddParameter("data", LogicalType::TIMESTAMP);
  strftime.AddFunction(ts_format_data);

  ScalarFunction ts_ns_data_format({}, LogicalType::VARCHAR,
                                   StrfTimeFunctionTimestampNS<false>,
                                   StrfTimeBindFunction<false>);
  ts_ns_data_format.GetSignature()
    .AddParameter("data", LogicalType::TIMESTAMP_NS)
    .AddParameter("format", LogicalType::VARCHAR);
  strftime.AddFunction(ts_ns_data_format);

  ScalarFunction ts_ns_format_data({}, LogicalType::VARCHAR,
                                   StrfTimeFunctionTimestampNS<true>,
                                   StrfTimeBindFunction<true>);
  ts_ns_format_data.GetSignature()
    .AddParameter("format", LogicalType::VARCHAR)
    .AddParameter("data", LogicalType::TIMESTAMP_NS);
  strftime.AddFunction(ts_ns_format_data);

  // throws for unsupported format specifiers
  strftime.SetFallible();
  strftime.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(StrfTimeBucketRewrite);
  });
  return strftime;
}
ScalarFunctionSet StrpTimeFun::GetFunctions() {
  ScalarFunctionSet strptime("strptime");

  const auto list_type = LogicalType::LIST(LogicalType::VARCHAR);
  auto fun =
    ScalarFunction({}, LogicalType::ANY, StrpTimeFunction::Parse<timestamp_t>,
                   StrpTimeFunction::Bind);
  fun.GetSignature()
    .AddParameter("text", LogicalType::VARCHAR)
    .AddParameter("format", LogicalType::VARCHAR);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetFallible();
  strptime.AddFunction(fun);

  fun =
    ScalarFunction({}, LogicalType::ANY, StrpTimeFunction::Parse<timestamp_t>,
                   StrpTimeFunction::Bind);
  fun.GetSignature()
    .AddParameter("text", LogicalType::VARCHAR)
    .AddParameter("format-list", list_type);
  fun.SetFallible();
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  strptime.AddFunction(fun);
  return strptime;
}

ScalarFunctionSet TryStrpTimeFun::GetFunctions() {
  ScalarFunctionSet try_strptime("try_strptime");

  const auto list_type = LogicalType::LIST(LogicalType::VARCHAR);
  auto fun = ScalarFunction({}, LogicalType::ANY,
                            StrpTimeFunction::TryParse<timestamp_t>,
                            StrpTimeFunction::Bind);
  fun.GetSignature()
    .AddParameter("text", LogicalType::VARCHAR)
    .AddParameter("format", LogicalType::VARCHAR);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  try_strptime.AddFunction(fun);

  fun = ScalarFunction({}, LogicalType::ANY,
                       StrpTimeFunction::TryParse<timestamp_t>,
                       StrpTimeFunction::Bind);
  fun.GetSignature()
    .AddParameter("text", LogicalType::VARCHAR)
    .AddParameter("format", list_type);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  try_strptime.AddFunction(fun);

  return try_strptime;
}

}  // namespace duckdb

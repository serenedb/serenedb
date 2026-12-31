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

#include <absl/algorithm/container.h>

#include <cctype>
#include <string_view>
#include <type_traits>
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
#include "server/function/scalar/timestamptz/strptime.hpp"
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
  auto format_idx = REVERSED ? 0U : 1U;
  Value options_str = input.GetConstant(format_idx);
  auto format_string = options_str.GetValue<std::string>();
  StrfTimeFormat format;
  bool is_null = options_str.IsNull();
  if (!is_null) {
    StrTimeFormat::ParseOrThrow(
      format_string, format,
      input.GetArguments()[format_idx]->GetQueryLocation());
  }
  return std::make_unique<StrfTimeBindData>(format, format_string, is_null);
}

template<typename T, bool REVERSED>
void StrfTimeFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<StrfTimeBindData>(*func_expr.BindInfo());

  if (info.is_null) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  const auto& input = args.data[REVERSED ? 1 : 0];
  if constexpr (std::is_same_v<T, date_t>) {
    info.format.ConvertDateVector(input, result);
  } else if constexpr (std::is_same_v<T, timestamp_ns_t>) {
    info.format.ConvertTimestampNSVector(input, result);
  } else {
    FastStrftime fast;
    if (fast.Compile(info.format_string)) {
      fast.Execute(input, result);
      return;
    }
    info.format.ConvertTimestampVector(input, result);
  }
}

template<typename T>
void AddStrfTimeOrders(ScalarFunctionSet& set, const LogicalType& type) {
  ScalarFunction data_format({}, LogicalType::VARCHAR,
                             StrfTimeFunction<T, false>,
                             StrfTimeBindFunction<false>);
  data_format.GetSignature()
    .AddParameter("data", type)
    .AddParameter("format", LogicalType::VARCHAR);
  set.AddFunction(std::move(data_format));
  ScalarFunction format_data({}, LogicalType::VARCHAR,
                             StrfTimeFunction<T, true>,
                             StrfTimeBindFunction<true>);
  format_data.GetSignature()
    .AddParameter("format", LogicalType::VARCHAR)
    .AddParameter("data", type);
  set.AddFunction(std::move(format_data));
}

struct StrpTimeBindData : public FunctionData {
  explicit StrpTimeBindData(std::vector<StrpTimeFormat> formats_p)
    : formats(std::move(formats_p)) {}

  std::vector<StrpTimeFormat> formats;

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<StrpTimeBindData>(formats);
  }

  bool Equals(const FunctionData& other) const final {
    return formats == downCast<StrpTimeBindData>(other).formats;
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
    const auto location = input.GetArguments()[1]->GetQueryLocation();
    const auto format_value = input.GetConstant(1);
    bound_function.SetReturnType(LogicalType::TIMESTAMP);
    if (format_value.IsNull()) {
      return std::make_unique<StrpTimeBindData>(std::vector<StrpTimeFormat>(1));
    }

    std::vector<StrpTimeFormat> formats;
    const auto add_format = [&](const Value& format) {
      StrTimeFormat::ParseOrThrow(format.ToString(), formats.emplace_back(),
                                  location);
    };
    const bool is_list =
      format_value.type() == LogicalType::LIST(LogicalType::VARCHAR);
    if (is_list) {
      const auto& children = ListValue::GetChildren(format_value);
      if (children.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("strptime format list must not be empty"),
                        CURSOR_POS(location));
      }
      formats.reserve(children.size());
      absl::c_for_each(children, add_format);
    } else if (format_value.type().id() == LogicalTypeId::VARCHAR) {
      add_format(format_value);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("strptime format must be a string"),
                      CURSOR_POS(location));
    }

    const auto any_has = [&](StrTimeSpecifier specifier) {
      return absl::c_any_of(formats, [&](const auto& format) {
        return format.HasFormatSpecifier(specifier);
      });
    };
    const bool has_offset = any_has(StrTimeSpecifier::UTC_OFFSET);
    const bool has_nanos = any_has(StrTimeSpecifier::NANOSECOND_PADDED);
    // If we have a time zone, we should use ICU for parsing and return a TSTZ
    // instead.
    if (any_has(StrTimeSpecifier::TZ_NAME) || (is_list && has_offset)) {
      return BindZonedStrptime(input, std::move(formats), has_nanos);
    }

    // Fall back to faster, non-TZ parsing
    if (has_nanos) {
      bound_function.SetReturnType(has_offset ? LogicalType::TIMESTAMP_TZ_NS
                                              : LogicalType::TIMESTAMP_NS);
      if (bound_function.GetName() == "strptime") {
        bound_function.SetFunctionCallback(Parse<timestamp_ns_t>);
      } else {
        bound_function.SetFunctionCallback(TryParse<timestamp_ns_t>);
      }
    } else if (has_offset) {
      bound_function.SetReturnType(LogicalType::TIMESTAMP_TZ);
    }
    return std::make_unique<StrpTimeBindData>(std::move(formats));
  }
};

void AddStrpTimeFormats(ScalarFunctionSet& set,
                        const scalar_function_t& callback,
                        std::string_view list_name) {
  const auto add = [&](std::string_view name, const LogicalType& type) {
    ScalarFunction function({}, LogicalType::ANY, callback,
                            StrpTimeFunction::Bind);
    function.GetSignature()
      .AddParameter("text", LogicalType::VARCHAR)
      .AddParameter(name, type);
    function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
    set.AddFunction(std::move(function));
  };
  add("format", LogicalType::VARCHAR);
  add(list_name, LogicalType::LIST(LogicalType::VARCHAR));
}

}  // namespace

ScalarFunctionSet StrfTimeFun::GetFunctions() {
  ScalarFunctionSet strftime("strftime");
  AddStrfTimeOrders<date_t>(strftime, LogicalType::DATE);
  AddStrfTimeOrders<timestamp_t>(strftime, LogicalType::TIMESTAMP);
  AddStrfTimeOrders<timestamp_ns_t>(strftime, LogicalType::TIMESTAMP_NS);

  // throws for unsupported format specifiers
  strftime.SetFallible();
  strftime.ApplyToFunctions([](ScalarFunction& function) {
    function.SetBucketRewriteCallback(StrfTimeBucketRewrite);
  });
  return strftime;
}

ScalarFunctionSet StrpTimeFun::GetFunctions() {
  ScalarFunctionSet strptime("strptime");
  AddStrpTimeFormats(strptime, StrpTimeFunction::Parse<timestamp_t>,
                     "format-list");
  strptime.SetFallible();
  return strptime;
}

ScalarFunctionSet TryStrpTimeFun::GetFunctions() {
  ScalarFunctionSet try_strptime("try_strptime");
  AddStrpTimeFormats(try_strptime, StrpTimeFunction::TryParse<timestamp_t>,
                     "format");
  return try_strptime;
}

}  // namespace duckdb

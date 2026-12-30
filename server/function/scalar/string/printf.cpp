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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/simple_printf.hpp"
#include "server/function/scalar/string/string_format.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static std::unique_ptr<FunctionData> BindPrintfFunction(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (idx_t i = 1; i < arguments.size(); i++) {
    switch (arguments[i]->GetReturnType().id()) {
      case LogicalTypeId::BOOLEAN:
        bound_function.GetArguments()[i] = LogicalType::BOOLEAN;
        break;
      case LogicalTypeId::TINYINT:
      case LogicalTypeId::SMALLINT:
      case LogicalTypeId::INTEGER:
      case LogicalTypeId::BIGINT:
        bound_function.GetArguments()[i] = LogicalType::BIGINT;
        break;
      case LogicalTypeId::UTINYINT:
      case LogicalTypeId::USMALLINT:
      case LogicalTypeId::UINTEGER:
      case LogicalTypeId::UBIGINT:
        bound_function.GetArguments()[i] = LogicalType::UBIGINT;
        break;
      case LogicalTypeId::HUGEINT:
        bound_function.GetArguments()[i] = LogicalType::HUGEINT;
        break;
      case LogicalTypeId::UHUGEINT:
        bound_function.GetArguments()[i] = LogicalType::UHUGEINT;
        break;
      case LogicalTypeId::FLOAT:
      case LogicalTypeId::DOUBLE:
        bound_function.GetArguments()[i] = LogicalType::DOUBLE;
        break;
      case LogicalTypeId::VARCHAR:
        bound_function.GetArguments()[i] = LogicalType::VARCHAR;
        break;
      case LogicalTypeId::DECIMAL:
        // decimal type: add cast to double
        bound_function.GetArguments()[i] = LogicalType::DOUBLE;
        break;
      case LogicalTypeId::UNKNOWN:
        // parameter: accept any input and rebind later
        bound_function.GetArguments()[i] = LogicalType::ANY;
        break;
      default:
        // all other types: add cast to string
        bound_function.GetArguments()[i] = LogicalType::VARCHAR;
        break;
    }
  }
  return nullptr;
}

struct PrintfArgumentColumn {
  explicit PrintfArgumentColumn(const Vector& input)
    : type(input.GetType().id()) {
    input.ToUnifiedFormat(format);
  }

  template<typename T>
  const T& Get(idx_t idx) const {
    return UnifiedVectorFormat::GetData<T>(format)[idx];
  }

  //! Appends the argument of the row, returns false if it is NULL
  bool Append(idx_t row, std::vector<FormatArgument>& result) const {
    const auto idx = format.sel->get_index(row);
    if (!format.validity.RowIsValid(idx)) {
      return false;
    }
    switch (type) {
      case LogicalTypeId::BOOLEAN:
        result.emplace_back(Get<bool>(idx));
        break;
      case LogicalTypeId::TINYINT:
        result.emplace_back(static_cast<int64_t>(Get<int8_t>(idx)));
        break;
      case LogicalTypeId::SMALLINT:
        result.emplace_back(static_cast<int64_t>(Get<int16_t>(idx)));
        break;
      case LogicalTypeId::INTEGER:
        result.emplace_back(static_cast<int64_t>(Get<int32_t>(idx)));
        break;
      case LogicalTypeId::BIGINT:
        result.emplace_back(Get<int64_t>(idx));
        break;
      case LogicalTypeId::UBIGINT:
        result.emplace_back(Get<uint64_t>(idx));
        break;
      case LogicalTypeId::FLOAT:
        result.emplace_back(static_cast<double>(Get<float>(idx)));
        break;
      case LogicalTypeId::HUGEINT:
        result.emplace_back(Get<hugeint_t>(idx));
        break;
      case LogicalTypeId::UHUGEINT:
        result.emplace_back(Get<uhugeint_t>(idx));
        break;
      case LogicalTypeId::DOUBLE:
        result.emplace_back(Get<double>(idx));
        break;
      case LogicalTypeId::VARCHAR: {
        const auto& input = Get<string_t>(idx);
        result.emplace_back(std::string_view(input.GetData(), input.GetSize()));
        break;
      }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unexpected type for printf format"));
    }
    return true;
  }

  LogicalTypeId type;
  UnifiedVectorFormat format;
};

static void PrintfFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  if (SimplePrintf::TryExecute(args, result)) {
    return;
  }
  idx_t count = args.size();

  auto format_data = args.data[0].Values<string_t>();
  std::vector<PrintfArgumentColumn> columns;
  columns.reserve(args.ColumnCount() - 1);
  for (idx_t i = 1; i < args.ColumnCount(); i++) {
    columns.emplace_back(args.data[i]);
  }

  std::vector<FormatArgument> row_args;
  row_args.reserve(columns.size());
  std::string formatted;
  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t idx = 0; idx < count; idx++) {
    auto entry = format_data[idx];
    row_args.clear();
    bool has_null = !entry.IsValid();
    for (idx_t col = 0; col < columns.size() && !has_null; col++) {
      has_null = !columns[col].Append(idx, row_args);
    }
    if (has_null) {
      // either format string or one of the input arguments is NULL
      result_data.WriteNull();
      continue;
    }

    const auto& format_string = entry.GetValue();
    const auto format_view = format_string.AsView();
    StringFormat::Printf(formatted, format_view, row_args);
    if (!irs::utf8_utils::IsValid(formatted.c_str(), formatted.size())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
        ERR_MSG("Invalid UTF8 produced by format string \"", format_view,
                "\" - note that %c writes a single byte, use chr(...) to write "
                "a Unicode code point"));
    }
    result_data.WriteValue(string_t::Safe(formatted));
  }
}

ScalarFunction PrintfFun::GetFunction() {
  ScalarFunction printf_fun({}, LogicalType::VARCHAR, PrintfFunction,
                            BindPrintfFunction);
  printf_fun.GetSignature().AddParameter("format", LogicalType::VARCHAR);
  printf_fun.GetSignature().AddArgs("args", LogicalType::ANY);
  printf_fun.SetFallible();
  return printf_fun;
}

}  // namespace duckdb

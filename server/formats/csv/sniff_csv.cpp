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
#include <absl/strings/str_cat.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/csv/read_csv.hpp"
#include "server/formats/csv/reader/buffer_manager.hpp"
#include "server/formats/csv/reader/file_handle.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/csv/sniffer/schema_discovery.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table/range.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

struct CSVSniffFunctionData : public TableFunctionData {
  CSVSniffFunctionData() {}
  std::string path;
  // The CSV reader options
  CSVReaderOptions options;
  // If we want to force the match of the sniffer types
  bool force_match = true;
};

struct CSVSniffGlobalState : public GlobalTableFunctionState {
  CSVSniffGlobalState() {}
  bool done = false;
};

static std::unique_ptr<GlobalTableFunctionState> CSVSniffInitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<CSVSniffGlobalState>();
}

static std::unique_ptr<FunctionData> CSVSniffBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto result = std::make_unique<CSVSniffFunctionData>();
  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("sniff_csv cannot take NULL as a file path parameter"));
  }
  result->path = input.inputs[0].ToString();
  sdb::ConnectionContext::Get(context).CheckFileAccess(
    result->path, RoleCapability::ReadServerFiles);
  auto it = input.named_parameters.find("auto_detect");
  if (it != input.named_parameters.end()) {
    if (it->second.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG(SQLQuotedIdentifier::ToString(it->first),
                " expects a non-null boolean value (e.g. TRUE or 1)"));
    }
    if (!it->second.GetValue<bool>()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("sniff_csv function does not accept auto_detect "
                              "variable set to false"));
    }
    // otherwise remove it
    input.named_parameters.erase(it);
  }

  // If we want to force the match of the sniffer
  it = input.named_parameters.find("force_match");
  if (it != input.named_parameters.end()) {
    if (it->second.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG(SQLQuotedIdentifier::ToString(it->first),
                " expects a non-null boolean value (e.g. TRUE or 1)"));
    }
    result->force_match = it->second.GetValue<bool>();
    input.named_parameters.erase(it);
  }
  BindTypeNames(input);
  MultiFileOptions file_options;
  result->options.FromNamedParameters(input.named_parameters, context,
                                      file_options);
  result->options.Verify(file_options);

  const auto add = [&](std::string_view name, LogicalType type) {
    names.emplace_back(name);
    return_types.push_back(std::move(type));
  };
  add("delimiter", LogicalType::VARCHAR);
  add("quote", LogicalType::VARCHAR);
  add("escape", LogicalType::VARCHAR);
  add("newlinedelimiter", LogicalType::VARCHAR);
  add("comment", LogicalType::VARCHAR);
  add("skiprows", LogicalType::UINTEGER);
  add("hasheader", LogicalType::BOOLEAN);
  add("columns",
      LogicalType::LIST(LogicalType::STRUCT(
        {{"name", LogicalType::VARCHAR}, {"type", LogicalType::VARCHAR}})));
  add("dateformat", LogicalType::VARCHAR);
  add("timestampformat", LogicalType::VARCHAR);
  add("userarguments", LogicalType::VARCHAR);
  add("prompt", LogicalType::VARCHAR);
  return std::move(result);
}

std::string FormatOptions(char opt) {
  if (opt == '\'') {
    return "''";
  }
  if (opt == '\0') {
    return "";
  }
  std::string result;
  result += opt;
  return result;
}

std::string FormatOptions(std::string opt) {
  if (opt.size() == 1) {
    return FormatOptions(opt[0]);
  }
  return opt;
}

static void CSVSniffFunction(ClientContext& context, TableFunctionInput& data_p,
                             DataChunk& output) {
  auto& global_state = downCast<CSVSniffGlobalState>(*data_p.global_state);
  // Are we done?
  if (global_state.done) {
    return;
  }
  const CSVSniffFunctionData& data =
    downCast<CSVSniffFunctionData>(*data_p.bind_data);

  auto& fs = FileSystem::GetFileSystem(context);
  auto files = fs.GlobFiles(data.path, FileGlobOptions::DISALLOW_EMPTY);
  if (files.size() > 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("sniff_csv does not operate on more than one file yet"));
  }

  // We must run the sniffer.
  auto sniffer_options = data.options;
  sniffer_options.file_path = files[0].path;

  auto buffer_manager = CSVBufferManager::Open(
    context, sniffer_options, sniffer_options.file_path, false);
  MultiFileOptions file_options;
  CSVSniffer sniffer(sniffer_options, file_options, buffer_manager);
  auto sniffer_result = sniffer.SniffCSV(data.force_match);
  if (sniffer.EmptyOrOnlyHeader()) {
    const auto types = sniffer_options.TypesByName(sniffer_result.names);
    for (idx_t i = 0; i < sniffer_result.return_types.size(); i++) {
      if (sniffer_options.sql_types_per_column.empty()
            ? i < sniffer_options.sql_type_list.size()
            : types[i].IsValid()) {
        continue;
      }
      // we default to varchar if all files are empty or only have a header
      // after all the sniffing
      sniffer_result.return_types[i] = LogicalType::VARCHAR;
    }
  }
  for (auto& type : sniffer_result.return_types) {
    if (type.id() == LogicalTypeId::SQLNULL) {
      type = LogicalType::VARCHAR;
    }
  }
  constexpr std::string_view separator = ", ";
  // Set output (called after all Appends below)

  // 1. Delimiter
  output.data[0].Append(
    Value(sniffer_options.dialect_options.state_machine_options.delimiter
            .FormatValue()));
  // 2. Quote
  output.data[1].Append(Value(
    sniffer_options.dialect_options.state_machine_options.quote.FormatValue()));
  // 3. Escape
  output.data[2].Append(Value(sniffer_options.dialect_options
                                .state_machine_options.escape.FormatValue()));
  // 4. NewLine Delimiter
  auto new_line_identifier = sniffer_options.NewLineIdentifierToString();
  output.data[3].Append(Value(new_line_identifier));
  // 5. Comment
  output.data[4].Append(Value(sniffer_options.dialect_options
                                .state_machine_options.comment.FormatValue()));
  // 6. Skip Rows
  output.data[5].Append(Value::UINTEGER(NumericCast<uint32_t>(
    sniffer_options.dialect_options.skip_rows.GetValue())));
  // 7. Has Header
  auto has_header =
    Value::BOOLEAN(sniffer_options.dialect_options.header.GetValue());
  output.data[6].Append(has_header);
  // 8. List<Struct<Column-Name:Types>> {'col1': 'INTEGER', 'col2': 'VARCHAR'}
  std::vector<Value> values;
  values.reserve(sniffer_result.return_types.size());
  std::string columns = "{";
  for (idx_t i = 0; i < sniffer_result.return_types.size(); i++) {
    auto type_name = sniffer_result.return_types[i].ToString();
    absl::StrAppend(&columns, i > 0 ? separator : "", "'",
                    sniffer_result.names[i].GetIdentifierName(), "': '",
                    type_name, "'");
    child_list_t<Value> struct_children{{"name", sniffer_result.names[i]},
                                        {"type", {std::move(type_name)}}};
    values.emplace_back(Value::STRUCT(std::move(struct_children)));
  }
  columns += "}";
  output.data[7].Append(Value::LIST(std::move(values)));
  // 9. Date Format
  const auto& date_format =
    sniffer_options.dialect_options.date_format[LogicalType::DATE].GetValue();
  const bool has_date = absl::c_any_of(
    sniffer_result.return_types,
    [](const LogicalType& type) { return type.id() == LogicalTypeId::DATE; });
  if (!date_format.Empty()) {
    output.data[8].Append(Value(date_format.format_specifier));
  } else {
    // Must be ISO 8601
    output.data[8].Append(has_date ? Value("%Y-%m-%d") : Value(nullptr));
  }

  // 10. Timestamp Format
  const auto& timestamp_format =
    sniffer_options.dialect_options.date_format[LogicalType::TIMESTAMP]
      .GetValue();
  if (!timestamp_format.Empty()) {
    output.data[9].Append(Value(timestamp_format.format_specifier));
  } else {
    output.data[9].Append(Value(nullptr));
  }

  // 11. The Extra User Arguments
  if (data.options.user_defined_parameters.empty()) {
    output.data[10].Append(Value());
  } else {
    output.data[10].Append(Value(data.options.GetUserDefinedParameters()));
  }

  // 12. csv_read string
  // Base, Path and auto_detect=false
  auto& state_machine_options =
    sniffer_options.dialect_options.state_machine_options;
  // 10.1. Delimiter
  const bool print_delimiter = !state_machine_options.delimiter.IsSetByUser();
  // 11.2. Quote
  const bool print_quote = !state_machine_options.quote.IsSetByUser();
  // 11.3. Escape
  const bool print_escape = !state_machine_options.escape.IsSetByUser();
  // 11.4. NewLine Delimiter
  const bool print_new_line = !state_machine_options.new_line.IsSetByUser() &&
                              new_line_identifier != "mix";
  // 11.5. Skip Rows
  const bool print_skip =
    !sniffer_options.dialect_options.skip_rows.IsSetByUser();
  // 11.6. Comment
  const bool print_comment = !state_machine_options.comment.IsSetByUser();
  // 11.7. Has Header
  const bool print_header =
    !sniffer_options.dialect_options.header.IsSetByUser();
  // 11.9. Date Format
  const bool date_format_unset =
    !sniffer_options.dialect_options.date_format[LogicalType::DATE]
       .IsSetByUser();
  const bool print_date_format =
    date_format_unset && !date_format.format_specifier.empty();
  // Must be ISO 8601
  const bool print_iso_date =
    date_format_unset && date_format.format_specifier.empty() && has_date;
  // 11.10. Timestamp Format
  const bool print_timestamp_format =
    !sniffer_options.dialect_options.date_format[LogicalType::TIMESTAMP]
       .IsSetByUser() &&
    !timestamp_format.format_specifier.empty();
  // 11.11 User Arguments
  const bool print_user_arguments =
    !data.options.user_defined_parameters.empty();
  // 11.8. column={'col1': 'INTEGER', 'col2': 'VARCHAR'}
  output.data[11].Append(Value(absl::StrCat(
    "FROM read_csv('", files[0].path, "'", separator, "auto_detect=false",
    separator, print_delimiter ? "delim='" : "",
    print_delimiter ? FormatOptions(state_machine_options.delimiter.GetValue())
                    : std::string(),
    print_delimiter ? "'" : "", print_delimiter ? separator : "",
    print_quote ? "quote='" : "",
    print_quote ? FormatOptions(state_machine_options.quote.GetValue())
                : std::string(),
    print_quote ? "'" : "", print_quote ? separator : "",
    print_escape ? "escape='" : "",
    print_escape ? FormatOptions(state_machine_options.escape.GetValue())
                 : std::string(),
    print_escape ? "'" : "", print_escape ? separator : "",
    print_new_line ? "new_line='" : "",
    print_new_line ? new_line_identifier : std::string_view{},
    print_new_line ? "'" : "", print_new_line ? separator : "",
    print_skip ? "skip=" : "",
    print_skip
      ? absl::StrCat(sniffer_options.dialect_options.skip_rows.GetValue())
      : std::string_view(),
    print_skip ? separator : "", print_comment ? "comment='" : "",
    print_comment ? FormatOptions(state_machine_options.comment.GetValue())
                  : std::string(),
    print_comment ? "'" : "", print_comment ? separator : "",
    print_header ? "header=" : "",
    print_header ? has_header.ToString() : std::string(),
    print_header ? separator : "", "columns=", columns,
    print_date_format || print_iso_date ? separator : "",
    print_date_format ? "dateformat='"
    : print_iso_date  ? "dateformat='%Y-%m-%d'"
                      : "",
    print_date_format ? date_format.format_specifier : std::string_view{},
    print_date_format ? "'" : "", print_timestamp_format ? separator : "",
    print_timestamp_format ? "timestampformat='" : "",
    print_timestamp_format ? timestamp_format.format_specifier
                           : std::string_view{},
    print_timestamp_format ? "'" : "", print_user_arguments ? separator : "",
    print_user_arguments ? data.options.GetUserDefinedParameters()
                         : std::string(),
    ");")));
  global_state.done = true;
}

void CSVSnifferFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunction csv_sniffer(
    "sniff_csv",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    CSVSniffFunction, CSVSniffBind, CSVSniffInitGlobal);
  // Accept same options as the actual csv reader
  ReadCSVTableFunction::ReadCSVAddNamedParameters(csv_sniffer);
  MultiFileReader::AddParameters(csv_sniffer);
  csv_sniffer.GetSignature().ExtendTypedKwargs([](TypedKwargs& options) {
    options.Add("force_match", LogicalType::BOOLEAN);
  });
  set.AddFunction(csv_sniffer);
}

}  // namespace duckdb

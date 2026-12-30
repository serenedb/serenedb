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

static std::string QuotedMark(std::string_view mark) {
  if (mark == "'") {
    return "''''";
  }
  return absl::StrCat("'", mark == std::string_view{"\0", 1} ? "" : mark, "'");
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

  const auto& dialect = sniffer_options.dialect_options;
  const auto& marks = dialect.state_machine_options;
  // 1. Delimiter
  output.data[0].Append(Value(marks.delimiter.FormatValue()));
  // 2. Quote
  output.data[1].Append(Value(marks.quote.FormatValue()));
  // 3. Escape
  output.data[2].Append(Value(marks.escape.FormatValue()));
  // 4. NewLine Delimiter
  auto new_line_identifier = sniffer_options.NewLineIdentifierToString();
  output.data[3].Append(Value(new_line_identifier));
  // 5. Comment
  output.data[4].Append(Value(marks.comment.FormatValue()));
  // 6. Skip Rows
  output.data[5].Append(
    Value::UINTEGER(NumericCast<uint32_t>(dialect.skip_rows.GetValue())));
  // 7. Has Header
  auto has_header = Value::BOOLEAN(dialect.header.GetValue());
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
  columns += '}';
  output.data[7].Append(Value::LIST(std::move(values)));
  // 9. Date Format
  const auto& date_option = dialect.date_format.at(LogicalType::DATE);
  const auto& date_format = date_option.GetValue();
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
  const auto& timestamp_option = dialect.date_format.at(LogicalType::TIMESTAMP);
  const auto& timestamp_format = timestamp_option.GetValue();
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
  auto prompt = absl::StrCat("FROM read_csv('", files[0].path, "'", separator,
                             "auto_detect=false", separator);
  const auto add = [&](std::string_view name, const auto& option,
                       std::string_view value) {
    if (!option.IsSetByUser()) {
      absl::StrAppend(&prompt, name, "=", value, separator);
    }
  };
  const auto add_mark = [&](std::string_view name,
                            const CSVOption<char>& option) {
    add(name, option, QuotedMark({&option.GetValue(), 1}));
  };
  add("delim", marks.delimiter, QuotedMark(marks.delimiter.GetValue()));
  add_mark("quote", marks.quote);
  add_mark("escape", marks.escape);
  if (new_line_identifier != "mix") {
    add("new_line", marks.new_line, QuotedMark(new_line_identifier));
  }
  add("skip", dialect.skip_rows, absl::StrCat(dialect.skip_rows.GetValue()));
  add_mark("comment", marks.comment);
  add("header", dialect.header, has_header.ToString());
  absl::StrAppend(&prompt, "columns=", columns);
  if (!date_option.IsSetByUser()) {
    // Without a format it must be ISO 8601
    const auto format = date_format.format_specifier.empty() && has_date
                          ? std::string_view{"%Y-%m-%d"}
                          : date_format.format_specifier;
    if (!format.empty()) {
      absl::StrAppend(&prompt, separator, "dateformat='", format, "'");
    }
  }
  if (!timestamp_option.IsSetByUser() &&
      !timestamp_format.format_specifier.empty()) {
    absl::StrAppend(&prompt, separator, "timestampformat='",
                    timestamp_format.format_specifier, "'");
  }
  if (!data.options.user_defined_parameters.empty()) {
    absl::StrAppend(&prompt, separator,
                    data.options.GetUserDefinedParameters());
  }
  prompt += ");";
  output.data[11].Append(Value(std::move(prompt)));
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

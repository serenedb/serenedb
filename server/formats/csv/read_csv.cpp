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

#include "server/formats/csv/read_csv.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <limits>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/csv/reader/error.hpp"
#include "server/formats/csv/reader/file_scanner.hpp"
#include "server/formats/csv/reader/schema.hpp"
#include "server/formats/csv/rejects_table.hpp"
#include "server/formats/csv/sniffer/schema_discovery.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/multi_file/union_by_name.hpp"
#include "server/function/set.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {

std::unique_ptr<CSVFileHandle> ReadCSV::OpenCSV(const OpenFileInfo& file,
                                                const CSVReaderOptions& options,
                                                ClientContext& context) {
  return CSVFileHandle::OpenFile(context, file, options,
                                 CachingMode::CACHE_REMOTE_ONLY);
}

void BaseCSVData::Validate(CSVReaderOptions& options) {
  const auto& state = options.dialect_options.state_machine_options;
  CopyOptionView view;
  view.delimiter = state.delimiter.GetValue();
  view.quote = state.quote.GetValue();
  view.escape = state.escape.GetValue();
  view.comment = state.comment.GetValue();
  view.nulls = &options.null_str;
  view.thousands = options.thousands_separator;
  view.decimal_separator = options.decimal_separator;
  view.escape_sequences = options.escape_sequences;
  view.strict_mode = state.strict_mode.GetValue();
  view.compression = &options.compression;
  CheckCopyOptions(CopyDialect::ForDuckDB(), view);
}

ReadCSVData::ReadCSVData() {}

void ReadCSVTableFunction::ReadCSVAddNamedParameters(
  TableFunction& table_function) {
  // the reader keeps the default of every option in CSVReaderOptions - an
  // option the call leaves out is not passed
  table_function.GetSignature().WithTypedKwargs(
    "options", [](TypedKwargs& options) {
      options.Add("sep", LogicalType::VARCHAR)
        .Add("delim", LogicalType::VARCHAR)
        .Add("separator", LogicalType::VARCHAR)
        .Add("delimiter", LogicalType::VARCHAR)
        .Add("null", LogicalType::ANY)
        .Add("date_format", LogicalType::VARCHAR)
        .Add("timestamp_format", LogicalType::VARCHAR)
        .Add("quote", LogicalType::VARCHAR)
        .Add("new_line", LogicalType::VARCHAR)
        .Add("escape", LogicalType::VARCHAR)
        .Add("nullstr", LogicalType::ANY)
        .Add("columns", LogicalType::ANY)
        .Add("auto_type_candidates", LogicalType::ANY)
        .Add("header", LogicalType::BOOLEAN)
        .Add("auto_detect", LogicalType::BOOLEAN)
        .Add("sample_size", LogicalType::BIGINT)
        .Add("all_varchar", LogicalType::BOOLEAN)
        .Add("dateformat", LogicalType::VARCHAR)
        .Add("timestampformat", LogicalType::VARCHAR)
        .Add("normalize_names", LogicalType::BOOLEAN)
        .Add("compression", LogicalType::VARCHAR)
        .Add("skip", LogicalType::BIGINT)
        .Add("max_line_size", LogicalType::BIGINT)
        .Add("maximum_line_size", LogicalType::BIGINT)
        .Add("ignore_errors", LogicalType::BOOLEAN)
        .Add("store_rejects", LogicalType::BOOLEAN)
        .Add("rejects_table", LogicalType::VARCHAR)
        .Add("rejects_scan", LogicalType::VARCHAR)
        .Add("rejects_limit", LogicalType::BIGINT)
        .Add("rejects_line_size_limit", LogicalType::BIGINT)
        .Add("force_not_null", LogicalType::LIST(LogicalType::VARCHAR))
        .Add("force_null", LogicalType::LIST(LogicalType::VARCHAR))
        .Add("escape_sequences", LogicalType::BOOLEAN)
        .Add("buffer_size", LogicalType::BIGINT)
        .Add("decimal_separator", LogicalType::VARCHAR)
        .Add("parallel", LogicalType::BOOLEAN)
        .Add("rendering", LogicalType::VARCHAR)
        .Add("null_padding", LogicalType::BOOLEAN)
        .Add("allow_quoted_nulls", LogicalType::BOOLEAN)
        .Add("column_types", LogicalType::ANY)
        .Add("dtypes", LogicalType::ANY)
        .Add("types", LogicalType::ANY)
        .Add("names", LogicalType::LIST(LogicalType::VARCHAR))
        .Add("column_names", LogicalType::LIST(LogicalType::VARCHAR))
        .Add("comment", LogicalType::VARCHAR)
        .Add("encoding", LogicalType::VARCHAR)
        .Add("utf8_validation", LogicalType::VARCHAR)
        .Add("strict_mode", LogicalType::BOOLEAN)
        .Add("thousands", LogicalType::VARCHAR)
        .Add("files_to_sniff", LogicalType::BIGINT);
    });
}

static void CSVReaderSerialize(Serializer& serializer,
                               const optional_ptr<FunctionData> bind_data_p,
                               const BoundTableFunction& function) {
  throw NotImplementedException("CSVReaderSerialize not implemented");
}

static bool ColumnTypeWasSpecified(const MultiFileBindData& bind_data,
                                   idx_t idx) {
  const auto* file_bind_data =
    TableFunctionMultiFileData::FileBindData(bind_data);
  if (!file_bind_data) {
    return false;
  }
  auto& options = downCast<ReadCSVData>(*file_bind_data).options;
  if (options.columns_set) {
    return true;
  }
  if (options.sql_types_per_column.empty()) {
    return idx < options.sql_type_list.size();
  }
  return options.sql_types_per_column.contains(bind_data.columns[idx].name);
}

static bool PushdownProjectionExpression(
  ClientContext& context, const TableFunctionProjectionExpressionInput& input) {
  if (!BoundCastExpression::IsCast(input.expr)) {
    return false;
  }
  const auto& cast = downCast<BoundFunctionExpression>(input.expr);
  const auto& target_type = cast.GetReturnType();
  auto& bind_data = downCast<MultiFileBindData>(*input.get.bind_data);
  const idx_t idx =
    input.get.GetColumnIds()[input.column_index].GetPrimaryIndex();
  // Hive-partition and filename columns are produced from the file path by
  // separate finalize expressions, not parsed from the file. Retyping them
  // here would desync those expressions, so leave the cast in place.
  // See test/sql/copy/csv/csv_hive.test
  for (const auto& partition :
       bind_data.reader_bind.hive_partitioning_indexes) {
    if (partition.index == idx) {
      return false;
    }
  }
  if (bind_data.reader_bind.filename_idx.IsValid() &&
      bind_data.reader_bind.filename_idx.GetIndex() == idx) {
    return false;
  }
  if (ColumnTypeWasSpecified(bind_data, idx)) {
    return false;
  }
  TableFunctionMultiFileWrapper::SetColumnType(bind_data, idx, target_type);
  return true;
}

static std::unique_ptr<FunctionData> ReadCSVBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  for (auto option : {"store_rejects", "rejects_table", "rejects_scan"}) {
    if (input.named_parameters.contains(Identifier(option))) {
      input.table_function.stability.reset();
    }
  }
  return TableFunctionMultiFileWrapper::MultiFileBind(context, input,
                                                      return_types, names);
}

TableFunction ReadCSVTableFunction::GetFunction() {
  // the multi-file CSV reader is the single-file CSV reader wrapped into a
  // multi-file function
  auto read_csv = ReadCSVTableFunction::GetMultiFileFunction("read_csv");
  read_csv.bind = ReadCSVBind;
  read_csv.serialize = CSVReaderSerialize;
  read_csv.projection_expression_pushdown = PushdownProjectionExpression;
  return read_csv;
}

TableFunction ReadCSVTableFunction::GetAutoFunction() {
  auto read_csv_auto = ReadCSVTableFunction::GetFunction();
  read_csv_auto.SetName("read_csv_auto");
  return read_csv_auto;
}

void ReadCSVTableFunction::RegisterFunction(BuiltinFunctions& set) {
  set.AddFunction(
    MultiFileReader::CreateFunctionSet(ReadCSVTableFunction::GetFunction()));
  set.AddFunction(MultiFileReader::CreateFunctionSet(
    ReadCSVTableFunction::GetAutoFunction()));
  // the single-file CSV reader that read_csv is built on
  TableFunctionSet single_file_set("read_single_csv_file");
  single_file_set.AddFunction(ReadCSVTableFunction::GetSingleFileFunction());
  set.AddFunction(std::move(single_file_set));
}

void RegisterReadFunctions(BuiltinFunctions& builtins) {
  ReadCSVTableFunction::RegisterFunction(builtins);
}

}  // namespace duckdb

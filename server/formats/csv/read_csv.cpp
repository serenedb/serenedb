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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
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

void ReadCSVTableFunction::ReadCSVAddNamedParameters(
  TableFunction& table_function) {
  // the reader keeps the default of every option in CSVReaderOptions - an
  // option the call leaves out is not passed
  table_function.GetSignature().WithTypedKwargs(
    "options", [](TypedKwargs& options) {
      for (const auto& option : CsvOptions()) {
        if (option.uses & CsvOption::READ_CSV) {
          options.Add(option.name, option.type == LogicalTypeId::LIST
                                     ? LogicalType::LIST(LogicalType::VARCHAR)
                                     : LogicalType{option.type});
        }
      }
      options.Add("columns", LogicalType::ANY)
        .Add("auto_type_candidates", LogicalType::ANY)
        .Add("all_varchar", LogicalType::BOOLEAN)
        .Add("normalize_names", LogicalType::BOOLEAN)
        .Add("column_types", LogicalType::ANY)
        .Add("dtypes", LogicalType::ANY)
        .Add("types", LogicalType::ANY)
        .Add("names", LogicalType::LIST(LogicalType::VARCHAR))
        .Add("column_names", LogicalType::LIST(LogicalType::VARCHAR))
        .Add("files_to_sniff", LogicalType::BIGINT);
    });
}

static void CSVReaderSerialize(Serializer& serializer,
                               const optional_ptr<FunctionData> bind_data_p,
                               const BoundTableFunction& function) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("CSVReaderSerialize not implemented"));
}

static bool ColumnTypeWasSpecified(const CSVReaderOptions& options,
                                   const MultiFileBindData& bind_data,
                                   idx_t idx) {
  if (options.columns_set) {
    return true;
  }
  if (options.sql_types_per_column.empty()) {
    return idx < options.sql_type_list.size();
  }
  return options.DeclaresType(bind_data.names, idx);
}

static bool ReadsTextAsTheCastDoes(const CSVReaderOptions* options,
                                   const MultiFileBindData& bind_data,
                                   const BoundFunctionExpression& cast) {
  if (BoundCastExpression::IsTryCast(cast)) {
    return false;
  }
  const auto detected = BoundCastExpression::SourceType(cast).id();
  const auto& target = cast.GetReturnType();
  if (detected == LogicalTypeId::VARCHAR ||
      (target.id() == LogicalTypeId::VARCHAR && !target.IsJSONType()) ||
      BoundCastExpression::GetBoundCast(cast).IsNullCast()) {
    return true;
  }
  const auto has_usual_format = [&] {
    return options && !bind_data.file_options.union_by_name &&
           options->dialect_options.date_format.at(detected).GetValue().Empty();
  };
  switch (detected) {
    case LogicalTypeId::DATE:
      return target.IsTimestamp() && has_usual_format();
    case LogicalTypeId::TIMESTAMP:
      return (target.IsTimestamp() || target.id() == LogicalTypeId::DATE ||
              target.id() == LogicalTypeId::TIME) &&
             has_usual_format();
    case LogicalTypeId::DOUBLE:
      return target.IsNumeric() && !target.IsIntegral();
    default:
      return (LogicalType::IsIntegral(detected) ||
              detected == LogicalTypeId::BIGNUM) &&
             (target.IsNumeric() || target.id() == LogicalTypeId::BIGNUM);
  }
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
  if (bind_data.reader_bind.IsPathColumn(idx)) {
    return false;
  }
  const auto* file_bind_data =
    TableFunctionMultiFileData::FileBindData(bind_data);
  const auto* options =
    file_bind_data ? &downCast<ReadCSVData>(*file_bind_data).options : nullptr;
  if ((options && ColumnTypeWasSpecified(*options, bind_data, idx)) ||
      !ReadsTextAsTheCastDoes(options, bind_data, cast)) {
    return false;
  }
  TableFunctionMultiFileWrapper::SetColumnType(bind_data, idx, target_type);
  return true;
}

static std::unique_ptr<FunctionData> ReadCSVBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  for (auto option : {"store_rejects", "rejects_table", "rejects_scan"}) {
    if (input.named_parameters.contains(option)) {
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

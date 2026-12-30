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

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/entries_by_key.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/copy/rows_writer.hpp"
#include "server/formats/csv/read_csv.hpp"
#include "server/formats/csv/sniffer/schema_discovery.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/formats/csv/writer.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/binder.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/parser/info/copy.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Bind
//===--------------------------------------------------------------------===//

namespace {

struct WriteCSVData final : public CopyRowsBindData {
  explicit WriteCSVData(const std::vector<Identifier>& names) {
    options.name_list = names;
    if (options.dialect_options.state_machine_options.escape == '\0') {
      options.dialect_options.state_machine_options.escape =
        options.dialect_options.state_machine_options.quote;
    }
  }

  std::unique_ptr<CopyRowsEncoder> MakeEncoder(
    ClientContext& context) const final;
  void WriteHeader(ClientContext&, message::Buffer& out) const final {
    if (!options.prefix.empty()) {
      message::Writer writer(out);
      writer.Write(options.prefix);
      writer.Commit(false);
    }
  }
  void WriteHeaderRows(ClientContext&, message::Buffer& out) const final {
    if (!(options.dialect_options.header.IsSetByUser() &&
          !options.dialect_options.header.GetValue())) {
      CsvEncodeHeader(Csv(), options.name_list, out);
      if (options.suffix.empty()) {
        message::Writer writer(out);
        writer.Write(writer_options->newline);
        writer.Commit(false);
      }
    }
  }
  void WriteTrailer(bool, message::Buffer& out) const final {
    if (!options.suffix.empty()) {
      message::Writer writer(out);
      writer.Write(options.suffix);
      writer.Commit(false);
    }
  }
  FileCompressionType Compression() const final { return options.compression; }
  std::optional<int64_t> CompressionLevel() const final {
    return options.compression_level;
  }
  std::string_view RowSeparator() const final {
    return options.suffix.empty() ? std::string_view()
                                  : std::string_view(writer_options->newline);
  }

  CsvEncoding Csv() const { return writer_options->Encoding(options); }

  CSVReaderOptions options;
  std::unique_ptr<CSVWriterOptions> writer_options;
  std::vector<std::unique_ptr<Expression>> cast_expressions;
};

class CSVCopyEncoder final : public CopyRowsEncoder {
 public:
  CSVCopyEncoder(ClientContext& context, const WriteCSVData& bind)
    : zone(context.TimeZone()),
      encoding(bind.Csv()),
      executor(context, bind.cast_expressions) {
    encoding.zone = zone.get();
    std::vector<LogicalType> types;
    for (auto& expression : bind.cast_expressions) {
      types.push_back(expression->GetReturnType());
    }
    cast_chunk.Initialize(Allocator::Get(context), types);
  }

  void Encode(DataChunk& chunk, message::Buffer& out) final {
    cast_chunk.Reset();
    executor.Execute(chunk, cast_chunk);
    CsvEncodeChunk(encoding, cast_chunk, out, false, scratch);
  }

 private:
  std::shared_ptr<const TimestampTzZone> zone;
  CsvEncoding encoding;
  ExpressionExecutor executor;
  DataChunk cast_chunk;
  CsvEncodeScratch scratch;
};

std::unique_ptr<CopyRowsEncoder> WriteCSVData::MakeEncoder(
  ClientContext& context) const {
  return std::make_unique<CSVCopyEncoder>(context, *this);
}

}  // namespace

void BaseCSVData::Validate(CSVReaderOptions& options) {
  const auto& state = options.dialect_options.state_machine_options;
  CopyOptionView view;
  view.delimiter = state.delimiter.GetValue();
  view.quote = state.quote.GetValue();
  view.escape = state.escape.GetValue();
  view.comment = state.comment.GetValue();
  view.nulls = &options.null_str;
  view.header = options.dialect_options.header.GetValue();
  view.prefix = options.prefix;
  view.suffix = options.suffix;
  view.thousands = options.thousands_separator;
  view.decimal_separator = options.decimal_separator;
  view.escape_sequences = options.escape_sequences;
  view.strict_mode = state.strict_mode.GetValue();
  view.compression = &options.compression;
  view.compression_level = options.compression_level;
  CheckCopyOptions(CopyDialect::ForDuckDB(true), view);
}

static std::vector<std::unique_ptr<Expression>> CreateCastExpressions(
  WriteCSVData& bind_data, ClientContext& context,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  auto& formats = bind_data.options.write_date_format;
  const auto format = [&](LogicalTypeId id) {
    const auto& value = formats[id];
    return value.IsNull() ? std::string_view()
                          : std::string_view(StringValue::Get(value));
  };
  const auto date_format = format(LogicalTypeId::DATE);
  const auto timestamp_format = format(LogicalTypeId::TIMESTAMP);

  std::vector<std::unique_ptr<Expression>> expressions;
  for (idx_t i = 0; i < sql_types.size(); i++) {
    auto& type = sql_types[i];
    std::unique_ptr<Expression> expr =
      std::make_unique<BoundReferenceExpression>(names[i], type, i);
    if (auto formatted =
          BindCopyTimeFormat(context, expr, date_format, timestamp_format)) {
      expr = std::move(formatted);
    } else if (ValueTextColumn::Supports(type)) {
      expressions.push_back(std::move(expr));
      continue;
    }
    expressions.push_back(BoundCastExpression::AddCastToType(
      context, std::move(expr), LogicalType::VARCHAR));
  }

  return expressions;
}

static std::unique_ptr<FunctionData> WriteCSVBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  auto bind_data = std::make_unique<WriteCSVData>(names);

  // check all the options in the copy info
  for (const auto* option : irs::containers::EntriesByKey(input.info.options)) {
    bind_data->options.SetWriteOption(option->first,
                                      ConvertVectorToValue(option->second));
  }
  // verify the parsed options
  if (bind_data->options.force_quote.empty()) {
    // no FORCE_QUOTE specified: initialize to false
    bind_data->options.force_quote.resize(names.size(), false);
  }
  BaseCSVData::Validate(bind_data->options);
  bind_data->writer_options =
    std::make_unique<CSVWriterOptions>(bind_data->options);
  if (bind_data->options.suffix.empty()) {
    bind_data->writer_options->newline_writing_mode =
      CSVNewLineMode::WRITE_AFTER;
  }

  AppendCompressionExtension(input.file_extension,
                             bind_data->options.compression);

  auto expressions =
    CreateCastExpressions(*bind_data, context, names, sql_types);
  bind_data->cast_expressions = std::move(expressions);

  return std::move(bind_data);
}

static void CSVListCopyOptions(ClientContext& context,
                               CopyOptionsInput& input) {
  auto& copy_options = input.options;
  copy_options["auto_detect"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["sample_size"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::READ_ONLY);
  copy_options["skip"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::READ_ONLY);
  copy_options["max_line_size"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::READ_ONLY);
  copy_options["maximum_line_size"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::READ_ONLY);
  copy_options["ignore_errors"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["buffer_size"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::READ_ONLY);
  copy_options["decimal_separator"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  copy_options["null_padding"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["parallel"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["allow_quoted_nulls"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["store_rejects"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["force_not_null"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  copy_options["rejects_table"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  copy_options["rejects_scan"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  copy_options["rejects_limit"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::READ_ONLY);
  copy_options["encoding"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);
  copy_options["thousands"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_ONLY);

  copy_options["force_quote"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  copy_options["prefix"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  copy_options["suffix"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  copy_options["compression_level"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::WRITE_ONLY);

  copy_options["new_line"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["date_format"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["dateformat"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["timestamp_format"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["timestampformat"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["quote"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["comment"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["delim"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["delimiter"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["sep"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["separator"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["escape"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["header"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_WRITE);
  copy_options["nullstr"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_WRITE);
  copy_options["null"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_WRITE);
  copy_options["compression"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["strict_mode"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_WRITE);
}

void CSVCopyFunction::RegisterFunction(BuiltinFunctions& set) {
  CopyFunction info("csv");
  info.copy_to_bind = WriteCSVBind;
  info.copy_options = CSVListCopyOptions;
  SetCopyRowsCallbacks(info);

  info.copy_from_bind = TableFunctionMultiFileWrapper::MultiFileBindCopy;
  info.copy_from_function = ReadCSVTableFunction::GetFunction();

  info.extension = "csv";

  set.AddFunction(info);
}

}  // namespace duckdb

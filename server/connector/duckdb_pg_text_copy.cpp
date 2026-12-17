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

#include "connector/duckdb_pg_text_copy.h"

#include <absl/strings/str_cat.h>

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_transaction.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/formats/copy_encoding.hpp>
#include <iresearch/formats/copy_from.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/copy_function.hpp>
#include <iresearch/function/table/read_csv.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_data/create_copy_function_info.hpp>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "connector/copy_to_file.h"
#include "connector/duckdb_copy_filesystem.h"
#include "pg/connection_context.h"
#include "server/utils/message_buffer.h"

namespace sdb::connector {
namespace {

irs::pg::SerializationContext TextCopyContext(
  duckdb::ClientContext& context, const duckdb::CopyFormatOptions& options,
  size_t columns) {
  irs::pg::SerializationContext ctx;
  irs::pg::FillContext(ConnectionContext::Get(context), ctx);
  SetCopyFormat(ctx, options, columns);
  return ctx;
}

class PgTextCopyBindData final : public sdb::connector::PgCopyRowsBindData {
 public:
  PgTextCopyBindData(std::vector<duckdb::LogicalType> types,
                     duckdb::CopyFormatOptions options,
                     std::vector<duckdb::Identifier> names,
                     std::vector<irs::pg::VarFormat> formats)
    : _sql_types{std::move(types)},
      _options{std::move(options)},
      _names{std::move(names)},
      _formats{std::move(formats)} {}

  std::unique_ptr<duckdb::CopyRowsEncoder> MakeEncoder(
    duckdb::ClientContext& context) const final {
    return std::make_unique<PgCopyEncoder>(
      TextCopyContext(context, _options, _sql_types.size()), _sql_types,
      _formats, irs::pg::RowShape{.delimited = true}, !_options.suffix.empty());
  }

  void WriteHeader(duckdb::ClientContext& context,
                   message::Buffer& out) const final {
    message::Writer writer{out};
    writer.Write(_options.prefix);
    if (_options.header) {
      auto ctx = TextCopyContext(context, _options, _sql_types.size());
      ctx.writer = &writer;
      SerializeCopyHeader(ctx, _options, _names);
    }
    writer.Commit(false);
  }

  void WriteTrailer(bool, message::Buffer& out) const final {
    message::Writer writer{out};
    writer.Write(_options.suffix);
    writer.Commit(false);
  }

  duckdb::FileCompressionType Compression() const final {
    return _options.compression;
  }

  std::optional<int64_t> CompressionLevel() const final {
    return _options.compression_level;
  }

  std::string_view RowSeparator() const final {
    return _options.suffix.empty() ? std::string_view{} : _options.new_line;
  }

  std::optional<duckdb::TextEncoding> Encoding() const final {
    return duckdb::CopyOutputEncoding(_options.encoding);
  }

 private:
  std::vector<duckdb::LogicalType> _sql_types;
  duckdb::CopyFormatOptions _options;
  std::vector<duckdb::Identifier> _names;
  std::vector<irs::pg::VarFormat> _formats;
};

template<duckdb::CopyFormat Format>
std::unique_ptr<duckdb::FunctionData> BindCopyTo(
  duckdb::ClientContext&, duckdb::CopyFunctionBindInput& input,
  const std::vector<duckdb::Identifier>& names,
  const std::vector<duckdb::LogicalType>& sql_types) {
  auto options =
    duckdb::ParseCopyFormatOptions(Format, false, input.info.options);
  duckdb::CheckCopyFormatOptions(options, false);
  duckdb::AppendCompressionExtension(input.file_extension, options.compression);
  auto formats = CopyFieldFormats(options, input.info, names);
  return std::make_unique<PgTextCopyBindData>(
    sql_types, std::move(options), input.query_names, std::move(formats));
}

template<duckdb::CopyFormat Format>
std::vector<std::unique_ptr<duckdb::Expression>> SelectCopyTo(
  duckdb::CopyToSelectInput& input) {
  const auto options =
    duckdb::ParseCopyFormatOptions(Format, false, input.options);
  return CopyToSelect(input, options.date_format, options.timestamp_format,
                      options.rendering);
}

template<duckdb::CopyFormat Format>
std::unique_ptr<duckdb::FunctionData> BindCopyFrom(
  duckdb::ClientContext& context, duckdb::CopyFromFunctionBindInput& input,
  std::vector<duckdb::Identifier>& expected_names,
  std::vector<duckdb::LogicalType>& expected_types) {
  const bool end_marker_stripped =
    input.info.file_path == kDevStdin &&
    ConnectionContext::Get(context).GetSideChannel<irs::pg::CopyInBatches>();
  return duckdb::PostgresCopyFromBind(context, input, expected_names,
                                      expected_types, Format,
                                      end_marker_stripped);
}

template<duckdb::CopyFormat Format>
duckdb::CopyFunction MakeCopyFunction(const char* name) {
  duckdb::CopyFunction function{name};
  function.extension = name;
  function.copy_to_bind = BindCopyTo<Format>;
  function.copy_to_select = SelectCopyTo<Format>;
  duckdb::SetCopyRowsCallbacks(function);
  function.copy_from_bind = BindCopyFrom<Format>;
  function.copy_from_function = duckdb::ReadCSVTableFunction::GetFunction();
  return function;
}

}  // namespace

void SetCopyFormat(irs::pg::SerializationContext& context,
                   const duckdb::CopyFormatOptions& options, size_t columns) {
  if (options.format == duckdb::CopyFormat::CSV) {
    irs::pg::SetCopyCsv(context, options.delimiter, options.quote,
                        options.escape, options.null_str, options.new_line,
                        columns == 1);
  } else {
    irs::pg::SetCopyText(context, options.delimiter, options.null_str);
  }
}

std::vector<irs::pg::VarFormat> CopyFieldFormats(
  const duckdb::CopyFormatOptions& options, const duckdb::CopyInfo& info,
  const std::vector<duckdb::Identifier>& names) {
  if (options.format == duckdb::CopyFormat::TEXT) {
    return std::vector<irs::pg::VarFormat>(names.size(),
                                           irs::pg::VarFormat::CopyText);
  }
  if (info.select_list.empty()) {
    for (const auto& name : options.force_quote.names) {
      if (duckdb::FindCopyColumn(names, name).IsValid()) {
        continue;
      }
      const auto& relation = info.GetQualifiedName().Name().GetIdentifierName();
      if (relation.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("column \"", name, "\" does not exist"));
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("column \"", name, "\" of relation \"", relation,
                              "\" does not exist"));
    }
  }
  const auto quoted =
    duckdb::CopyColumnMask(options.force_quote, names, "FORCE_QUOTE",
                           duckdb::CopyDialectKind::PG_COPY);
  std::vector<irs::pg::VarFormat> formats(names.size(),
                                          irs::pg::VarFormat::CopyCsv);
  for (size_t column = 0; column < quoted.size(); ++column) {
    if (quoted[column]) {
      formats[column] = irs::pg::VarFormat::CopyCsvQuoted;
    }
  }
  return formats;
}

void SerializeCopyHeader(irs::pg::SerializationContext& context,
                         const duckdb::CopyFormatOptions& options,
                         std::span<const duckdb::Identifier> names) {
  if (options.format == duckdb::CopyFormat::CSV) {
    irs::pg::SerializeCopyCsvHeader(context, names);
  } else {
    irs::pg::SerializeCopyTextHeader(context, names);
  }
}

std::vector<std::string> CopyNames(std::span<const duckdb::Identifier> names) {
  std::vector<std::string> result;
  result.reserve(names.size());
  for (const auto& name : names) {
    result.push_back(name.GetIdentifierName());
  }
  return result;
}

void RegisterPgTextCopyFunctions(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader(db);
  loader.AddFunction(MakeCopyFunction<duckdb::CopyFormat::TEXT>("text"));

  auto& catalog = duckdb::Catalog::GetSystemCatalog(db);
  auto transaction = duckdb::CatalogTransaction::GetSystemTransaction(db);
  duckdb::CreateCopyFunctionInfo info{
    MakeCopyFunction<duckdb::CopyFormat::CSV>("csv")};
  info.on_conflict = duckdb::OnCreateConflict::REPLACE_ON_CONFLICT;
  info.SetQualifiedName(duckdb::QualifiedName(info.GetQualifiedName().Catalog(),
                                              *catalog.GetDefaultSchema(),
                                              info.GetQualifiedName().Name()));
  catalog.CreateCopyFunction(transaction, info);
}

}  // namespace sdb::connector

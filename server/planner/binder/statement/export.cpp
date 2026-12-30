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

#include "server/parser/statement/export.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/place_script.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/statement/describe.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/formats/copy/options.hpp"
#include "server/function/copy_function.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

using sdb::catalog::Asked;
using sdb::catalog::NameSet;
using sdb::catalog::Object;

namespace {

constexpr std::string_view kSchemaFile = "schema.sql";
constexpr std::string_view kLoadFile = "load.sql";
constexpr std::array<std::string_view, 2> kScriptSettings{
  "check_function_bodies",
  "integer_division",
};
constexpr std::array<std::string_view, 1> kFloatDigits{"extra_float_digits"};
constexpr std::pair<std::string_view, std::string_view> kOnlyWritten[] = {
  {"csv", "comment"},        {"csv", "force_quote"}, {"csv", "new_line"},
  {"csv", "strict_mode"},    {"json", "encoding"},   {"arrow", "compression"},
  {"arrows", "compression"},
};
constexpr std::array<std::string_view, 3> kLineEnds{"\n", "\r", "\r\n"};

void RequireReadable(const CopyInfo& written) {
  if (written.format != "csv") {
    return;
  }
  const auto options =
    ParseCopyFormatOptions(CopyFormat::CSV, false, written.options);
  const auto unreadable = [&] -> std::string_view {
    if (options.delimiter.empty()) {
      return "an empty DELIMITER";
    }
    if (options.delimiter.find_first_of("\r\n") != std::string::npos) {
      return "a line break in DELIMITER";
    }
    if (options.quote == '\0') {
      return "an empty QUOTE";
    }
    if (options.escape == '\0') {
      return "an empty ESCAPE";
    }
    if (!options.prefix.empty() || !options.suffix.empty()) {
      return "PREFIX and SUFFIX";
    }
    if (!absl::c_contains(kLineEnds, options.new_line)) {
      return "a NEW_LINE that is no line break";
    }
    return {};
  }();
  if (!unreadable.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot export with ", unreadable),
      ERR_DETAIL("IMPORT DATABASE could not read the files back."));
  }
}

std::string PlainName(std::string_view name) {
  std::string plain{name};
  for (auto& letter : plain) {
    letter = absl::ascii_isalpha(letter) ? absl::ascii_tolower(letter) : '_';
  }
  return plain;
}

auto KeepSettings(ClientContext& context,
                  std::span<const std::string_view> names) {
  std::vector<OwnSetting> own;
  own.reserve(names.size());
  const auto& settings = context.config.user_settings;
  for (const auto name : names) {
    const auto index = Settings::IndexOf(name);
    const auto* set = settings.Find(index);
    own.emplace_back(set ? set->value : Value{}, settings.IsChosen(index));
  }
  return absl::Cleanup{[&context, names, own = std::move(own)] {
    for (size_t i = 0; i != names.size(); ++i) {
      sdb::SessionSettings::Restore(context, names[i], own[i]);
    }
  }};
}

class Exporter final {
 public:
  Exporter(ClientContext& context, const Object& place, const CopyInfo& written)
    : _context{context},
      _place{place},
      _written{written},
      _files{FileSystem::GetFileSystem(context)},
      _binder{Binder::CreateBinder(context)},
      _format{_binder->GetLookup()
                .Get(NameSet::CopyFormats,
                     Asked{.name = QualifiedName{Identifier{written.format}}})
                .As<sdb::catalog::CopyFormatDefinition>()
                .function},
      _read{Readable()} {}

  void Run() {
    const auto settings = KeepSettings(_context, kFloatDigits);
    sdb::SessionSettings::Restore(_context, kFloatDigits[0],
                                  {.value = Value::INTEGER(1)});
    const auto& directory = _written.file_path;
    const auto place = _place.header.oid;
    const auto& caller = _binder->GetLookup();
    const auto script =
      sdb::catalog::ScriptOf({caller, place}, *caller.Scope().path, place,
                             [](const Object&) { return true; });
    for (const auto* table : script.tables) {
      RequireKept(*table);
    }
    _load = script.head;
    for (const auto* table : script.tables) {
      Add(*table);
    }
    if (!_files.DirectoryExists(directory)) {
      _files.CreateDirectory(directory);
    }
    Write(kSchemaFile, absl::StrCat(script.head, script.before_rows));
    RunTogether(*_binder, std::move(_copies));
    absl::StrAppend(&_load, script.after_rows);
    Write(kLoadFile, _load);
  }

 private:
  std::unique_ptr<CopyInfo> Readable() const {
    auto read = _written.Copy();
    read->is_from = true;
    auto& options = read->options;
    if (IsCsv()) {
      if (!options.contains("delim") && !options.contains("sep") &&
          !options.contains("separator")) {
        options.try_emplace("delimiter", std::vector{Value{","}});
      }
      options.try_emplace("quote", std::vector{Value{"\""}});
    }
    for (const auto& [format, option] : kOnlyWritten) {
      if (format == _written.format) {
        options.erase(option);
      }
    }
    for (const auto& [name, option] :
         _binder->GetFullCopyOptionsList(_format, CopyOptionMode::WRITE_ONLY)) {
      if (option.mode == CopyOptionMode::WRITE_ONLY) {
        options.erase(name);
      }
    }
    return read;
  }

  bool IsCsv() const { return _written.format == "csv"; }

  std::string_view SchemaOf(const Object& table) const {
    return sdb::ConnectionContext::Get(_context)
      .View()
      .Get(table.header.parent)
      .header.name;
  }

  void RequireKept(const Object& table) const {
    if (!_format.written_type) {
      return;
    }
    const LogicalType* lost = nullptr;
    const auto is_lost = [&](const LogicalType& part) -> bool {
      const auto written =
        _format.written_type(_context, part, CopyToType::EXPORT_DATABASE);
      if (written && written->id() == LogicalTypeId::INVALID) {
        lost = &part;
      }
      return lost;
    };
    for (const auto& column :
         table.As<sdb::catalog::TableDefinition>().columns) {
      if (column.IsGenerated() ||
          !TypeVisitor::Contains(column.type, is_lost)) {
        continue;
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot export column \"", column.name, "\" of table \"",
                SchemaOf(table), ".", table.header.name, "\" with FORMAT ",
                _written.format),
        ERR_DETAIL("The file cannot hold every value of type ",
                   sdb::catalog::TypeName(_binder->GetLookup(), *lost), "."),
        ERR_HINT("Use FORMAT arrow."));
    }
  }

  void Add(const Object& table) {
    const auto& definition = table.As<sdb::catalog::TableDefinition>();
    const sdb::connector::NotNullColumns not_null{definition.constraints};
    std::vector<Identifier> columns;
    std::vector<Value> never_null;
    columns.reserve(definition.columns.size());
    for (const auto& column : definition.columns) {
      if (column.IsGenerated()) {
        continue;
      }
      columns.emplace_back(column.name);
      if (IsCsv() && not_null.Has(column.oid)) {
        never_null.emplace_back(column.name);
      }
    }
    if (columns.empty()) {
      return;
    }
    const Identifier schema{SchemaOf(table)};
    const Identifier name{table.header.name};
    const auto file = FileFor(schema, name);

    auto read = _read->Copy();
    read->table = QualifiedName{schema, name};
    read->file_path = file;
    if (columns.size() != definition.columns.size()) {
      read->select_list = columns;
    }
    if (never_null.empty()) {
      read->options.erase("force_not_null");
    } else {
      read->options.insert_or_assign("force_not_null", std::move(never_null));
    }
    absl::StrAppend(&_load, read->ToString(), "\n");

    CopyStatement copy;
    copy.info = _written.Copy();
    copy.info->table =
      QualifiedName{Identifier{_place.header.name}, schema, name};
    copy.info->file_path = file;
    copy.info->select_list = std::move(columns);
    _copies.push_back(Binder::CreateBinder(_context, _binder.get())
                        ->Bind(copy, CopyToType::EXPORT_DATABASE));
  }

  std::string FileFor(std::string_view schema, std::string_view table) {
    const auto stem = absl::StrCat(PlainName(schema), "_", PlainName(table));
    auto name = stem;
    for (uint32_t number = 1; !_taken.insert(name).second; ++number) {
      name = absl::StrCat(stem, "_", number);
    }
    return _files.JoinPath(_written.file_path,
                           absl::StrCat(name, ".", _format.extension));
  }

  void Write(std::string_view name, std::string_view text) {
    const auto path = _files.JoinPath(_written.file_path, name);
    sdb::ConnectionContext::Get(_context).CheckFileAccess(
      path, RoleCapability::WriteServerFiles);
    const auto file = _files.OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE |
              FileFlags::FILE_FLAGS_FILE_CREATE_NEW | FileLockType::WRITE_LOCK);
    file->Write(const_cast<char*>(text.data()), text.size());
    file->Close();
  }

  ClientContext& _context;
  const Object& _place;
  const CopyInfo& _written;
  FileSystem& _files;
  std::shared_ptr<Binder> _binder;
  const CopyFunction& _format;
  std::unique_ptr<CopyInfo> _read;
  std::string _load;
  std::vector<BoundStatement> _copies;
  irs::containers::FlatHashSet<std::string> _taken;
};

std::string ReadScript(ClientContext& context, FileSystem& files,
                       std::string_view directory, std::string_view name) {
  const auto path = files.JoinPath(directory, name);
  sdb::ConnectionContext::Get(context).CheckFileAccess(
    path, RoleCapability::ReadServerFiles);
  const auto file = files.OpenFile(path, FileFlags::FILE_FLAGS_READ);
  std::string text;
  text.resize_and_overwrite(file->GetFileSize(), [&](char* data, size_t size) {
    file->Read(data, size, 0);
    return size;
  });
  return text;
}

void Import(ClientContext& context, std::string_view directory) {
  auto& session = sdb::ConnectionContext::Get(context).Session();
  const sdb::catalog::CurrentPlace before{session.Place(), session.Path()};
  const auto settings = KeepSettings(context, kScriptSettings);
  auto& files = FileSystem::GetFileSystem(context);
  for (const auto name : {kSchemaFile, kLoadFile}) {
    auto parser = Parser::GetBuiltinParser();
    parser.ParseQuery(ReadScript(context, files, directory, name));
    for (auto& statement : parser.statements) {
      if (statement->type == StatementType::COPY_STATEMENT) {
        auto& info = *downCast<CopyStatement>(*statement).info;
        info.file_path =
          files.JoinPath(directory, files.ExtractName(info.file_path));
      }
      sdb::ConnectionContext::Get(context).RunNested(std::move(statement));
    }
  }
  session.Use(before);
}

}  // namespace

BoundStatement Binder::Bind(ExportStatement& statement) {
  Check(CheckAs(), sdb::catalog::StatementRule::Export).Require();
  const auto& place =
    statement.database.empty()
      ? CurrentPlace(*this)
      : GetLookup().Get(NameSet::Places, Asked{.name = statement.database});
  if (place.header.kind == sdb::catalog::Kind::Server) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot export server \"", place.header.name, "\""),
      ERR_HINT("Copy it into a database with COPY FROM DATABASE first."));
  }
  auto& info = *statement.copy;
  if (info.format == "csv" && !info.options.contains("header") &&
      !info.parsed_options.contains("header")) {
    info.options.emplace("header", std::vector{Value::BOOLEAN(true)});
  }
  BindCopyOptions(info);
  RequireReadable(info);
  info.is_format_auto_detected = false;
  return BindRun(
    *this, "EXPORT",
    [place = place.header.oid,
     copy = std::move(statement.copy)](ClientContext& context) {
      Exporter{context, sdb::ConnectionContext::Get(context).View().Get(place),
               *copy}
        .Run();
    });
}

BoundStatement Binder::Bind(ImportStatement& statement) {
  return BindRun(*this, "IMPORT",
                 [directory = statement.directory](ClientContext& context) {
                   Import(context, directory);
                 });
}

}  // namespace duckdb

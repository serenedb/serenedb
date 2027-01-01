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

#include "server/parser/statement/copy.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/path.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/url.hpp"
#include "server/formats/copy/written_file.hpp"
#include "server/function/copy_function.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/planner/binder.hpp"
#include "server/remote/iceberg/catalog/commit.hpp"
#include "server/remote/iceberg/catalog/layout.hpp"
#include "server/remote/iceberg/catalog/settings.hpp"
#include "server/remote/iceberg/catalog/statement.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/catalog/writer.hpp"
#include "server/remote/iceberg/execution/files_job.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/source.hpp"
#include "server/remote/write_files.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FileLayout;
using sdb::catalog::RemoteSink;
using sdb::remote::IcebergProperties;

constexpr std::string_view kFormatVersion = "format-version";

std::string QualifyPath(FileSystem& files, const std::string& given) {
  if (Path::FromString(given).IsRemote()) {
    return std::string{irs::url::WithoutSlashes(given)};
  }
  auto path = Path::FromString(files.ExpandPath(given));
  if (!path.IsAbsolute()) {
    path = Path::FromString(FileSystem::GetWorkingDirectory()).Join(path);
  }
  return absl::StrCat("file://", path.GetAnchor(), path.GetPath());
}

int32_t FormatFrom(const std::vector<Value>& given) {
  if (given.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("COPY option \"", kFormatVersion, "\" expects a single value"));
  }
  const auto number = given.front().DefaultTryCastAs(LogicalType::BIGINT);
  if (!number || number->IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Can't cast COPY option \"", kFormatVersion, "\" (",
                            given.front().ToString(), ") to BIGINT"));
  }
  const auto version = BigIntValue::Get(*number);
  if (version == 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Writing Iceberg tables with format-version 1 is "
                            "not supported, use 2 or 3"));
  }
  if (version < kIcebergV2 || version > MAX_ICEBERG_FORMAT_VERSION) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("\"", kFormatVersion, "\" must be 2 or 3, got ", version));
  }
  return static_cast<int32_t>(version);
}

class CopyJob final : public sdb::remote::IcebergFilesJob {
 public:
  CopyJob(std::string path,
          std::shared_ptr<const IcebergTableMetadata> metadata)
    : _path{std::move(path)}, _metadata{std::move(metadata)} {}

  std::string_view Name() const noexcept final { return "ICEBERG_COPY"; }
  InsertionOrderPreservingMap<std::string> Shown() const final {
    InsertionOrderPreservingMap<std::string> shown;
    shown["File Path"] = _path;
    return shown;
  }
  std::unique_ptr<FileLayout> Layout(ClientContext& context) const final {
    return sdb::remote::LayoutOf(context, *_metadata, false);
  }
  void Start(ClientContext& context) const final {
    auto& files = FileSystem::GetFileSystem(context);
    const auto directory = _metadata->GetMetadataPath(files);
    if (!files.DirectoryExists(directory)) {
      return;
    }
    bool taken = false;
    files.ListFiles(directory, [&](const std::string&, bool is_directory) {
      taken |= !is_directory;
    });
    if (taken) {
      ThrowTaken();
    }
  }
  std::unique_ptr<RemoteSink> Open(ClientContext& context) const final;

  [[noreturn]] void ThrowTaken() const {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_TABLE),
                    ERR_MSG("Cannot COPY to \"", _path,
                            "\": an Iceberg table already exists at this "
                            "location, and COPY ... (FORMAT ICEBERG) only "
                            "creates new tables"));
  }

 private:
  const std::string _path;
  const std::shared_ptr<const IcebergTableMetadata> _metadata;
};

class CopySink final : public RemoteSink {
 public:
  CopySink(ClientContext& context, const CopyJob& job,
           IcebergTableMetadata metadata)
    : _context{context},
      _job{job},
      _metadata{std::make_shared<IcebergTableMetadata>(std::move(metadata))} {
    _metadata->table_uuid = UUID::ToString(UUID::GenerateRandomUUID());
  }

  void Written(std::span<const std::unique_ptr<CopyToFileInfo>> written) final {
    _rows += sdb::remote::AddWrittenFiles(
      _context, *_metadata, _metadata->GetLocation(), written, _files);
  }

  uint64_t Finish() final {
    auto& files = FileSystem::GetFileSystem(_context);
    std::vector<std::string> written;
    written.reserve(_files.size() + 3);
    for (const auto& file : _files) {
      written.push_back(file.data_file.file_path);
    }
    const auto remove = [&] {
      sdb::remote::RemoveFiles(_context, "file",
                               [&](auto& removed) { removed.swap(written); });
    };
    absl::Cleanup failed = remove;
    _job.Start(_context);
    const auto directory = _metadata->GetMetadataPath(files);
    if (!FileSystem::IsRemoteFile(directory)) {
      files.CreateDirectoriesRecursive(directory);
    }
    _metadata->last_updated_ms =
      timestamp_ms_t{Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp())};
    if (!_files.empty()) {
      sdb::remote::WriteFirstSnapshot(_context, _metadata, std::move(_files),
                                      written);
    }
    const auto version = UUID::ToString(UUID::GenerateRandomUUID());
    _metadata->WriteMetadata(
      _context, written.emplace_back(files.JoinPath(
                  directory, absl::StrCat(version, ".metadata.json"))));
    std::move(failed).Cancel();
    if (!_metadata->WriteVersionHint(
          _context, files.JoinPath(directory, DEFAULT_VERSION_HINT_FILE),
          version)) {
      remove();
      _job.ThrowTaken();
    }
    return _rows;
  }

 private:
  ClientContext& _context;
  const CopyJob& _job;
  const std::shared_ptr<IcebergTableMetadata> _metadata;
  std::vector<IcebergManifestEntry> _files;
  uint64_t _rows = 0;
};

std::unique_ptr<RemoteSink> CopyJob::Open(ClientContext& context) const {
  return std::make_unique<CopySink>(context, *this, _metadata->Copy());
}

BoundStatement Plan(Binder& binder, CopyStatement& statement) {
  auto& context = binder.context;
  auto& files = FileSystem::GetFileSystem(context);
  const auto& info = *statement.info;
  auto rows = binder.Bind(*info.select_statement->Copy());

  auto format = kIcebergV2;
  IcebergProperties properties;
  for (const auto& [name, given] : info.options) {
    if (name == kFormatVersion) {
      format = FormatFrom(given);
    } else if (!given.empty()) {
      auto value = given.front().ToString();
      if (name == "write.data.path" || name == "write.metadata.path") {
        value = QualifyPath(files, value);
      }
      properties.insert_or_assign(name.GetIdentifierName(), std::move(value));
    }
  }

  auto names = rows.names;
  QueryResult::DeduplicateColumns(names);
  CreateTableInfo table;
  table.columns.reserve(names.size());
  for (size_t i = 0; i != names.size(); ++i) {
    table.columns.push_back({
      .name = std::move(names[i]),
      .type = rows.types[i],
    });
  }
  auto metadata = sdb::remote::DraftTable(context, table, format,
                                          QualifyPath(files, info.file_path),
                                          std::move(properties));
  for (const auto& column : table.columns) {
    sdb::remote::WarnOfLosses(context, column.name, column.type);
  }
  metadata->last_partition_field_id = kNoPartitionField;
  if (format >= kIcebergV3) {
    metadata->next_row_id = 0;
  }
  const auto& schema = metadata->GetLatestSchema();
  constexpr auto kReturns = CopyFunctionReturnType::CHANGED_ROWS;
  return {
    .plan = sdb::remote::PlanIcebergFiles(
      context, binder.GenerateTableIndex(),
      std::make_shared<CopyJob>(info.file_path, metadata), std::move(rows),
      schema),
    .types = GetCopyFunctionReturnLogicalTypes(kReturns),
    .names = GetCopyFunctionReturnNames(kReturns),
  };
}

}  // namespace

void AddIcebergCopy(BuiltinFunctions& loader) {
  CopyFunction function{"iceberg"};
  function.plan = Plan;
  loader.AddFunction(std::move(function));
}

}  // namespace duckdb

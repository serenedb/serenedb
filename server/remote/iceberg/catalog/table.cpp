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

#include "server/remote/iceberg/catalog/table.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/stable_hash.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <optional>
#include <utility>

#include "iresearch/io/cache/caching_file_system_wrapper.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/transaction.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/parser/parser.hpp"
#include "server/remote/iceberg/constants.hpp"
#include "server/remote/iceberg/default.hpp"
#include "server/remote/iceberg/metadata/type.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/remote/iceberg/planning/snapshot_lookup.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

std::string DefaultText(const duckdb::IcebergColumnDefinition& column) {
  const auto value = column.GetWriteDefault();
  return value.IsNull() ? std::string{} : value.ToSQLString();
}

catalog::RemoteColumn DescribeColumn(
  const duckdb::IcebergColumnDefinition& column) {
  return {
    .name = column.name,
    .default_text = DefaultText(column),
    .comment = column.doc.value_or(""),
    .type = column.type,
    .not_null = column.required,
  };
}

const api::ViewVersion* CurrentVersion(const api::ViewMetadata& view) {
  const auto it = absl::c_find_if(view.versions, [&](const auto& version) {
    return version.version_id == view.current_version_id;
  });
  return it == view.versions.end() ? nullptr : &*it;
}

const api::SQLViewRepresentation* OwnText(const api::ViewVersion& version) {
  for (const auto& known : version.representations) {
    if (known.sqlview_representation &&
        known.sqlview_representation->dialect ==
          duckdb::IcebergConstants::ViewDuckDBDialect) {
      return &*known.sqlview_representation;
    }
  }
  return nullptr;
}

std::string RefusalOf(const api::ViewVersion* version,
                      const api::SQLViewRepresentation* text,
                      std::string_view schema, std::string_view server) {
  if (!text || text->sql.empty()) {
    return absl::StrCat("no SQL representation with dialect '",
                        duckdb::IcebergConstants::ViewDuckDBDialect, "'");
  }
  if (version->default_catalog && *version->default_catalog != server) {
    return "a different default catalog is not supported";
  }
  if (absl::StrJoin(version->default_namespace.value, ".") != schema) {
    return "a different default namespace is not supported";
  }
  auto parser = duckdb::Parser::GetBuiltinParser();
  try {
    parser.ParseQuery(text->sql);
  } catch (const std::exception& error) {
    return absl::StrCat("its SQL cannot be parsed: ",
                        duckdb::ErrorData{error}.RawMessage());
  }
  return parser.statements.size() == 1 &&
             parser.statements.front()->type ==
               duckdb::StatementType::SELECT_STATEMENT
           ? std::string{}
           : "its SQL representation must contain a single SELECT statement";
}

}  // namespace

const IcebergTable& TableOf(const catalog::RemoteObject& object) noexcept {
  return static_cast<const IcebergTable&>(*object.own);
}

duckdb::virtual_column_map_t IcebergVirtualColumns(int32_t format) {
  using Files = duckdb::MultiFileReader;
  duckdb::virtual_column_map_t columns;
  const auto add = [&](duckdb::column_t column, std::string_view name,
                       duckdb::LogicalType type) {
    columns.try_emplace(column, duckdb::Identifier{name}, std::move(type));
  };
  add(Files::COLUMN_IDENTIFIER_FILENAME, "filename",
      duckdb::LogicalType::VARCHAR);
  add(Files::COLUMN_IDENTIFIER_FILE_INDEX, "file_index",
      duckdb::LogicalType::UBIGINT);
  add(Files::COLUMN_IDENTIFIER_FILE_ROW_NUMBER, "file_row_number",
      duckdb::LogicalType::BIGINT);
  if (format >= duckdb::kIcebergV3) {
    add(duckdb::COLUMN_IDENTIFIER_ROW_ID, "_row_id",
        duckdb::LogicalType::BIGINT);
    add(duckdb::IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER,
        "_last_updated_sequence_number", duckdb::LogicalType::BIGINT);
  }
  return columns;
}

std::shared_ptr<const duckdb::IcebergTableMetadata> ReadMetadata(
  duckdb::ClientContext& context, const std::string& path,
  const std::string& codec) {
  const auto files = std::make_shared<duckdb::CachingFileSystemWrapper>(
    duckdb::FileSystem::GetFileSystem(context));
  return std::make_shared<const duckdb::IcebergTableMetadata>(
    duckdb::IcebergTableMetadata::FromTableMetadata(
      duckdb::IcebergTableMetadata::Parse(path, *files, codec)));
}

const std::string* FileAtStart(duckdb::ClientContext& context,
                               const duckdb::IcebergTableMetadata& metadata,
                               std::string_view table) {
  if (!duckdb::Settings::Get<duckdb::IcebergUseMetadataLogSetting>(context)) {
    return nullptr;
  }
  const auto start = duckdb::Timestamp::GetEpochMs(
    duckdb::timestamp_t{ConnectionContext::Get(context).Transaction().Start()});
  const auto last =
    start + duckdb::Settings::Get<duckdb::IcebergMetadataLogClockSkewMsSetting>(
              context);
  if (metadata.last_updated_ms.value <= last) {
    return nullptr;
  }
  const auto& log = metadata.metadata_log;
  const auto it = std::find_if(log.rbegin(), log.rend(), [&](const auto& item) {
    return item.timestamp_ms.value <= last;
  });
  if (it == log.rend()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("Cannot reconstruct table '", table,
              "' at the transaction start"),
      ERR_DETAIL("Its metadata-log has no entry from that time or earlier."),
      ERR_HINT("Set iceberg_use_metadata_log = false to accept the latest "
               "state of the table."));
  }
  return &it->metadata_file;
}

std::unique_ptr<IcebergTable> ReadTable(api::LoadTableResult& loaded) {
  auto table = std::make_unique<IcebergTable>();
  table->metadata = std::make_shared<const duckdb::IcebergTableMetadata>(
    duckdb::IcebergTableMetadata::FromTableMetadata(loaded.metadata));
  TakeLogin(*table, loaded);
  return table;
}

void TakeLogin(IcebergTable& table, api::LoadTableResult& loaded) {
  if (loaded.config) {
    table.config = std::move(*loaded.config);
  }
  if (loaded.storage_credentials) {
    table.credentials = std::move(*loaded.storage_credentials);
  }
}

std::unique_ptr<IcebergTable> CopyOf(const IcebergTable& table) {
  auto copy = std::make_unique<IcebergTable>();
  copy->metadata = table.metadata;
  copy->config = table.config;
  copy->credentials.reserve(table.credentials.size());
  for (const auto& credential : table.credentials) {
    copy->credentials.push_back(credential.Copy());
  }
  copy->pending = table.pending;
  copy->changed = table.changed;
  return copy;
}

catalog::RemoteObject DescribeTable(catalog::RemotePath path,
                                    std::unique_ptr<IcebergTable> table,
                                    const duckdb::BoundAtClause* at) {
  using Files = duckdb::MultiFileReader;
  const auto& metadata = *table->metadata;
  const auto lookup = duckdb::IcebergSnapshotLookup::FromAtClause(at);
  table->schema_id = metadata.snapshots.empty() || lookup.IsLatest()
                       ? metadata.GetCurrentSchemaId()
                       : metadata.GetSnapshot(lookup).schema_id;
  const bool lineage = metadata.iceberg_version >= duckdb::kIcebergV3;
  catalog::RemoteObject object{
    .path = std::move(path),
    .virtual_columns = IcebergVirtualColumns(metadata.iceberg_version),
    .comment = std::string{metadata.GetTableProperty(kIcebergComment)},
    .location = metadata.GetLocation(),
    .row_ids_written = lineage ? 1u : 0u,
    .row_identity = catalog::RowIdentity::Stable,
  };
  const auto& schema = table->Schema();
  object.columns.reserve(schema.columns.size());
  for (const auto& column : schema.columns) {
    object.columns.push_back(DescribeColumn(*column));
  }
  if (lineage) {
    object.row_id.push_back(duckdb::LogicalType::BIGINT);
    object.row_id_columns.push_back(duckdb::COLUMN_IDENTIFIER_ROW_ID);
  }
  object.row_id.push_back(duckdb::LogicalType::VARCHAR);
  object.row_id_columns.push_back(Files::COLUMN_IDENTIFIER_FILENAME);
  object.row_id.push_back(duckdb::LogicalType::BIGINT);
  object.row_id_columns.push_back(Files::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
  object.version =
    table->changed
      ? 0
      : absl::StableHash(metadata.table_uuid, table->schema_id,
                         metadata.current_snapshot_id.value_or(0),
                         metadata.last_updated_ms.value,
                         metadata.default_spec_id, metadata.iceberg_version);
  object.own = std::move(table);
  return object;
}

catalog::RemoteObject DescribeView(catalog::RemotePath path,
                                   const api::LoadViewResult& view,
                                   std::string_view server) {
  const auto* version = CurrentVersion(view.metadata);
  const auto* text = version ? OwnText(*version) : nullptr;
  auto refused = RefusalOf(version, text, path.front(), server);
  catalog::RemoteObject object{
    .path = std::move(path),
    .text = refused.empty() ? text->sql : std::string{},
    .refused = std::move(refused),
    .version = absl::StableHash(view.metadata.view_uuid,
                                view.metadata.current_version_id),
    .kind = catalog::RemoteKind::View,
  };
  if (version) {
    const auto schema =
      absl::c_find_if(view.metadata.schemas, [&](const api::Schema& known) {
        return known.object_1.schema_id == version->schema_id;
      });
    if (schema != view.metadata.schemas.end()) {
      for (const auto& column :
           duckdb::IcebergTableSchema::ParseSchema(*schema)->columns) {
        object.columns.push_back(DescribeColumn(*column));
      }
    }
  }
  return object;
}

std::unique_ptr<duckdb::Expression> FillIcebergColumn(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  uint32_t column, std::unique_ptr<duckdb::Expression> given) {
  return FillColumn(context, *TableOf(object).Schema().columns[column],
                    std::move(given));
}

}  // namespace sdb::remote

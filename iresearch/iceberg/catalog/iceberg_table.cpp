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

#include "iresearch/iceberg/catalog/iceberg_table.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <iresearch/common/constants.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/iceberg/common/iceberg_constants.hpp>
#include <iresearch/iceberg/common/iceberg_default.hpp>
#include <iresearch/iceberg/core/metadata/schema/iceberg_type.hpp>
#include <iresearch/iceberg/iceberg_logging.hpp>
#include <iresearch/iceberg/iceberg_options.hpp>
#include <iresearch/iceberg/planning/iceberg_multi_file_reader.hpp>
#include <iresearch/iceberg/planning/snapshot/iceberg_snapshot_lookup.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <utility>

#include "catalog/transaction.h"

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

constexpr int32_t kLineage = 3;

const duckdb::IcebergMetadataLogItem* AsOf(
  const std::vector<duckdb::IcebergMetadataLogItem>& log, int64_t cutoff) {
  const auto it = std::find_if(
    log.rbegin(), log.rend(),
    [&](const auto& item) { return item.timestamp_ms.value <= cutoff; });
  return it == log.rend() ? nullptr : &*it;
}

std::shared_ptr<const duckdb::IcebergTableMetadata> AuthoritativeMetadata(
  duckdb::ClientContext& context, const IcebergSettings& settings,
  const api::LoadTableResult& loaded) {
  if (settings.use_metadata_location && loaded.metadata_location) {
    try {
      return ReadMetadata(context, *loaded.metadata_location, "none");
    } catch (const std::exception& error) {
      DUCKDB_LOG(context, duckdb::IcebergLogType,
                 "Could not load table metadata from metadata-location '%s': "
                 "%s - falling back to the metadata embedded in the catalog "
                 "response",
                 *loaded.metadata_location, error.what());
    }
  }
  return std::make_shared<const duckdb::IcebergTableMetadata>(
    duckdb::IcebergTableMetadata::FromTableMetadata(loaded.metadata));
}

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

duckdb::virtual_column_map_t VirtualColumns(bool lineage) {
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
  if (lineage) {
    add(duckdb::COLUMN_IDENTIFIER_ROW_ID, "_row_id",
        duckdb::LogicalType::BIGINT);
    add(duckdb::IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER,
        "_last_updated_sequence_number", duckdb::LogicalType::BIGINT);
  }
  return columns;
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

std::shared_ptr<const duckdb::IcebergTableMetadata> ReadMetadata(
  duckdb::ClientContext& context, const std::string& path,
  const std::string& codec) {
  const auto files = std::make_shared<duckdb::CachingFileSystemWrapper>(
    duckdb::FileSystem::GetFileSystem(context));
  return std::make_shared<const duckdb::IcebergTableMetadata>(
    duckdb::IcebergTableMetadata::FromTableMetadata(
      duckdb::IcebergTableMetadata::Parse(path, *files, codec)));
}

std::unique_ptr<IcebergTable> ReadTable(catalog::RemoteCall& call,
                                        const IcebergSettings& settings,
                                        api::LoadTableResult loaded) {
  auto table = std::make_unique<IcebergTable>();
  table->metadata = AuthoritativeMetadata(call.session, settings, loaded);
  if (loaded.config) {
    table->config = std::move(*loaded.config);
  }
  if (loaded.storage_credentials) {
    table->credentials = std::move(*loaded.storage_credentials);
  }
  return table;
}

std::unique_ptr<IcebergTable> CopyOf(const IcebergTable& table) {
  auto copy = std::make_unique<IcebergTable>();
  copy->metadata = table.metadata;
  copy->config = table.config;
  copy->credentials.reserve(table.credentials.size());
  for (const auto& credential : table.credentials) {
    copy->credentials.push_back(credential.Copy());
  }
  copy->change = table.change;
  copy->renamed = table.renamed;
  return copy;
}

std::shared_ptr<const duckdb::IcebergTableMetadata> MetadataAtStart(
  duckdb::ClientContext& context, const IcebergTable& table,
  std::string_view name) {
  const auto& metadata = *table.metadata;
  const auto start = duckdb::Timestamp::GetEpochMs(
    duckdb::timestamp_t{context.Transaction().Start()});
  const auto cutoff = absl::ToUnixMillis(
    absl::FromUnixMillis(start) +
    absl::Milliseconds(
      duckdb::Settings::Get<duckdb::IcebergMetadataLogClockSkewMsSetting>(
        context)));
  if (metadata.last_updated_ms.value <= cutoff ||
      !duckdb::Settings::Get<duckdb::IcebergUseMetadataLogSetting>(context)) {
    return table.metadata;
  }
  const auto* item = AsOf(metadata.metadata_log, cutoff);
  if (!item) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SNAPSHOT_TOO_OLD),
      ERR_MSG("Cannot reconstruct table '", name, "' at the transaction start"),
      ERR_DETAIL("Its metadata-log has no entry from that time or earlier."),
      ERR_HINT("Set iceberg_use_metadata_log = false to accept the latest "
               "state of the table."));
  }
  return ReadMetadata(context, item->metadata_file, "");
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
  const bool lineage = metadata.iceberg_version >= kLineage;
  catalog::RemoteObject object{
    .path = std::move(path),
    .virtual_columns = VirtualColumns(lineage),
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
    table->change
      ? 0
      : absl::HashOf(metadata.table_uuid, table->schema_id,
                     metadata.current_snapshot_id.value_or(0),
                     metadata.last_updated_ms.value, metadata.default_spec_id,
                     metadata.iceberg_version);
  object.own = std::move(table);
  return object;
}

catalog::RemoteObject DescribeView(catalog::RemotePath path,
                                   const api::LoadViewResult& view,
                                   std::string_view server) {
  const auto* version = CurrentVersion(view.metadata);
  const auto* text = version ? OwnText(*version) : nullptr;
  auto own = std::make_unique<IcebergView>();
  own->refused = RefusalOf(version, text, path.front(), server);
  catalog::RemoteObject object{
    .path = std::move(path),
    .text = own->refused.empty() ? text->sql : std::string{},
    .version = absl::HashOf(view.metadata.view_uuid,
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
  object.own = std::move(own);
  return object;
}

std::unique_ptr<duckdb::Expression> FillIcebergColumn(
  duckdb::ClientContext& context, const catalog::RemoteObject& object,
  uint32_t column, std::unique_ptr<duckdb::Expression> given) {
  return FillColumn(context, *TableOf(object).Schema().columns[column],
                    std::move(given));
}

}  // namespace sdb::remote

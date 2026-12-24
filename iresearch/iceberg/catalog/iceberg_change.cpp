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

#include "iresearch/iceberg/catalog/iceberg_change.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

namespace sdb::remote {
namespace {

using duckdb::IcebergManifestContentType;
using duckdb::IcebergManifestMetadata;
using duckdb::IcebergSnapshotOperationType;
using duckdb::IcebergTableMetadata;

constexpr int32_t kNoPartitionField = 999;

int32_t LastSchemaOf(const IcebergTableMetadata& metadata) {
  int32_t last = 0;
  metadata.GetSchemas().ForEachSchema(
    [&](const duckdb::IcebergTableSchema& schema) {
      last = std::max(last, schema.schema_id);
    });
  return last;
}

template<typename Known, typename T>
std::optional<int32_t> FindSame(const Known& known, const T& wanted) {
  const auto it = absl::c_find_if(
    known, [&](const auto& entry) { return wanted.Equals(entry.second); });
  return it == known.end() ? std::nullopt : std::optional{it->first};
}

template<typename Known>
int32_t LastOf(const Known& known, int32_t current) {
  for (const auto& [id, _] : known) {
    current = std::max(current, id);
  }
  return current;
}

bool IsAncestor(const IcebergTableMetadata& metadata, int64_t wanted,
                int64_t from) {
  for (std::optional<int64_t> id = from; id;) {
    if (*id == wanted) {
      return true;
    }
    const auto snapshot = metadata.FindSnapshotByIdInternal(*id);
    id = snapshot ? snapshot->parent_snapshot_id : std::nullopt;
  }
  return false;
}

}  // namespace

duckdb::rest_api_objects::TableUpdate PointMainTo(int64_t snapshot) {
  duckdb::rest_api_objects::TableUpdate update;
  auto& set = update.set_snapshot_ref_update.emplace();
  set.base_update.action = "set-snapshot-ref";
  set.ref_name = "main";
  set.snapshot_reference.type = "branch";
  set.snapshot_reference.snapshot_id = snapshot;
  return update;
}

IcebergChange::Identity::Identity(const IcebergTableMetadata& metadata)
  : uuid{metadata.table_uuid},
    schema{metadata.GetCurrentSchemaId()},
    partition{metadata.default_spec_id},
    sort{metadata.HasSortOrder()
           ? std::optional{metadata.default_sort_order_id.GetIndex()}
           : std::nullopt} {}

IcebergChange::IcebergChange(catalog::RemotePath path,
                             std::unique_ptr<IcebergTable> table)
  : _path{std::move(path)},
    _table{std::move(table)},
    _identity{Metadata()},
    _main{Metadata().current_snapshot_id} {
  _table->change = this;
}

std::unique_ptr<IcebergTable> IcebergChange::Described() {
  return CopyOf(*_table);
}

template<typename Edit>
void IcebergChange::Change(Edit&& edit) {
  auto metadata =
    std::make_shared<IcebergTableMetadata>(_table->metadata->Copy());
  edit(*metadata);
  _table->metadata = std::move(metadata);
}

template<typename T>
T& IcebergChange::Add(std::optional<T> Update::*kind, std::string_view action) {
  auto& update = std::get<Update>(_steps.emplace_back());
  auto& added = (update.*kind).emplace();
  added.base_update.action = action;
  return added;
}

bool IcebergChange::Deletes() const noexcept {
  return absl::c_any_of(_steps, [](const Step& step) {
    const auto* snapshot = std::get_if<Snapshot>(&step);
    return snapshot &&
           snapshot->operation == IcebergSnapshotOperationType::DELETE;
  });
}

bool IcebergChange::CanRepeat() const noexcept {
  return absl::c_all_of(_steps, [](const Step& step) {
    const auto* snapshot = std::get_if<Snapshot>(&step);
    return snapshot &&
           (snapshot->operation == IcebergSnapshotOperationType::APPEND ||
            snapshot->operation == IcebergSnapshotOperationType::DELETE);
  });
}

std::vector<IcebergChange::Requirement> IcebergChange::Requirements() const {
  std::vector<Requirement> requirements;
  const auto add = [&]<typename T>(std::optional<T> Requirement::*kind,
                                   std::string_view type) -> T& {
    auto& added = (requirements.emplace_back().*kind).emplace();
    added.type = type;
    return added;
  };
  if (_staged) {
    add(&Requirement::assert_create, "assert-create");
  } else {
    add(&Requirement::assert_table_uuid, "assert-table-uuid").uuid =
      _identity.uuid;
  }
  if (_keeps_schema && !_staged) {
    add(&Requirement::assert_current_schema_id, "assert-current-schema-id")
      .current_schema_id = _identity.schema;
  }
  if (_last_partition) {
    add(&Requirement::assert_last_assigned_partition_id,
        "assert-last-assigned-partition-id")
      .last_assigned_partition_id = *_last_partition;
  }
  if (_moves_main && !_staged) {
    auto& main =
      add(&Requirement::assert_ref_snapshot_id, "assert-ref-snapshot-id");
    main.ref = "main";
    main.snapshot_id = _main;
  }
  return requirements;
}

void IcebergChange::Create(bool staged, bool repeats_metadata) {
  _staged = staged;
  if (!repeats_metadata) {
    return;
  }
  const auto& metadata = Metadata();
  _keeps_schema = true;
  Add(&Update::assign_uuidupdate, "assign-uuid").uuid = metadata.table_uuid;
  Add(&Update::upgrade_format_version_update, "upgrade-format-version")
    .format_version = metadata.iceberg_version;
  auto& schema = Add(&Update::add_schema_update, "add-schema");
  schema.schema = metadata.GetLatestSchema().ToRESTObject();
  if (metadata.last_column_id.IsValid()) {
    schema.last_column_id = metadata.last_column_id.GetIndex();
  }
  Add(&Update::set_current_schema_update, "set-current-schema").schema_id =
    metadata.GetCurrentSchemaId();
  Add(&Update::add_partition_spec_update, "add-spec").spec =
    metadata.GetLatestPartitionSpec().ToRESTObject();
  Add(&Update::set_default_spec_update, "set-default-spec").spec_id =
    metadata.default_spec_id;
  if (metadata.HasSortOrder()) {
    const auto& order = metadata.GetLatestSortOrder();
    Add(&Update::add_sort_order_update, "add-sort-order").sort_order =
      order.ToRESTObject();
    Add(&Update::set_default_sort_order_update, "set-default-sort-order")
      .sort_order_id = order.sort_order_id;
  }
  Add(&Update::set_location_update, "set-location").location =
    metadata.location;
  Add(&Update::set_properties_update, "set-properties").updates =
    metadata.table_properties;
}

void IcebergChange::SetSchema(
  std::shared_ptr<duckdb::IcebergTableSchema> schema,
  duckdb::optional_idx last_column) {
  _keeps_schema = true;
  Change([&](IcebergTableMetadata& metadata) {
    if (last_column.IsValid()) {
      metadata.last_column_id = last_column;
    }
    const auto added = LastSchemaOf(metadata) + 1;
    schema->schema_id = added;
    const auto& used =
      metadata.GetSchemasMutable().AddSchemaOrGetExisting(std::move(schema));
    metadata.SetCurrentSchemaId(used.schema_id);
    if (used.schema_id != added) {
      return;
    }
    auto& update = Add(&Update::add_schema_update, "add-schema");
    update.schema = used.ToRESTObject();
    if (metadata.last_column_id.IsValid()) {
      update.last_column_id = metadata.last_column_id.GetIndex();
    }
  });
  Add(&Update::set_current_schema_update, "set-current-schema").schema_id =
    Metadata().GetCurrentSchemaId();
}

void IcebergChange::SetPartition(duckdb::IcebergPartitionSpec spec) {
  _keeps_schema = true;
  _last_partition = Metadata().HasLastPartitionId()
                      ? Metadata().GetLastPartitionFieldId()
                      : kNoPartitionField;
  Change([&](IcebergTableMetadata& metadata) {
    if (const auto same = FindSame(metadata.partition_specs, spec)) {
      metadata.default_spec_id = *same;
      return;
    }
    spec.spec_id = LastOf(metadata.partition_specs, metadata.default_spec_id) + 1;
    metadata.default_spec_id = spec.spec_id;
    Add(&Update::add_partition_spec_update, "add-spec").spec =
      spec.ToRESTObject();
    metadata.partition_specs.emplace(spec.spec_id, std::move(spec));
  });
  Add(&Update::set_default_spec_update, "set-default-spec").spec_id =
    Metadata().default_spec_id;
}

void IcebergChange::SetSort(duckdb::IcebergSortOrder order) {
  _keeps_schema = true;
  Change([&](IcebergTableMetadata& metadata) {
    if (const auto same = FindSame(metadata.sort_specs, order)) {
      metadata.default_sort_order_id = *same;
      return;
    }
    order.sort_order_id =
      order.IsSorted()
        ? LastOf(metadata.sort_specs, duckdb::UNSORTED_SORT_ORDER_ID) + 1
        : duckdb::UNSORTED_SORT_ORDER_ID;
    metadata.default_sort_order_id = order.sort_order_id;
    Add(&Update::add_sort_order_update, "add-sort-order").sort_order =
      order.ToRESTObject();
    metadata.sort_specs.emplace(order.sort_order_id, std::move(order));
  });
  Add(&Update::set_default_sort_order_update, "set-default-sort-order")
    .sort_order_id = Metadata().GetLatestSortOrder().sort_order_id;
}

void IcebergChange::SetFormat(int32_t version) {
  Change([&](IcebergTableMetadata& metadata) {
    metadata.iceberg_version = version;
  });
  Add(&Update::upgrade_format_version_update, "upgrade-format-version")
    .format_version = version;
}

void IcebergChange::SetProperties(
  duckdb::case_insensitive_map_t<std::string> properties) {
  Change([&](IcebergTableMetadata& metadata) {
    for (const auto& [name, value] : properties) {
      metadata.table_properties[name] = value;
    }
  });
  Add(&Update::set_properties_update, "set-properties").updates =
    std::move(properties);
}

void IcebergChange::RemoveProperties(std::vector<std::string> names) {
  Change([&](IcebergTableMetadata& metadata) {
    for (const auto& name : names) {
      metadata.table_properties.erase(name);
    }
  });
  Add(&Update::remove_properties_update, "remove-properties").removals =
    std::move(names);
}

void IcebergChange::RollBackTo(int64_t snapshot) {
  const auto& metadata = Metadata();
  if (!metadata.FindSnapshotByIdInternal(snapshot)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot roll back to unknown snapshot id: ", snapshot));
  }
  if (!metadata.current_snapshot_id) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    ERR_MSG("Cannot roll back table with no current snapshot"));
  }
  if (!IsAncestor(metadata, snapshot, *metadata.current_snapshot_id)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Cannot roll back to snapshot, not an ancestor of the current "
              "state: ",
              snapshot));
  }
  if (_snapshots != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Cannot roll back table \"", absl::StrJoin(_path, "."),
              "\" after its rows were changed in the same transaction"));
  }
  _moves_main = true;
  Change([&](IcebergTableMetadata& edited) {
    edited.current_snapshot_id = snapshot;
  });
  _steps.emplace_back(PointMainTo(snapshot));
}

void IcebergChange::AddRows(duckdb::ClientContext& context,
                            IcebergSnapshotOperationType operation,
                            IcebergFiles files) {
  const auto& metadata = Metadata();
  if (_snapshots == 0) {
    _base = LoadManifests(context, metadata);
    _scanned = metadata.current_snapshot_id;
  }
  _moves_main = true;
  _keeps_schema |= bool{metadata.current_snapshot_id};
  Snapshot snapshot{
    .operation = operation,
    .schema_id = metadata.GetCurrentSchemaId(),
  };
  snapshot.manifests.reserve(files.deletes.size() + 1);
  for (auto& [spec, entries] : files.deletes) {
    snapshot.manifests.emplace_back(
      IcebergManifestMetadata::FromTableMetadata(
        metadata, IcebergManifestContentType::DELETE, spec),
      std::move(entries));
  }
  if (!files.data.empty()) {
    snapshot.manifests.emplace_back(
      IcebergManifestMetadata::FromTableMetadata(
        metadata, IcebergManifestContentType::DATA),
      std::move(files.data));
  }
  SDB_ASSERT(!snapshot.manifests.empty());
  for (auto& file : files.replaced) {
    auto& kind = file.content_offset ? snapshot.replaces_vectors
                                     : snapshot.replaces_data;
    kind |= _replaced.try_emplace(std::move(file), _snapshots).second;
  }
  ++_snapshots;
  _steps.emplace_back(std::move(snapshot));
}

void IcebergChange::Reload(duckdb::ClientContext& context,
                           std::unique_ptr<IcebergTable> table) {
  if (Identity{*table->metadata} != _identity) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
                    ERR_MSG("Table ", absl::StrJoin(_path, "."),
                            " changed incompatibly while retrying commit"));
  }
  _table = std::move(table);
  _table->change = this;
  _main = Metadata().current_snapshot_id;
  _base = LoadManifests(context, Metadata());
}

}  // namespace sdb::remote

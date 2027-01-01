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

#include "server/remote/iceberg/planning/scan_planning.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/container/btree_map.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/time/time.h>

#include <algorithm>
#include <cstdint>
#include <string_view>
#include <utility>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/rest/completed_planning_result.hpp"
#include "server/remote/iceberg/rest/data_file.hpp"
#include "server/remote/iceberg/rest/fetch_scan_tasks_request.hpp"
#include "server/remote/iceberg/rest/fetch_scan_tasks_result.hpp"
#include "server/remote/iceberg/rest/scan_tasks.hpp"

namespace duckdb {
namespace {

using irs::http::Method;
using rest_api_objects::ContentFile;
using rest_api_objects::CountMap;
using rest_api_objects::ValueMap;
using sdb::remote::IcebergRequest;

constexpr uint16_t kNotPlanned = 406;
constexpr absl::Duration kFirstPoll = absl::Milliseconds(100);
constexpr absl::Duration kLastPoll = absl::Seconds(1);
constexpr absl::Duration kLongestPoll = absl::Seconds(60);

struct PlannedFile {
  IcebergDataFile file;
  int32_t spec = 0;
};

struct PlannedTask {
  PlannedFile data;
  irs::TrackedVector<size_t> deletes;
};

template<typename... Parts>
[[noreturn]] void Refuse(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                  ERR_MSG("the server sent an invalid scan plan: ", parts...));
}

std::string NewKey() { return UUID::ToString(UUID::GenerateRandomUUID()); }

void Take(const std::optional<CountMap>& counts,
          irs::TrackedFlatHashMap<int32_t, int64_t>& into) {
  if (!counts || !counts->keys || !counts->values) {
    return;
  }
  const auto& keys = *counts->keys;
  if (keys.size() != counts->values->size()) {
    Refuse("a map has ", keys.size(), " keys and ", counts->values->size(),
           " values");
  }
  for (size_t i = 0; i != keys.size(); ++i) {
    into[keys[i].value] = (*counts->values)[i].value;
  }
}

void Take(const std::optional<ValueMap>& bounds,
          const IcebergTableMetadata& metadata,
          irs::TrackedFlatHashMap<int32_t, Value>& into) {
  if (!bounds || !bounds->keys || !bounds->values) {
    return;
  }
  const auto& keys = *bounds->keys;
  if (keys.size() != bounds->values->size()) {
    Refuse("a map has ", keys.size(), " keys and ", bounds->values->size(),
           " values");
  }
  for (size_t i = 0; i != keys.size(); ++i) {
    const auto field = keys[i].value;
    const auto& bound = (*bounds->values)[i];
    if (!metadata.FindColumnByFieldId(field) || bound.null_type_value) {
      continue;
    }
    std::string bytes;
    if (!bound.binary_type_value ||
        !absl::HexStringToBytes(bound.binary_type_value->value, &bytes)) {
      Refuse("the bound of field ", field, " is not hexadecimal");
    }
    into[field] = Value::BLOB_RAW(bytes);
  }
}

Value PartitionValue(const IcebergPartitionSpecField& field,
                     const LogicalType& type,
                     const rest_api_objects::PrimitiveTypeValue& value) {
  if (field.transform.Type() == IcebergTransformType::DAY &&
      value.date_type_value) {
    return Value::INTEGER(
      IcebergColumnDefinition::ParsePrimitiveValue(
        LogicalType::DATE, value, field.GetPartitionSpecFieldName())
        .GetValue<date_t>()
        .days);
  }
  return IcebergColumnDefinition::ParsePrimitiveValue(
    field.transform.GetSerializedType(type), value,
    field.GetPartitionSpecFieldName());
}

PlannedFile FileOf(const ContentFile& planned,
                   const IcebergTableMetadata& metadata,
                   IcebergManifestEntryContentType content) {
  PlannedFile result{.spec = planned.spec_id};
  auto& file = result.file;
  file.content = content;
  file.file_path = planned.file_path;
  file.file_format = planned.file_format.value;
  file.record_count = planned.record_count;
  file.file_size_in_bytes = planned.file_size_in_bytes;
  file.sort_order_id = planned.sort_order_id;
  if (planned.split_offsets) {
    file.split_offsets.assign(planned.split_offsets->begin(),
                              planned.split_offsets->end());
  }
  const auto spec = metadata.partition_specs.find(planned.spec_id);
  if (spec == metadata.partition_specs.end()) {
    Refuse("the table has no partition spec ", planned.spec_id);
  }
  const auto& fields = spec->second.fields;
  if (fields.size() != planned.partition.size()) {
    Refuse("partition spec ", planned.spec_id, " has ", fields.size(),
           " fields, not ", planned.partition.size());
  }
  file.partition_info.reserve(fields.size());
  for (size_t i = 0; i != fields.size(); ++i) {
    const auto& field = fields[i];
    const auto column =
      metadata.FindColumnByFieldId(static_cast<int32_t>(field.source_id));
    if (!column) {
      Refuse("the table has no field ", field.source_id);
    }
    file.partition_info.push_back(IcebergPartitionInfo{
      field.partition_field_id,
      PartitionValue(field, column->type, planned.partition[i])});
  }
  return result;
}

PlannedFile FileOf(const rest_api_objects::DataFile& planned,
                   const IcebergTableMetadata& metadata) {
  auto result = FileOf(planned.content_file, metadata,
                       IcebergManifestEntryContentType::DATA);
  auto& file = result.file;
  file.SetFirstRowId(planned.first_row_id);
  Take(planned.column_sizes, file.column_sizes);
  Take(planned.value_counts, file.value_counts);
  Take(planned.null_value_counts, file.null_value_counts);
  Take(planned.nan_value_counts, file.nan_value_counts);
  Take(planned.lower_bounds, metadata, file.lower_bounds);
  Take(planned.upper_bounds, metadata, file.upper_bounds);
  return result;
}

PlannedFile FileOf(const rest_api_objects::DeleteFile& planned,
                   const IcebergTableMetadata& metadata) {
  if (const auto& position = planned.position_delete_file) {
    auto result = FileOf(position->content_file, metadata,
                         IcebergManifestEntryContentType::POSITION_DELETES);
    result.file.content_offset = position->content_offset;
    result.file.content_size_in_bytes = position->content_size_in_bytes;
    return result;
  }
  if (const auto& equality = planned.equality_delete_file) {
    auto result = FileOf(equality->content_file, metadata,
                         IcebergManifestEntryContentType::EQUALITY_DELETES);
    if (equality->equality_ids) {
      result.file.equality_ids = *equality->equality_ids;
    }
    return result;
  }
  Refuse("a delete file has neither positions nor values");
}

class Planning final {
 public:
  Planning(sdb::catalog::RemoteCall& call, sdb::remote::IcebergRest& rest,
           const sdb::catalog::RemotePath& table,
           const IcebergTableMetadata& metadata)
    : _call{call},
      _rest{rest},
      _table{table},
      _metadata{metadata},
      _path{rest.PathOf(table, "tables")} {}

  std::optional<IcebergServerSideScanPlan> Plan(
    const rest_api_objects::PlanTableScanRequest& wanted) {
    absl::Cleanup cancel = [&] { Cancel(); };
    if (!Submit(wanted)) {
      return std::nullopt;
    }
    if (_result.storage_credentials.empty() &&
        _rest.Can(sdb::remote::IcebergCan::GetKeys)) {
      _result.storage_credentials = _rest.Keys(_call, _table, _plan);
    }
    while (!_more.empty()) {
      _call.session.InterruptCheck();
      rest_api_objects::FetchScanTasksRequest next;
      next.plan_task.value = std::move(_more.back());
      _more.pop_back();
      const auto answer = Ask("/tasks", sdb::remote::ToJson(next));
      Add(rest_api_objects::FetchScanTasksResult::FromJSON(answer->GetRoot())
            .scan_tasks);
    }
    std::move(cancel).Cancel();
    return Finish();
  }

 private:
  std::unique_ptr<JSONDocument> Ask(std::string_view path,
                                    std::string_view body,
                                    bool may_decline = false) {
    const auto key = NewKey();
    const IcebergRequest request{
      .method = body.empty() ? Method::Get : Method::Post,
      .path = absl::StrCat(_path, path),
      .body = body,
      .idempotency_key = body.empty() ? std::string_view{} : key,
    };
    const auto response = _rest.Send(_call, request);
    if (may_decline && response.status == kNotPlanned) {
      return nullptr;
    }
    if (response.status != 200) {
      _rest.ThrowRefused(_call, request, response);
    }
    _poll_after = std::nullopt;
    if (const auto after = response.Find("Retry-After")) {
      if (uint32_t seconds; absl::SimpleAtoi(*after, &seconds)) {
        _poll_after = std::min(absl::Seconds(seconds), kLongestPoll);
      }
    }
    return _rest.Parse(_call, request, response);
  }

  bool Submit(const rest_api_objects::PlanTableScanRequest& wanted) {
    auto answer = Ask("/plan", sdb::remote::ToJson(wanted), true);
    if (!answer) {
      return false;
    }
    for (auto poll = kFirstPoll;; poll = std::min(poll * 2, kLastPoll)) {
      const auto& root = answer->GetRoot();
      const auto status = TextOf(root, "status");
      if (status == "completed") {
        auto completed =
          rest_api_objects::CompletedPlanningResult::FromJSON(root);
        Add(std::move(completed.scan_tasks));
        if (auto& credentials = completed.object_5.storage_credentials) {
          _result.storage_credentials = std::move(*credentials);
        }
        if (const auto* plan = root.Get("plan-id");
            plan && plan->type == JSONValueType::STRING) {
          _plan = plan->GetString();
        }
        return true;
      }
      if (status != "submitted") {
        _plan.clear();
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                        ERR_MSG("the server did not plan the scan: ", status));
      }
      _plan = TextOf(root, "plan-id");
      sdb::remote::Pause(_call.session, _poll_after.value_or(poll));
      answer = Ask(absl::StrCat("/plan/", _plan), {});
    }
  }

  static std::string_view TextOf(const JSONNode& object,
                                 std::string_view name) {
    const auto* value = object.Get(name);
    if (!value || value->type != JSONValueType::STRING) {
      Refuse("\"", name, "\" is not a string");
    }
    return value->GetString();
  }

  void Add(rest_api_objects::ScanTasks tasks) {
    const auto first = _deletes.size();
    if (tasks.delete_files) {
      irs::containers::ReserveMore(_deletes, tasks.delete_files->size());
      for (const auto& file : *tasks.delete_files) {
        _deletes.push_back(FileOf(file, _metadata));
      }
    }
    if (tasks.file_scan_tasks) {
      irs::containers::ReserveMore(_tasks, tasks.file_scan_tasks->size());
      for (const auto& planned : *tasks.file_scan_tasks) {
        auto& task = _tasks.emplace_back(FileOf(planned.data_file, _metadata));
        if (!planned.delete_file_references) {
          continue;
        }
        for (const auto reference : *planned.delete_file_references) {
          const auto index = first + static_cast<size_t>(reference);
          if (reference < 0 || index >= _deletes.size()) {
            Refuse("there is no delete file ", reference);
          }
          task.deletes.push_back(index);
        }
      }
    }
    if (tasks.plan_tasks) {
      for (auto& more : *tasks.plan_tasks) {
        if (!_known.insert(more.value).second) {
          Refuse("the task \"", more.value, "\" is there twice");
        }
        _more.push_back(std::move(more.value));
      }
    }
  }

  irs::TrackedVector<IcebergManifestListEntry> Manifests(
    irs::TrackedVector<PlannedFile> files, IcebergManifestContentType content,
    sequence_number_t sequence_number) const {
    absl::btree_map<int32_t, irs::TrackedVector<IcebergManifestEntry>> by_spec;
    for (auto& planned : files) {
      auto& entry = by_spec[planned.spec].emplace_back();
      entry.status = IcebergManifestEntryStatusType::EXISTING;
      entry.SetSequenceNumber(sequence_number);
      entry.SetFileSequenceNumber(sequence_number);
      entry.data_file = std::move(planned.file);
    }
    auto& file_system = FileSystem::GetFileSystem(_call.session);
    irs::TrackedVector<IcebergManifestListEntry> manifests;
    manifests.reserve(by_spec.size());
    int64_t next_row_id = 0;
    for (auto& [spec, entries] : by_spec) {
      auto manifest = IcebergManifestListEntry::CreateFromEntries(
        file_system, sequence_number, _metadata,
        IcebergManifestMetadata::FromTableMetadata(_metadata, content, spec),
        std::move(entries), next_row_id);
      manifest.file.first_row_id = std::nullopt;
      manifests.push_back(std::move(manifest));
    }
    return manifests;
  }

  IcebergServerSideScanPlan Finish() {
    irs::TrackedVector<PlannedFile> data;
    data.reserve(_tasks.size());
    for (auto& task : _tasks) {
      const auto& path = task.data.file.file_path;
      auto& deletes = _result.delete_files_by_data_file[path];
      for (const auto index : task.deletes) {
        auto& file = _deletes[index].file;
        deletes.insert({file.file_path, file.content_offset});
        if (!absl::EqualsIgnoreCase(file.file_format, "puffin")) {
          continue;
        }
        if (file.referenced_data_file && *file.referenced_data_file != path) {
          Refuse("two data files share one deletion vector");
        }
        file.referenced_data_file = path;
      }
      data.push_back(std::move(task.data));
    }
    _result.data_manifests =
      Manifests(std::move(data), IcebergManifestContentType::DATA, 0);
    _result.delete_manifests =
      Manifests(std::move(_deletes), IcebergManifestContentType::DELETE, 1);
    return std::move(_result);
  }

  void Cancel() noexcept {
    if (_plan.empty()) {
      return;
    }
    const TaskScheduler::InterruptScope held;
    try {
      const auto key = NewKey();
      _rest.Send(_call, {
                          .method = Method::Delete,
                          .path = absl::StrCat(_path, "/plan/", _plan),
                          .idempotency_key = key,
                        });
    } catch (const std::exception& error) {
      DUCKDB_LOG(_call.session, IcebergLogType,
                 "Iceberg server-side scan planning failed to cancel plan "
                 "'%s' during cleanup: %s",
                 _plan, irs::pg::FullMessage(irs::pg::ToSqlError(error)));
    }
  }

  sdb::catalog::RemoteCall& _call;
  sdb::remote::IcebergRest& _rest;
  const sdb::catalog::RemotePath& _table;
  const IcebergTableMetadata& _metadata;
  const std::string _path;
  std::string _plan;
  std::optional<absl::Duration> _poll_after;
  irs::TrackedVector<PlannedTask> _tasks;
  irs::TrackedVector<PlannedFile> _deletes;
  irs::TrackedFlatHashSet<std::string> _known;
  irs::TrackedVector<std::string> _more;
  IcebergServerSideScanPlan _result;
};

}  // namespace

std::optional<IcebergServerSideScanPlan> PlanOnServer(
  sdb::catalog::RemoteCall& call, sdb::remote::IcebergRest& rest,
  const sdb::catalog::RemotePath& table, const IcebergTableMetadata& metadata,
  const rest_api_objects::PlanTableScanRequest& request) {
  return Planning{call, rest, table, metadata}.Plan(request);
}

}  // namespace duckdb

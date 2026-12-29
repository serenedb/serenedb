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

#include "server/catalog/statement/index.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <memory>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/statement/alter.hpp"
#include "server/catalog/statement/create.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/parser/info/create.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/config.hpp"
#include "server/session/settings/config_variable_names.hpp"

namespace sdb::catalog {
namespace {

struct IndexOption {
  std::string_view name;
  bool alterable = false;
  bool setting = false;
};

constexpr auto kIndexOptions = std::to_array<IndexOption>({
  {.name = kCompactionIntervalSetting, .alterable = true, .setting = true},
  {.name = kCompactionMaxSegmentsSetting, .alterable = true, .setting = true},
  {.name = kCompactionMaxSegmentsBytesSetting,
   .alterable = true,
   .setting = true},
  {.name = kCompactionFloorSegmentBytesSetting,
   .alterable = true,
   .setting = true},
  {.name = kSegmentMemoryMaxSetting, .alterable = true, .setting = true},
  {.name = kSegmentDocsMaxSetting, .alterable = true, .setting = true},
  {.name = kRowGroupSizeSetting, .setting = true},
  {.name = kOptimizeTopKSetting},
  {.name = "store_pk"},
  {.name = "key_columns"},
});

const IndexOption& RequireIndexOption(std::string_view name) {
  const auto it = absl::c_find_if(
    kIndexOptions,
    [&](const IndexOption& option) { return option.name == name; });
  if (it == kIndexOptions.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized parameter \"", name, "\""));
  }
  return *it;
}

const IndexOption& RequireAlterableOption(std::string_view name, bool of_view) {
  const auto& option = RequireIndexOption(name);
  if (!option.alterable) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("option \"", name, "\" cannot be changed with ALTER INDEX"));
  }
  if (!of_view) {
    RefuseOptionOfTable(name);
  }
  return option;
}

JobSchedule Every(uint32_t milliseconds) {
  return {
    .interval = duckdb::Interval::FromMicro(int64_t{milliseconds} *
                                            duckdb::Interval::MICROS_PER_MSEC),
    .kind = duckdb::JobScheduleKind::AFTER,
  };
}

}  // namespace

IndexSettings NewIndexSettings(duckdb::ClientContext& context,
                               const Options& given, bool of_view) {
  const auto refresh = given.find(kReindexIntervalSetting);
  IndexSettings settings;
  for (const auto& [name, value] : given) {
    if (name != kReindexIntervalSetting &&
        !duckdb::IsIndexStorageParameter(name)) {
      RequireIndexOption(name);
      settings.options.emplace(name, value);
    }
  }
  settings.refresh_ms = RefreshInterval(
    context, refresh == given.end() ? nullptr : &refresh->second, of_view);
  if (!of_view) {
    for (const auto& [name, _] : settings.options) {
      RefuseOptionOfTable(name);
    }
    return settings;
  }
  for (const auto& option : kIndexOptions) {
    if (!option.setting) {
      continue;
    }
    if (const auto it = settings.options.find(option.name);
        it != settings.options.end()) {
      it->second = connector::ValidateSetting(context, option.name, it->second);
    } else {
      TakeSessionValue(context, settings.options, option.name);
    }
  }
  return settings;
}

void SetIndexOption(duckdb::ClientContext& context, Options& options,
                    std::string_view name, const duckdb::Value& value,
                    bool of_view) {
  if (duckdb::IsIndexStorageParameter(name)) {
    return;
  }
  RequireAlterableOption(name, of_view);
  options.insert_or_assign(name,
                           connector::ValidateSetting(context, name, value));
}

void ResetIndexOption(duckdb::ClientContext& context, Options& options,
                      std::string_view name, bool of_view) {
  if (duckdb::IsIndexStorageParameter(name)) {
    return;
  }
  RequireAlterableOption(name, of_view);
  options.erase(name);
  TakeSessionValue(context, options, name);
}

uint32_t RefreshInterval(duckdb::ClientContext& context,
                         const duckdb::Value* given, bool of_view) {
  if (!of_view) {
    if (given) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("option \"", kReindexIntervalSetting,
                              "\" only applies to view-backed inverted "
                              "indexes"));
    }
    return 0;
  }
  duckdb::Value value;
  if (given) {
    value =
      connector::ValidateSetting(context, kReindexIntervalSetting, *given);
  } else {
    ConnectionContext::Get(context).TryGetCurrentSetting(
      kReindexIntervalSetting, value);
  }
  return value.IsNull() ? 0 : value.GetValue<uint32_t>();
}

Object MakeRefreshJob(const Change& change, const Object& index,
                      uint32_t milliseconds) {
  const auto& view = change.View();
  const auto oid = index.header.oid;
  auto job = std::make_shared<JobDefinition>();
  job->schedule = Every(milliseconds);
  job->work = oid;
  const auto& relation = view.Get(index.header.parent);
  job->place = view.PlaceOf(relation);
  auto header = NewHeader(change, Kind::Job, change.NewOid(IsSession(oid)),
                          relation.header.parent, index.header.name);
  header.owner = 0;
  return {.header = std::move(header), .definition = std::move(job)};
}

void SetRefreshInterval(Change& change, const Object& index,
                        uint32_t milliseconds) {
  const auto* job = RefreshJobOf(change, index);
  if (milliseconds == 0) {
    if (job) {
      change.Drop(job->header.oid);
    }
    return;
  }
  if (!job) {
    change.PutNamed(MakeRefreshJob(change, index, milliseconds));
    return;
  }
  auto definition = std::make_shared<JobDefinition>(job->As<JobDefinition>());
  definition->schedule = Every(milliseconds);
  change.Put(*job, std::move(definition));
}

}  // namespace sdb::catalog

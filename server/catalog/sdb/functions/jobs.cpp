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

#include "server/catalog/sdb/functions/jobs.hpp"

#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/app/job_scheduler.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/system/listing.hpp"
#include "server/catalog/view.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

namespace listed = duckdb::listed;

using duckdb::Col;

struct JobRow : duckdb::ListedObject {
  JobStatus status;
};

const catalog::JobDefinition& DefinitionOf(const JobRow& row) {
  return row.object->As<catalog::JobDefinition>();
}

duckdb::LogicalType TimeType() { return duckdb::LogicalType::TIMESTAMP_TZ; }

duckdb::Value Time(duckdb::timestamp_t value) {
  return duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{value});
}

duckdb::Value TimeIf(bool known, duckdb::timestamp_t value) {
  return known ? Time(value) : duckdb::Value{TimeType()};
}

bool Ran(const JobRow& row) { return row.status.run_count != 0; }

std::string BodyOf(const JobRow& row) {
  const auto& work = DefinitionOf(row).work;
  if (const auto* script = std::get_if<std::string>(&work)) {
    return *script;
  }
  const auto& view = *row.schema->view;
  const catalog::Printer printer{view, view.PlaceOf(*row.object)};
  return absl::StrCat("REINDEX INDEX ",
                      printer.Name(view.Get(std::get<catalog::Oid>(work))));
}

constexpr std::tuple kJobColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"job_name", listed::kName},
  Col{"job_oid", listed::kOid},
  Col{"schedule",
      [](const JobRow& row) {
        return catalog::ScheduleText(DefinitionOf(row).schedule);
      }},
  Col{"schedule_kind",
      [](const JobRow& row) {
        return magic_enum::enum_name(DefinitionOf(row).schedule.kind);
      }},
  Col{"schedule_interval",
      [](const JobRow& row) {
        return duckdb::Value::INTERVAL(DefinitionOf(row).schedule.interval);
      },
      [] { return duckdb::LogicalType::INTERVAL; }},
  Col{"schedule_offset",
      [](const JobRow& row) {
        return duckdb::Value::INTERVAL(DefinitionOf(row).schedule.offset);
      },
      [] { return duckdb::LogicalType::INTERVAL; }},
  Col{"schedule_randomize",
      [](const JobRow& row) {
        return duckdb::Value::INTERVAL(DefinitionOf(row).schedule.randomize);
      },
      [] { return duckdb::LogicalType::INTERVAL; }},
  Col{"suspended",
      [](const JobRow& row) { return DefinitionOf(row).suspended; }},
  Col{"running", [](const JobRow& row) { return row.status.running != 0; }},
  Col{"next_run",
      [](const JobRow& row) {
        return TimeIf(row.status.scheduled, row.status.next_run);
      },
      TimeType},
  Col{"last_start",
      [](const JobRow& row) {
        return TimeIf(Ran(row), row.status.last_run.start);
      },
      TimeType},
  Col{"last_finish",
      [](const JobRow& row) {
        return TimeIf(Ran(row), row.status.last_run.finish);
      },
      TimeType},
  Col{"last_status",
      [](const JobRow& row) -> std::optional<std::string_view> {
        if (!Ran(row)) {
          return std::nullopt;
        }
        return row.status.last_run.success ? "success" : "failed";
      }},
  Col{"last_error",
      [](const JobRow& row) {
        const auto& run = row.status.last_run;
        return Ran(row) && !run.success ? &run.error : nullptr;
      }},
  Col{"run_count", [](const JobRow& row) { return row.status.run_count; }},
  Col{"failure_count",
      [](const JobRow& row) { return row.status.failure_count; }},
  Col{"comment", listed::kComment},
  Col{"body", BodyOf},
  Col{"sql", listed::kSql},
  Col{"temporary", listed::kTemporary},
};

duckdb::CatalogRows<JobRow> ListJobs(duckdb::ClientContext& context,
                                     duckdb::TableFunctionInitInput& input) {
  auto catalog = duckdb::ListCatalog(context, input);
  catalog::Observer observer{ConnectionContext::Get(context).View(),
                             *catalog.role};
  std::vector<JobRow> rows;
  for (auto& found : duckdb::ListObjects(
         context, catalog, catalog::NameSet::Jobs, {catalog::Kind::Job})) {
    const auto* job = found.object->running.get();
    if (!job || !observer.Sees(*found.object)) {
      continue;
    }
    auto status = found.object->RunningAs<JobState>().Status();
    rows.push_back({std::move(found), std::move(status)});
  }
  return {std::move(catalog), std::move(rows)};
}

constexpr std::tuple kRunColumns{
  Col{"database_name",
      [](const JobRunRecord& run) -> const auto& { return run.place; }},
  Col{"schema_name",
      [](const JobRunRecord& run) -> const auto& { return run.schema; }},
  Col{"job_name",
      [](const JobRunRecord& run) -> const auto& { return run.name; }},
  Col{"trigger",
      [](const JobRunRecord& run) -> std::string_view {
        return run.manual ? "manual" : "schedule";
      }},
  Col{"start_time", [](const JobRunRecord& run) { return Time(run.start); },
      TimeType},
  Col{"finish_time", [](const JobRunRecord& run) { return Time(run.finish); },
      TimeType},
  Col{"success", [](const JobRunRecord& run) { return run.success; }},
  Col{
    "error",
    [](const JobRunRecord& run) { return run.success ? nullptr : &run.error; }},
};

duckdb::ListedRows<JobRunRecord> ListRuns(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  std::vector<JobRunRecord> rows;
  auto* scheduler = JobScheduler::Instance();
  if (!scheduler) {
    return rows;
  }
  const auto& view = ConnectionContext::Get(context).View();
  const auto& role = catalog::RunRole(context, input.scope);
  catalog::Observer observer{view, role};
  for (auto& run : scheduler->GetHistory()) {
    const auto& place = view.Find(run.place_oid);
    if (!place || !observer.Sees(*place)) {
      continue;
    }
    if (!role.superuser) {
      const auto& job = view.Find(run.job_oid);
      if (!job || !observer.Sees(*job)) {
        continue;
      }
    }
    rows.push_back(std::move(run));
  }
  return rows;
}

}  // namespace

void RegisterJobFunctions(duckdb::BuiltinFunctions& loader) {
  auto jobs =
    duckdb::ListingFunction<kJobColumns, ListJobs,
                            duckdb::CatalogListingBindData::Bind>("sdb_jobs");
  jobs.pushdown_complex_filter = duckdb::CatalogListingBindData::PushFilters;
  loader.AddFunction(std::move(jobs));
  loader.AddFunction(
    duckdb::ListingFunction<kRunColumns, ListRuns>("sdb_job_runs"));
}

}  // namespace sdb::connector

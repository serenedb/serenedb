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

#include "connector/functions/jobs.h"

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry_retriever.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/table/catalog_listing.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/entry/job.h"
#include "connector/functions/run_listing.h"
#include "jobs/scheduler.h"

namespace sdb::connector {
namespace {

using duckdb::Col;

struct ListedJob {
  catalog::JobCatalogEntry& entry;
  JobStatus status;
  bool scheduled = false;
};

bool Ran(const ListedJob& row) { return row.status.run_count > 0; }

bool Failed(const ListedJob& row) {
  return Ran(row) && !row.status.last_run.success;
}

std::optional<duckdb::timestamp_tz_t> TimeIf(bool known,
                                             duckdb::timestamp_t time) {
  return known ? std::optional{duckdb::timestamp_tz_t{time}} : std::nullopt;
}

constexpr auto kInterval = [] -> duckdb::LogicalType {
  return duckdb::LogicalType::INTERVAL;
};

constexpr std::tuple kJobColumns{
  Col{"database_name",
      [](auto& row) -> auto& { return row.entry.catalog.GetName(); }},
  Col{"database_oid", [](auto& row) { return row.entry.catalog.GetOid(); }},
  Col{"schema_name", [](auto& row) { return row.entry.ParentSchemaName(); }},
  Col{"job_name", duckdb::listed::NAME},
  Col{"job_oid", duckdb::listed::OID},
  Col{"schedule", [](auto& row) { return row.entry.Schedule().ToString(); }},
  Col{
    "schedule_kind",
    [](auto& row) { return magic_enum::enum_name(row.entry.Schedule().kind); }},
  Col{"schedule_interval",
      [](auto& row) -> auto& { return row.entry.Schedule().interval; },
      kInterval},
  Col{"schedule_offset",
      [](auto& row) -> auto& { return row.entry.Schedule().offset; },
      kInterval},
  Col{"schedule_randomize",
      [](auto& row) -> auto& { return row.entry.Schedule().randomize; },
      kInterval},
  Col{"suspended", [](auto& row) { return row.entry.Suspended(); }},
  Col{"running", [](auto& row) { return row.status.running > 0; }},
  Col{"next_run",
      [](auto& row) {
        return TimeIf(row.scheduled && !row.status.suspended,
                      row.status.next_run);
      }},
  Col{"last_start",
      [](auto& row) { return TimeIf(Ran(row), row.status.last_run.start); }},
  Col{"last_finish",
      [](auto& row) { return TimeIf(Ran(row), row.status.last_run.finish); }},
  Col{"last_status",
      [](auto& row) {
        return Ran(row) ? std::optional{Failed(row) ? "failed" : "success"}
                        : std::nullopt;
      }},
  Col{"last_error",
      [](auto& row) {
        return Failed(row) ? &row.status.last_run.error : nullptr;
      }},
  Col{"run_count", [](auto& row) { return row.status.run_count; }},
  Col{"failure_count", [](auto& row) { return row.status.failure_count; }},
  Col{"comment", duckdb::listed::COMMENT},
  Col{"body",
      [](auto& row) {
        return duckdb::CreateJobInfo::BodyToString(row.entry.Body());
      }},
  Col{"sql", duckdb::listed::SQL},
};

duckdb::ListedRows<ListedJob> ListJobs(duckdb::ClientContext& context,
                                       duckdb::TableFunctionInitInput& input) {
  std::vector<ListedJob> rows;
  const auto holds_jobs = [](duckdb::AttachedDatabase& database) {
    return catalog::IsSereneDB(database.GetCatalog()) && !database.IsReadOnly();
  };
  const duckdb::CatalogEntryRetriever retriever{
    context, duckdb::Role(context, input.bound_role)};
  for (auto& schema :
       duckdb::Catalog::GetAllSchemas(retriever, false, holds_jobs)) {
    duckdb::Catalog::ScanListedEntries(
      retriever, schema.get(), duckdb::CatalogType::JOB_ENTRY,
      [&](duckdb::CatalogEntry& entry) {
        rows.emplace_back(entry.Cast<catalog::JobCatalogEntry>());
      });
  }
  for (auto& [job, status, scheduled] : rows) {
    auto& state = *job.State();
    absl::MutexLock lock{&state.mutex};
    status = state.status;
    scheduled = state.timer != 0;
  }
  return rows;
}

constexpr std::tuple kJobRunColumns{
  Col{"database_name", &JobRunRecord::catalog},
  Col{"schema_name", &JobRunRecord::schema},
  Col{"job_name", &JobRunRecord::name},
  Col{"trigger", [](auto& run) { return run.manual ? "manual" : "schedule"; }},
  Col{"start_time", kRunStart},
  Col{"finish_time", kRunFinish},
  Col{"success", &JobRunRecord::success},
  Col{"error", [](auto& run) { return run.success ? nullptr : &run.error; }},
};

duckdb::ListedRows<JobRunRecord> ListJobRuns(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto* scheduler = JobScheduler::Instance();
  return VisibleRuns<catalog::JobCatalogEntry>(
    context, input,
    scheduler ? scheduler->GetHistory() : std::vector<JobRunRecord>{});
}

}  // namespace

void RegisterJobFunctions(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader{db};
  loader.AddFunction(
    duckdb::ListingFunction<kJobColumns, ListJobs>("sdb_jobs"));
  loader.AddFunction(
    duckdb::ListingFunction<kJobRunColumns, ListJobRuns>("sdb_job_runs"));
}

}  // namespace sdb::connector

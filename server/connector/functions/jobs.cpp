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
#include <iresearch/catalog/entry_lookup_info.hpp>
#include <iresearch/common/numeric_utils.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/parser/qualified_name.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "catalog/entry/job.h"
#include "jobs/scheduler.h"

namespace sdb::connector {
namespace {

struct JobsState final : duckdb::GlobalTableFunctionState {
  std::vector<duckdb::reference<catalog::JobCatalogEntry>> entries;
  size_t offset = 0;
};

struct JobRunsState final : duckdb::GlobalTableFunctionState {
  std::vector<JobRunRecord> runs;
  size_t offset = 0;
};

struct ExecuteJobData final : duckdb::TableFunctionData {
  explicit ExecuteJobData(catalog::JobCatalogEntry& job_p) : job{job_p} {}

  catalog::JobCatalogEntry& job;
};

duckdb::Value OptionalTimestamp(bool valid, duckdb::timestamp_t value) {
  return valid ? duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{value})
               : duckdb::Value{duckdb::LogicalType::TIMESTAMP_TZ};
}

duckdb::Value Count(uint64_t value) {
  return duckdb::Value::BIGINT(duckdb::NumericCast<int64_t>(value));
}

duckdb::unique_ptr<duckdb::FunctionData> JobsBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  duckdb::vector<duckdb::LogicalType>& return_types,
  duckdb::vector<duckdb::Identifier>& names) {
  const auto add = [&](std::string_view name, duckdb::LogicalType type) {
    names.emplace_back(name);
    return_types.emplace_back(std::move(type));
  };
  add("database_name", duckdb::LogicalType::VARCHAR);
  add("database_oid", duckdb::LogicalType::BIGINT);
  add("schema_name", duckdb::LogicalType::VARCHAR);
  add("job_name", duckdb::LogicalType::VARCHAR);
  add("job_oid", duckdb::LogicalType::BIGINT);
  add("schedule", duckdb::LogicalType::VARCHAR);
  add("schedule_kind", duckdb::LogicalType::VARCHAR);
  add("schedule_interval", duckdb::LogicalType::INTERVAL);
  add("schedule_offset", duckdb::LogicalType::INTERVAL);
  add("schedule_randomize", duckdb::LogicalType::INTERVAL);
  add("suspended", duckdb::LogicalType::BOOLEAN);
  add("running", duckdb::LogicalType::BOOLEAN);
  add("next_run", duckdb::LogicalType::TIMESTAMP_TZ);
  add("last_start", duckdb::LogicalType::TIMESTAMP_TZ);
  add("last_finish", duckdb::LogicalType::TIMESTAMP_TZ);
  add("last_status", duckdb::LogicalType::VARCHAR);
  add("last_error", duckdb::LogicalType::VARCHAR);
  add("run_count", duckdb::LogicalType::BIGINT);
  add("failure_count", duckdb::LogicalType::BIGINT);
  add("comment", duckdb::LogicalType::VARCHAR);
  add("body", duckdb::LogicalType::VARCHAR);
  add("sql", duckdb::LogicalType::VARCHAR);
  return nullptr;
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState> JobsInit(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto result = duckdb::make_uniq<JobsState>();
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
        result->entries.emplace_back(entry.Cast<catalog::JobCatalogEntry>());
      });
  }
  return result;
}

void JobsExecute(duckdb::ClientContext& context,
                 duckdb::TableFunctionInput& input, duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<JobsState>();
  duckdb::idx_t count = 0;
  while (state.offset < state.entries.size() && count < STANDARD_VECTOR_SIZE) {
    auto& job = state.entries[state.offset++].get();
    JobStatus status;
    bool scheduled;
    {
      absl::MutexLock lock{&job.State()->mutex};
      status = job.State()->status;
      scheduled = job.State()->timer != 0;
    }
    const bool ran = status.run_count > 0;
    const auto& last_run = status.last_run;
    duckdb::idx_t col = 0;
    output.data[col++].SetValue(count, duckdb::Value{job.catalog.GetName()});
    output.data[col++].SetValue(count, Count(job.catalog.GetOid()));
    output.data[col++].SetValue(count, duckdb::Value{job.ParentSchemaName()});
    output.data[col++].SetValue(count, duckdb::Value{job.name});
    output.data[col++].SetValue(count, Count(job.oid));
    output.data[col++].SetValue(count,
                                duckdb::Value{job.Schedule().ToString()});
    output.data[col++].SetValue(
      count, duckdb::Value{magic_enum::enum_name(job.Schedule().kind)});
    output.data[col++].SetValue(count, job.Schedule().interval);
    output.data[col++].SetValue(count, job.Schedule().offset);
    output.data[col++].SetValue(count, job.Schedule().randomize);
    output.data[col++].SetValue(count, duckdb::Value::BOOLEAN(job.Suspended()));
    output.data[col++].SetValue(count,
                                duckdb::Value::BOOLEAN(status.running > 0));
    output.data[col++].SetValue(
      count,
      OptionalTimestamp(scheduled && !status.suspended, status.next_run));
    output.data[col++].SetValue(count, OptionalTimestamp(ran, last_run.start));
    output.data[col++].SetValue(count, OptionalTimestamp(ran, last_run.finish));
    output.data[col++].SetValue(
      count, ran ? duckdb::Value{last_run.success ? "success" : "failed"}
                 : duckdb::Value{});
    output.data[col++].SetValue(count, ran && !last_run.success
                                         ? duckdb::Value{last_run.error}
                                         : duckdb::Value{});
    output.data[col++].SetValue(count, Count(status.run_count));
    output.data[col++].SetValue(count, Count(status.failure_count));
    output.data[col++].SetValue(count, job.comment);
    output.data[col++].SetValue(
      count, duckdb::Value{duckdb::CreateJobInfo::BodyToString(job.Body())});
    output.data[col++].SetValue(count, duckdb::Value{job.ToSQL()});
    ++count;
  }
  output.SetCardinalityUnsafe(count);
}

duckdb::unique_ptr<duckdb::FunctionData> JobRunsBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  duckdb::vector<duckdb::LogicalType>& return_types,
  duckdb::vector<duckdb::Identifier>& names) {
  const auto add = [&](std::string_view name, duckdb::LogicalType type) {
    names.emplace_back(name);
    return_types.emplace_back(std::move(type));
  };
  add("database_name", duckdb::LogicalType::VARCHAR);
  add("schema_name", duckdb::LogicalType::VARCHAR);
  add("job_name", duckdb::LogicalType::VARCHAR);
  add("trigger", duckdb::LogicalType::VARCHAR);
  add("start_time", duckdb::LogicalType::TIMESTAMP_TZ);
  add("finish_time", duckdb::LogicalType::TIMESTAMP_TZ);
  add("success", duckdb::LogicalType::BOOLEAN);
  add("error", duckdb::LogicalType::VARCHAR);
  return nullptr;
}

duckdb::unique_ptr<duckdb::GlobalTableFunctionState> JobRunsInit(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto result = duckdb::make_uniq<JobRunsState>();
  auto* scheduler = JobScheduler::Instance();
  if (!scheduler) {
    return result;
  }
  irs::containers::FlatHashMap<duckdb::idx_t, catalog::SereneDBCatalog*>
    databases;
  const auto& role = duckdb::Role(context, input.bound_role);
  const duckdb::CatalogEntryRetriever retriever{context, role};
  for (auto& database :
       duckdb::DatabaseManager::Get(context).GetDatabases(context)) {
    if (catalog::IsSereneDB(database->GetCatalog()) &&
        retriever.Shows(*database)) {
      databases.emplace(
        database->oid,
        &database->GetCatalog().Cast<catalog::SereneDBCatalog>());
    }
  }
  for (auto& run : scheduler->GetHistory()) {
    const auto database = databases.find(run.database_oid);
    if (database == databases.end()) {
      continue;
    }
    if (!role.is_superuser) {
      auto& catalog = *database->second;
      auto job = catalog.FindIn<catalog::JobCatalogEntry>(
        catalog.GetCatalogTransaction(context), run.job_oid);
      if (!job || !retriever.Shows(*job)) {
        continue;
      }
    }
    result->runs.emplace_back(std::move(run));
  }
  return result;
}

void JobRunsExecute(duckdb::ClientContext& context,
                    duckdb::TableFunctionInput& input,
                    duckdb::DataChunk& output) {
  auto& state = input.global_state->Cast<JobRunsState>();
  duckdb::idx_t count = 0;
  while (state.offset < state.runs.size() && count < STANDARD_VECTOR_SIZE) {
    const auto& run = state.runs[state.offset++];
    duckdb::idx_t col = 0;
    output.data[col++].SetValue(count, duckdb::Value{run.catalog});
    output.data[col++].SetValue(count, duckdb::Value{run.schema});
    output.data[col++].SetValue(count, duckdb::Value{run.name});
    output.data[col++].SetValue(
      count, duckdb::Value{run.manual ? "manual" : "schedule"});
    output.data[col++].SetValue(
      count, duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{run.start}));
    output.data[col++].SetValue(
      count, duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t{run.finish}));
    output.data[col++].SetValue(count, duckdb::Value::BOOLEAN(run.success));
    output.data[col++].SetValue(
      count, run.success ? duckdb::Value{} : duckdb::Value{run.error});
    ++count;
  }
  output.SetCardinalityUnsafe(count);
}

duckdb::unique_ptr<duckdb::FunctionData> ExecuteJobBind(
  duckdb::ClientContext& context, duckdb::TableFunctionBindInput& input,
  duckdb::vector<duckdb::LogicalType>& return_types,
  duckdb::vector<duckdb::Identifier>& names) {
  return_types.emplace_back(duckdb::LogicalType::BOOLEAN);
  names.emplace_back("Success");
  if (input.inputs[0].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Job name cannot be NULL"));
  }
  const auto name = input.binder->BindTableName(duckdb::QualifiedName::Parse(
    duckdb::StringValue::Get(input.inputs[0]),
    duckdb::Settings::Get<duckdb::PreserveIdentifierCaseSetting>(context)));
  auto entry = input.binder->EntryRetriever().GetEntry(
    duckdb::AclMode::Own,
    duckdb::EntryLookupInfo{duckdb::CatalogType::JOB_ENTRY, name},
    duckdb::OnEntryNotFound::THROW_EXCEPTION);
  return duckdb::make_uniq<ExecuteJobData>(
    entry->Cast<catalog::JobCatalogEntry>());
}

void ExecuteJobExecute(duckdb::ClientContext& context,
                       duckdb::TableFunctionInput& input,
                       duckdb::DataChunk& output) {
  auto* scheduler = JobScheduler::Instance();
  if (!scheduler) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Jobs run only in the server"));
  }
  scheduler->Execute(context, input.bind_data->Cast<ExecuteJobData>().job);
}

}  // namespace

void RegisterJobFunctions(duckdb::DatabaseInstance& db) {
  duckdb::ExtensionLoader loader{db, "serenedb"};
  loader.RegisterFunction(
    duckdb::TableFunction{"sdb_jobs", {}, JobsExecute, JobsBind, JobsInit});
  loader.RegisterFunction(duckdb::TableFunction{
    "sdb_job_runs", {}, JobRunsExecute, JobRunsBind, JobRunsInit});
  loader.RegisterFunction(duckdb::TableFunction{"execute_job",
                                                {duckdb::LogicalType::VARCHAR},
                                                ExecuteJobExecute,
                                                ExecuteJobBind});
}

}  // namespace sdb::connector

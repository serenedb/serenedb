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

#include "server/catalog/entry/job.hpp"

#include "server/catalog/entry/schema.hpp"
#include "server/session/client_context.hpp"
#include "server/parser/parsed_data/alter_job_info.hpp"
#include "server/parser/parsed_data/alter_table_info.hpp"
#include <utility>

#include "server/catalog/store/catalog.hpp"
#include "server/catalog/store/transaction.hpp"
#include "server/app/job_scheduler.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::catalog {

JobCatalogEntry::JobCatalogEntry(duckdb::Catalog& catalog,
                                 duckdb::SchemaCatalogEntry& schema,
                                 duckdb::CreateJobInfo& info,
                                 std::shared_ptr<JobState> state)
  : duckdb::StandardEntry{duckdb::CatalogType::JOB_ENTRY, schema, catalog,
                          info.GetQualifiedName().Name(), info.oid},
    _schedule{info.schedule},
    _suspended{info.suspended},
    _body{duckdb::CreateJobInfo::CopyBody(info.body)},
    _state{std::move(state)} {
  temporary = info.temporary;
  comment = info.comment;
  tags = info.tags;
  dependencies = info.dependencies;
  permissions = info.permissions;
}

std::unique_ptr<duckdb::CreateInfo> JobCatalogEntry::GetInfo() const {
  auto info = std::make_unique<duckdb::CreateJobInfo>();
  info->SetQualifiedName(GetQualifiedName(name));
  info->schedule = _schedule;
  info->suspended = _suspended;
  info->body = duckdb::CreateJobInfo::CopyBody(_body);
  info->temporary = temporary;
  info->comment = comment;
  info->tags = tags;
  info->dependencies = dependencies;
  return std::move(info);
}

std::unique_ptr<duckdb::CatalogEntry> JobCatalogEntry::Copy(
  duckdb::ClientContext& context) const {
  auto info = GetInfo();
  return std::make_unique<JobCatalogEntry>(catalog, ParentSchema(context),
                                           info->Cast<duckdb::CreateJobInfo>(),
                                           _state);
}

std::unique_ptr<duckdb::CatalogEntry> JobCatalogEntry::AlterEntry(
  duckdb::ClientContext& context, duckdb::AlterInfo& info) {
  ScheduleAtCommit(context);
  if (info.type == duckdb::AlterType::CHANGE_OWNERSHIP) {
    return Copy(context);
  }
  if (info.type == duckdb::AlterType::REPLACE_DEFINITION) {
    return std::make_unique<JobCatalogEntry>(
      catalog, ParentSchema(context),
      info.Cast<duckdb::ReplaceDefinitionInfo>()
        .definition->Cast<duckdb::CreateJobInfo>(),
      _state);
  }
  if (info.type != duckdb::AlterType::ALTER_JOB) {
    return duckdb::StandardEntry::AlterEntry(context, info);
  }
  const auto& alter = info.Cast<duckdb::AlterJobInfo>();
  auto copy = GetInfo();
  auto& next = copy->Cast<duckdb::CreateJobInfo>();
  switch (alter.alter_job_type) {
    case duckdb::AlterJobType::SUSPEND:
      next.suspended = true;
      break;
    case duckdb::AlterJobType::RESUME:
      next.suspended = false;
      break;
    case duckdb::AlterJobType::SET_SCHEDULE:
      VerifySchedule(alter.schedule);
      next.schedule = alter.schedule;
      break;
    case duckdb::AlterJobType::RENAME:
      return duckdb::StandardEntry::AlterEntry(context, info);
  }
  return std::make_unique<JobCatalogEntry>(catalog, ParentSchema(context), next,
                                           _state);
}

void JobCatalogEntry::ScheduleAtCommit(duckdb::ClientContext& context) const {
  if (catalog.GetAttached().IsReadOnly()) {
    return;
  }
  auto& serene = catalog.Cast<SereneDBCatalog>();
  SessionOf(context, catalog).DeferToCommit([&serene, oid = oid] {
    auto* jobs = JobScheduler::Instance();
    const CommittedView view;
    auto entry = serene.FindIn<JobCatalogEntry>(
      view.Transaction(serene.GetDatabase()), oid);
    if (jobs && entry) {
      jobs->Schedule(*entry);
    }
  });
}

void JobCatalogEntry::OnDrop() {
  std::shared_ptr<duckdb::AttachedDatabase> temporary;
  absl::MutexLock lock{&_state->mutex};
  _state->dropped = true;
  temporary = std::move(_state->temporary);
  for (const auto& context : _state->contexts) {
    context->Interrupt();
  }
}

void ForEachJob(BaseCatalog& catalog,
                const std::function<void(JobCatalogEntry&)>& callback) {
  catalog.ScanSchemas([&](Schema& schema) {
    schema.Scan(duckdb::CatalogType::JOB_ENTRY,
                [&](duckdb::CatalogEntry& entry) {
                  callback(entry.Cast<JobCatalogEntry>());
                });
  });
}

}  // namespace sdb::catalog

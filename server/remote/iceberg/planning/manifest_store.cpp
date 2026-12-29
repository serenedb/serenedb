////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/planning/manifest_store.hpp"

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/multi_file/states.hpp"
#include "server/remote/iceberg/logging.hpp"
#include "server/remote/iceberg/planning/metadata_io/avro_scan.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_list_reader.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"
#include "server/remote/iceberg/utils.hpp"

namespace duckdb {

struct IcebergManifestScanningState {
  IcebergManifestScanningState(
    ClientContext& context, std::unique_ptr<AvroScan> scan,
    std::vector<IcebergManifestListEntry>& list_entries)
    : context(context),
      executor(context),
      scan(std::move(scan)),
      list_entries(list_entries),
      in_progress_tasks(0) {}

  ClientContext& context;
  TaskExecutor executor;
  std::unique_ptr<AvroScan> scan;
  std::vector<IcebergManifestListEntry>& list_entries;
  std::atomic<idx_t> in_progress_tasks;
};

struct IcebergDeleteManifestLoadState {
  absl::Mutex lock;
  bool complete = false;
  std::exception_ptr error;
  std::vector<idx_t> manifest_indexes;
  std::vector<IcebergManifestListEntry> manifests;
  std::shared_ptr<IcebergManifestScanningState> scan_state;
};

namespace {

class ManifestReadTask : public BaseExecutorTask {
 public:
  explicit ManifestReadTask(IcebergManifestScanningState& state)
    : BaseExecutorTask(state.executor),
      state(state),
      reader(std::make_unique<manifest_file::ManifestReader>(*state.scan)) {}

  ~ManifestReadTask() override { AccountFinished(); }

  //! One manifest read per step. The wrapper loops this while draining and
  //! yields between steps.
  TaskExecutionResult ExecuteTaskStep() override {
    if (!reader->Finished()) {
      reader->Read();
      return TaskExecutionResult::TASK_NOT_FINISHED;
    }
    AccountFinished();
    return TaskExecutionResult::TASK_FINISHED;
  }

  void Cancel() override { AccountFinished(); }

  std::string TaskType() const override { return "IcebergManifestReadTask"; }

 private:
  void AccountFinished() {
    if (!accounted.exchange(true)) {
      --state.in_progress_tasks;
    }
  }

  IcebergManifestScanningState& state;
  std::unique_ptr<manifest_file::ManifestReader> reader;
  std::atomic<bool> accounted{false};
};

}  // namespace

IcebergManifestStore::IcebergManifestStore(absl::Mutex& lock_p,
                                           IcebergScanPlanContext context_p)
  : lock(lock_p), context(std::move(context_p)) {}

void IcebergManifestStore::LoadManifestList() {
  if (manifest_list_loaded) {
    return;
  }

  auto& snapshot_info = context.snapshot;
  if (snapshot_info.snapshot) {
    auto& iceberg_path = context.path;
    auto& snapshot = *snapshot_info.snapshot;
    auto& metadata = context.metadata;

    std::vector<IcebergManifestListEntry> manifest_list_entries;
    if (context.pending) {
      manifest_list_entries = context.pending->base->entries;
    } else {
      if (!snapshot.manifests.empty()) {
        IcebergManifestList::LoadManifestFiles(
          snapshot_info, metadata, context.context, manifest_list_entries);
      } else {
        auto manifest_list_full_path =
          context.options.allow_moved_paths
            ? IcebergUtils::GetFullPath(iceberg_path, metadata.location,
                                        snapshot.manifest_list)
            : snapshot.manifest_list;
        auto scan = AvroScan::ScanManifestList(
          snapshot_info, metadata, context.context, manifest_list_full_path,
          manifest_list_entries);
        auto manifest_list_reader =
          std::make_unique<manifest_list::ManifestListReader>(*scan);
        while (!manifest_list_reader->Finished()) {
          manifest_list_reader->Read();
        }
      }
    }

    for (auto& manifest_list_entry : manifest_list_entries) {
      if (manifest_list_entry.file.content ==
          IcebergManifestContentType::DATA) {
        committed_data_manifests.push_back(std::move(manifest_list_entry));
      } else {
        D_ASSERT(manifest_list_entry.file.content ==
                 IcebergManifestContentType::DELETE);
        committed_delete_manifests.push_back(std::move(manifest_list_entry));
      }
    }

    auto& data_manifests = committed_data_manifests;
    eagerly_loaded_data_manifests.resize(data_manifests.size(), false);
    std::vector<idx_t> manifests_to_eagerly_load;
    for (idx_t manifest_idx = 0; manifest_idx < data_manifests.size();
         manifest_idx++) {
      auto& manifest = data_manifests[manifest_idx];
      if (manifest.HasManifestEntries()) {
        eagerly_loaded_data_manifests[manifest_idx] = true;
        if (!manifest.file.counts || !manifest.file.counts->Complete()) {
          manifest.file.SetCountsFromEntries(manifest.GetManifestEntries());
        }
        continue;
      }

      auto& counts = manifest.file.counts;
      if (!counts || !counts->FilesComplete()) {
        manifests_to_eagerly_load.push_back(manifest_idx);
        continue;
      }

      idx_t reserve_size = *counts->existing_files_count +
                           *counts->added_files_count +
                           *counts->deleted_files_count;
      manifest.GetOrCreateManifestEntries().reserve(reserve_size);
    }

    if (!manifests_to_eagerly_load.empty()) {
      auto scan = AvroScan::ScanManifest(
        context.snapshot, data_manifests, context.options, context.path,
        context.metadata, context.context, nullptr, manifests_to_eagerly_load);
      auto reader = std::make_unique<manifest_file::ManifestReader>(*scan);
      while (!reader->Finished()) {
        reader->Read();
      }
      for (auto manifest_idx : manifests_to_eagerly_load) {
        auto& manifest = data_manifests[manifest_idx];
        manifest.file.SetCountsFromEntries(manifest.GetManifestEntries());
        eagerly_loaded_data_manifests[manifest_idx] = true;
      }
    }
  }

  if (context.pending) {
    auto sequence_number = context.metadata.last_sequence_number + 1;
    auto next_row_id = context.pending->base->next_row_id;
    for (const auto& rows : context.pending->rows) {
      for (const auto& pending_manifest : rows->manifests) {
        auto manifest_list_entry = pending_manifest.CreateScanEntry(
          context.metadata, sequence_number, next_row_id);
        switch (manifest_list_entry.file.content) {
          case IcebergManifestContentType::DATA:
            transaction_data_manifests.push_back(
              std::move(manifest_list_entry));
            break;
          case IcebergManifestContentType::DELETE:
            transaction_delete_manifests.push_back(
              std::move(manifest_list_entry));
            break;
          default:
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
              ERR_MSG("IcebergManifestContentType: ",
                      static_cast<int>(manifest_list_entry.file.content)));
        }
      }
      sequence_number++;
    }
  }

  {
    absl::MutexLock delete_guard(delete_manifest_lock);
    delete_manifest_loads.resize(committed_delete_manifests.size());
  }

  manifest_list_loaded = true;
  DUCKDB_LOG(
    context.context, IcebergLogType,
    "Iceberg metadata phase=manifest_list_loaded data_manifests=%llu "
    "delete_manifests=%llu",
    committed_data_manifests.size() + transaction_data_manifests.size(),
    committed_delete_manifests.size() + transaction_delete_manifests.size());
}

void IcebergManifestStore::StartDataManifestScan(
  const std::vector<bool>& matching_manifests, idx_t filter_count) {
  if (data_manifest_scan_started) {
    return;
  }
  data_manifest_scan_started = true;

  const auto committed_manifest_count = committed_data_manifests.size();
  std::vector<idx_t> selected_committed_manifests;
  for (idx_t manifest_idx = 0; manifest_idx < committed_manifest_count;
       manifest_idx++) {
    if (!matching_manifests[manifest_idx]) {
      continue;
    }
    if (eagerly_loaded_data_manifests[manifest_idx]) {
      auto& entries =
        committed_data_manifests[manifest_idx].GetManifestEntries();
      read_state.PushBatch(
        ManifestReadBatch{manifest_idx, 0, entries.size(), entries.data()});
    } else {
      selected_committed_manifests.push_back(manifest_idx);
    }
  }

  for (idx_t transaction_idx = 0;
       transaction_idx < transaction_data_manifests.size(); transaction_idx++) {
    auto manifest_idx = committed_manifest_count + transaction_idx;
    if (!matching_manifests[manifest_idx]) {
      continue;
    }
    auto& entries =
      transaction_data_manifests[transaction_idx].GetManifestEntries();
    read_state.PushBatch(
      ManifestReadBatch{manifest_idx, 0, entries.size(), entries.data()});
  }

  if (!selected_committed_manifests.empty()) {
    auto data_scan = AvroScan::ScanManifest(
      context.snapshot, committed_data_manifests, context.options, context.path,
      context.metadata, context.context, &read_state,
      selected_committed_manifests);
    data_manifest_read_state = std::make_unique<IcebergManifestScanningState>(
      context.context, std::move(data_scan), committed_data_manifests);
    data_manifest_scan_files = selected_committed_manifests.size();
  }

  idx_t selected_manifest_count = 0;
  for (auto matches : matching_manifests) {
    selected_manifest_count += matches;
  }
  DUCKDB_LOG(context.context, IcebergLogType,
             "Iceberg metadata phase=data_manifest_scan_started "
             "selected_data_manifests=%llu "
             "total_data_manifests=%llu filters=%llu",
             selected_manifest_count, matching_manifests.size(), filter_count);
}

void IcebergManifestStore::ReadDeleteManifests(
  std::span<const idx_t> manifest_indexes, idx_t filter_count) {
  std::shared_ptr<IcebergDeleteManifestLoadState> new_load;
  std::vector<std::shared_ptr<IcebergDeleteManifestLoadState>> required_loads;
  idx_t committed_manifest_count;
  {
    absl::MutexLock guard(lock);
    absl::MutexLock delete_guard(delete_manifest_lock);
    committed_manifest_count = committed_delete_manifests.size();
    auto total_manifest_count =
      committed_manifest_count + transaction_delete_manifests.size();
    for (auto manifest_idx : manifest_indexes) {
      if (manifest_idx >= total_manifest_count) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Selected delete manifest index ", manifest_idx,
                                " is out of bounds"));
      }
      if (manifest_idx >= committed_manifest_count) {
        continue;
      }
      auto& manifest = committed_delete_manifests[manifest_idx];
      if (manifest.HasManifestEntries()) {
        //! Scan for this manifest is already completed
        continue;
      }
      auto& load = delete_manifest_loads[manifest_idx];
      if (!load) {
        //! No load for this manifest exists yet
        if (!new_load) {
          //! We haven't created a load yet, initialize it here
          new_load = std::make_shared<IcebergDeleteManifestLoadState>();
          required_loads.push_back(new_load);
        }
        //! Set the load for this manifest to indicate it's being loaded
        load = new_load;
        new_load->manifest_indexes.push_back(manifest_idx);
        new_load->manifests.push_back(manifest);
      } else {
        //! A load already exists for this manifest
        bool already_required = false;
        for (auto& required_load : required_loads) {
          if (required_load.get() == load.get()) {
            //! We've already registered a previous manifest that is part of the
            //! same load
            already_required = true;
            break;
          }
        }
        if (!already_required) {
          //! We haven't seen this load yet, add it to our required loads
          required_loads.push_back(load);
        }
      }
    }
  }

  if (new_load) {
    //! At least one of the manifests we need aren't referenced yet, need to
    //! start a scan for it/them
    std::exception_ptr load_error;
    try {
      auto scan = AvroScan::ScanManifest(context.snapshot, new_load->manifests,
                                         context.options, context.path,
                                         context.metadata, context.context);
      new_load->scan_state = std::make_shared<IcebergManifestScanningState>(
        context.context, std::move(scan), new_load->manifests);

      auto& executor = new_load->scan_state->executor;
      auto num_threads =
        std::min<idx_t>(TaskScheduler::QueryThreads(context.context),
                        new_load->manifest_indexes.size());
      new_load->scan_state->in_progress_tasks = num_threads;
      for (idx_t i = 0; i < num_threads; i++) {
        executor.ScheduleTask(
          std::make_unique<ManifestReadTask>(*new_load->scan_state));
      }

      DUCKDB_LOG(context.context, IcebergLogType,
                 "Iceberg metadata phase=delete_manifest_scan_started "
                 "selected_delete_manifests=%llu "
                 "total_delete_manifests=%llu filters=%llu",
                 new_load->manifest_indexes.size(), committed_manifest_count,
                 filter_count);
      executor.WorkOnTasks();

      absl::MutexLock guard(lock);
      for (idx_t load_idx = 0; load_idx < new_load->manifest_indexes.size();
           load_idx++) {
        auto manifest_idx = new_load->manifest_indexes[load_idx];
        auto& target = committed_delete_manifests[manifest_idx];
        auto& source = new_load->manifests[load_idx];
        D_ASSERT(!target.HasManifestEntries());
        target.manifest_entries = std::move(source.manifest_entries);
      }
    } catch (...) {
      load_error = std::current_exception();
    }

    {
      absl::MutexLock guard(new_load->lock);
      new_load->error = std::move(load_error);
      new_load->complete = true;
    }
  }

  for (auto& load : required_loads) {
    absl::MutexLock guard(load->lock);
    auto complete = [&load] { return load->complete; };
    load->lock.Await(absl::Condition(&complete));
    if (load->error) {
      std::rethrow_exception(load->error);
    }
  }
}

std::vector<IcebergDeleteFileReference> IcebergManifestStore::GetDeleteFiles(
  std::span<const idx_t> manifest_indexes) {
  std::vector<IcebergDeleteFileReference> result;
  auto committed_manifest_count = committed_delete_manifests.size();
  auto total_manifest_count =
    committed_manifest_count + transaction_delete_manifests.size();
  for (auto manifest_idx : manifest_indexes) {
    if (manifest_idx >= total_manifest_count) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Selected delete manifest index ", manifest_idx,
                              " is out of bounds"));
    }
    auto& manifest_list_entry =
      manifest_idx < committed_manifest_count
        ? committed_delete_manifests[manifest_idx]
        : transaction_delete_manifests[manifest_idx - committed_manifest_count];
    if (!manifest_list_entry.HasManifestEntries()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Selected delete manifest ", manifest_idx, " was not loaded"));
    }
    auto& manifest_entries = manifest_list_entry.GetManifestEntries();
    for (idx_t entry_idx = 0; entry_idx < manifest_entries.size();
         entry_idx++) {
      auto& manifest_entry = manifest_entries[entry_idx];
      if (manifest_entry.status == IcebergManifestEntryStatusType::DELETED) {
        continue;
      }
      auto& file = manifest_entry.data_file;
      if (context.pending &&
          context.pending->Replaces({file.file_path, file.content_offset})) {
        continue;
      }
      result.push_back({manifest_idx, entry_idx});
    }
  }
  return result;
}

bool IcebergManifestStore::TryGetNextBatch(IcebergDataViewCursor& cursor) {
  if (cursor.has_current_batch || read_state.TryReadBatch(cursor)) {
    return true;
  }
  if (!data_manifest_read_state) {
    return false;
  }
  auto& scan_state = *data_manifest_read_state;
  if (!prefetching) {
    auto& claims =
      downCast<MultiFileGlobalState>(*scan_state.scan->global_state);
    while (true) {
      const auto files = ReadTaskCount();
      claims.claim_budget = files;
      ScheduleReadTasks(files);
      scan_state.executor.WorkOnTasks();
      const bool exhausted = claims.claim_budget != 0;
      claims.claim_budget = DConstants::INVALID_INDEX;
      scan_state.in_progress_tasks = 0;
      if (read_state.TryReadBatch(cursor)) {
        return true;
      }
      if (exhausted) {
        return false;
      }
    }
  }
  auto& scheduler = irs::Runtime::Get().Scheduler();
  auto& executor = scan_state.executor;
  std::shared_ptr<Task> task_to_execute;
  while (scan_state.in_progress_tasks) {
    if (executor.GetTask(task_to_execute)) {
      auto res = task_to_execute->Execute(TaskExecutionMode::PROCESS_PARTIAL);
      if (res == TaskExecutionResult::TASK_NOT_FINISHED) {
        auto& token = *task_to_execute->token;
        scheduler.ScheduleTask(token, std::move(task_to_execute));
      }
      if (read_state.TryReadBatch(cursor)) {
        return true;
      }
    }
    executor.WorkOnTasks();
    break;
  }
  return read_state.TryReadBatch(cursor);
}

void IcebergManifestStore::FinishScanTasks() {
  if (data_manifest_read_state) {
    data_manifest_read_state->executor.WorkOnTasks();
  }
}

idx_t IcebergManifestStore::ReadTaskCount() const {
  return std::max<idx_t>(
    std::min<idx_t>(TaskScheduler::QueryThreads(context.context),
                    data_manifest_scan_files),
    1);
}

void IcebergManifestStore::ScheduleReadTasks(idx_t count) {
  auto& scan_state = *data_manifest_read_state;
  scan_state.in_progress_tasks = count;
  for (idx_t i = 0; i < count; i++) {
    scan_state.executor.ScheduleTask(
      std::make_unique<ManifestReadTask>(scan_state));
  }
}

void IcebergManifestStore::StartPrefetch() {
  if (!data_manifest_read_state || prefetching) {
    return;
  }
  prefetching = true;
  ScheduleReadTasks(ReadTaskCount());
}

void IcebergManifestStore::StopPrefetch() {
  if (!data_manifest_read_state || !prefetching) {
    return;
  }
  auto& scan_state = *data_manifest_read_state;
  auto& claims = downCast<MultiFileGlobalState>(*scan_state.scan->global_state);
  claims.claim_budget = 0;
  try {
    scan_state.executor.WorkOnTasks();
  } catch (...) {
  }
  claims.claim_budget = DConstants::INVALID_INDEX;
  scan_state.in_progress_tasks = 0;
  prefetching = false;
}

const std::vector<IcebergManifestListEntry>&
IcebergManifestStore::DataManifests() {
  return committed_data_manifests;
}

const std::vector<IcebergManifestListEntry>&
IcebergManifestStore::DeleteManifests() {
  return committed_delete_manifests;
}

IcebergManifestStore::~IcebergManifestStore() {
  if (data_manifest_read_state) {
    try {
      data_manifest_read_state->executor.WorkOnTasks();
    } catch (...) {
      //! WorkOnTasks rethrows errors pushed by the manifest-read tasks.
      //! Destructors are implicitly noexcept (and this one can run while
      //! another exception is already unwinding), so letting the error escape
      //! calls std::terminate and aborts the whole process. Errors are still
      //! surfaced on the regular scan path (TryGetNextBatch/FinishScanTasks);
      //! here they can only be swallowed.
    }
  }
}

std::vector<std::reference_wrapper<const IcebergManifestListEntry>>
IcebergManifestStore::TransactionDataManifests() const {
  std::vector<std::reference_wrapper<const IcebergManifestListEntry>> result;
  result.reserve(transaction_data_manifests.size());
  for (const auto& manifest : transaction_data_manifests) {
    result.push_back(manifest);
  }
  return result;
}

std::vector<std::reference_wrapper<const IcebergManifestListEntry>>
IcebergManifestStore::TransactionDeleteManifests() const {
  std::vector<std::reference_wrapper<const IcebergManifestListEntry>> result;
  result.reserve(transaction_delete_manifests.size());
  for (const auto& manifest : transaction_delete_manifests) {
    result.push_back(manifest);
  }
  return result;
}

}  // namespace duckdb

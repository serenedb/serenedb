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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/context.hpp"
#include "server/execution/copy/copy_to_file.hpp"
#include "server/execution/copy/output_lifecycle.hpp"
#include "server/execution/pipeline/event.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/copy_function.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/server/engine_context.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

struct FlushGate {
  std::atomic_flag first;
  absl::Notification entered;
  absl::Notification release;
  absl::Mutex mutex;
  std::vector<int64_t> rows ABSL_GUARDED_BY(mutex);
};

struct OutputData final : FunctionData {
  FlushGate* gate = nullptr;
  std::shared_ptr<std::atomic<idx_t>> attempts =
    std::make_shared<std::atomic<idx_t>>(0);
  idx_t fail_after = std::numeric_limits<idx_t>::max();

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<OutputData>(*this);
  }

  bool Equals(const FunctionData& other) const final {
    return attempts == downCast<OutputData>(other).attempts;
  }
};

struct OutputFile final : GlobalFunctionData {
  std::unique_ptr<FileHandle> file;
  idx_t batches = 0;
};

CopyFunction Writer(const char* name, bool batch) {
  CopyFunction writer{Identifier{name}};
  writer.extension = "test";
  writer.copy_to_bind =
    [](ClientContext&, CopyFunctionBindInput& input,
       const std::vector<Identifier>&,
       const std::vector<LogicalType>&) -> std::unique_ptr<FunctionData> {
    auto data = std::make_unique<OutputData>();
    if (input.info.format.starts_with("fail_first")) {
      data->fail_after = 0;
    } else if (input.info.format == "fail_second") {
      data->fail_after = 1;
    }
    return data;
  };
  writer.copy_to_initialize_local = [](ExecutionContext&, FunctionData&) {
    return std::make_unique<LocalFunctionData>();
  };
  writer.copy_to_initialize_global =
    [](ClientContext& context, FunctionData&,
       const std::string& path) -> std::unique_ptr<GlobalFunctionData> {
    auto data = std::make_unique<OutputFile>();
    data->file = FileSystem::GetFileSystem(context).OpenFile(
      path, FileFlags::FILE_FLAGS_WRITE |
              FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
              FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
    return data;
  };
  writer.copy_to_sink = [](ExecutionContext&, FunctionData&,
                           GlobalFunctionData&, LocalFunctionData&,
                           DataChunk&) {};
  writer.copy_to_combine = [](ExecutionContext&, FunctionData&,
                              GlobalFunctionData&, LocalFunctionData&) {};
  writer.copy_to_finalize = [](ClientContext&, FunctionData& bind,
                               GlobalFunctionData& state) {
    auto& output = downCast<OutputData>(bind);
    if (output.attempts->fetch_add(1) >= output.fail_after) {
      throw IOException("injected finalization failure after %d files",
                        output.fail_after);
    }
    downCast<OutputFile>(state).file->Close();
  };
  writer.prepare_batch = [](ClientContext&, FunctionData&, GlobalFunctionData&,
                            std::unique_ptr<ColumnDataCollection>) {
    return std::make_unique<PreparedBatchData>();
  };
  writer.flush_batch = [](ClientContext&, FunctionData&,
                          GlobalFunctionData& state, PreparedBatchData&) {
    ++downCast<OutputFile>(state).batches;
  };
  writer.file_size_bytes = [](GlobalFunctionData& state) {
    return downCast<OutputFile>(state).batches;
  };
  writer.copy_to_get_written_statistics = [](ClientContext&, FunctionData&,
                                             GlobalFunctionData&,
                                             CopyFunctionFileStatistics&) {};
  if (batch) {
    writer.execution_mode = [](bool, bool, const FunctionData&) {
      return CopyFunctionExecutionMode::BATCH_COPY_TO_FILE;
    };
  }
  return writer;
}

void RegisterWriters(BuiltinFunctions& loader) {
  loader.AddFunction(Writer("fail_first", false));
  loader.AddFunction(Writer("fail_first_batch", true));
  loader.AddFunction(Writer("fail_second", false));
  loader.AddFunction(Writer("record_output", false));
  loader.AddFunction(Writer("record_output_batch", true));
}

SDB_TEST_FUNCTIONS kLifecycleFunctions{"output lifecycle", &RegisterWriters};

class CopyOutputTest : public TestBase {
 protected:
  Connection con;
  FileSystem& fs = irs::Runtime::Get().Files();

  void Touch(const std::string& file) {
    fs.OpenFile(file, FileFlags::FILE_FLAGS_WRITE |
                        FileFlags::FILE_FLAGS_FILE_CREATE_NEW)
      ->Close();
  }
};

TEST_F(CopyOutputTest, FailureRemovesOnlyNewFiles) {
  sdb::test::BeginStatement(*con.context);
  absl::Cleanup rollback = [&] { con.Rollback(); };
  const auto created = (test_dir() / "created").string();
  const auto existing = (test_dir() / "existing").string();
  Touch(existing);
  {
    CopyOutputLifecycle outputs{*con.context};
    outputs.RegisterFile(created);
    outputs.RegisterFile(existing);
    Touch(created);
  }
  EXPECT_FALSE(fs.FileExists(created));
  EXPECT_TRUE(fs.FileExists(existing));
  {
    CopyOutputLifecycle outputs{*con.context};
    outputs.RegisterFile(created);
    Touch(created);
    outputs.MarkSuccessful();
  }
  EXPECT_TRUE(fs.FileExists(created));
}

TEST_F(CopyOutputTest, FailureRemovesOnlyEmptyDirectories) {
  sdb::test::BeginStatement(*con.context);
  absl::Cleanup rollback = [&] { con.Rollback(); };
  const auto root = (test_dir() / "new").string();
  const auto child = fs.JoinPath(root, "child");
  const auto retained = fs.JoinPath(child, "retained");
  for (const bool keep : {false, true}) {
    fs.CreateDirectoryExtended(child, {CreateDirectoryMode::RECURSIVE});
    {
      CopyOutputLifecycle outputs{*con.context};
      outputs.RegisterCreatedDirectory(root);
      outputs.RegisterCreatedDirectory(child);
      if (keep) {
        Touch(retained);
      }
    }
    EXPECT_EQ(fs.DirectoryExists(root), keep);
    EXPECT_EQ(fs.DirectoryExists(child), keep);
    EXPECT_EQ(fs.FileExists(retained), keep);
  }
}

class PartitionFiles final : public FileSystem {
 public:
  struct Handle final : FileHandle {
    using FileHandle::FileHandle;
    void Close() final {}
  };

  std::string GetName() const final { return "PartitionFiles"; }
  bool IsManuallySet() final { return true; }
  bool CanHandleFile(const std::string& path) final {
    return path.starts_with("s3://partition-copy-test/");
  }
  std::string PathSeparator(const std::string&) final { return "/"; }
  std::unique_ptr<FileHandle> OpenFile(const std::string& path,
                                       FileOpenFlags flags,
                                       optional_ptr<FileOpener>) final {
    opened.push_back(path);
    return std::make_unique<Handle>(*this, path, flags);
  }
  FileExistence TryFileExists(const std::string& path, optional_ptr<FileOpener>,
                              optional_ptr<ErrorData>) final {
    return path.ends_with("forbidden") ? FileExistence::FORBIDDEN
                                       : FileExistence::MISSING;
  }
  FileExistence TryDirectoryExists(const std::string&, optional_ptr<FileOpener>,
                                   optional_ptr<ErrorData>) final {
    return FileExistence::MISSING;
  }
  bool IsPipe(const std::string&, optional_ptr<FileOpener>) final {
    return false;
  }
  bool CreateDirectoryExtended(const std::string&,
                               const CreateDirectoryOptions&,
                               optional_ptr<FileOpener>) final {
    return false;
  }
  bool ListFiles(const std::string&,
                 const std::function<void(const std::string&, bool)>&,
                 FileOpener*) final {
    return true;
  }
  void RemoveFiles(std::span<const std::string> paths,
                   optional_ptr<FileOpener>) final {
    removed.insert(removed.end(), paths.begin(), paths.end());
  }
  void RemoveFile(const std::string& path, optional_ptr<FileOpener>) final {
    removed.push_back(path);
  }

  std::vector<std::string> opened;
  std::vector<std::string> removed;
};

TEST_F(CopyOutputTest, RemotePartitionsUseOnlyTheRemoteFileSystem) {
  auto owner = std::make_unique<PartitionFiles>();
  auto& remote = *owner;
  auto& files = irs::Runtime::Get().Files();
  files.RegisterSubSystem(std::move(owner));
  absl::Cleanup unregister = [&] {
    files.UnregisterSubSystem(remote.GetName());
  };
  sdb::test::BeginStatement(*con.context);
  {
    CopyOutputLifecycle outputs{*con.context};
    outputs.RegisterFile("s3://partition-copy-test/forbidden");
    outputs.RegisterFile("s3://partition-copy-test/new");
  }
  con.Rollback();
  ASSERT_EQ(remote.removed.size(), 1);
  EXPECT_EQ(remote.removed.front(), "s3://partition-copy-test/new");
#ifdef SDB_FAULT_INJECTION
  const auto local = (test_dir() / "local").string();
  con.Query("SET sdb_faults='local_file_system_disabled'")->ThrowIfError();
  absl::Cleanup reset = [&] { con.Query("RESET sdb_faults")->ThrowIfError(); };
#endif
  for (const bool custom : {false, true}) {
    con
      .Query(absl::StrCat(
        "COPY (SELECT 1 AS p, 42 AS v) TO 's3://partition-copy-test/output' "
        "(FORMAT record_output, PARTITION_BY (p), FILENAME_PATTERN 'part_{i}'",
        custom ? ", PARTITION_PATH 'custom/part_' || p::VARCHAR" : "", ")"))
      ->ThrowIfError();
    ASSERT_EQ(remote.opened.size(), 1);
    EXPECT_EQ(remote.opened.front(),
              absl::StrCat("s3://partition-copy-test/output/",
                           custom ? "custom/part_1" : "p=1", "/part_0.test"));
    remote.opened.clear();
  }
#ifdef SDB_FAULT_INJECTION
  auto result =
    con.Query(absl::StrCat("COPY (SELECT 1 AS p, 42 AS v) TO '", local,
                           "' (FORMAT record_output, PARTITION_BY (p))"));
  ASSERT_TRUE(result->HasError());
  EXPECT_TRUE(result->GetError().contains("LocalFileSystem has been disabled"))
    << result->GetError();
#endif
}

TEST_F(CopyOutputTest, FailedFinalizationRemovesOpenFile) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(4)};
  for (const bool batch : {false, true}) {
    con.Query(batch ? "SET threads=4" : "SET threads=1")->ThrowIfError();
    const auto path = (test_dir() / "failed.test").string();
    auto result =
      con.Query(absl::StrCat("COPY (SELECT i FROM range(4096) t(i)) TO '", path,
                             "' (FORMAT fail_first", batch ? "_batch" : "",
                             ", PRESERVE_ORDER false)"));
    ASSERT_TRUE(result->HasError());
    EXPECT_TRUE(result->GetError().contains(
      "injected finalization failure after 0 files"))
      << result->GetError();
    result.reset();
    EXPECT_FALSE(fs.FileExists(path));
  }
}

TEST_F(CopyOutputTest, FailedMoveCleansTheTemporaryFile) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(4)};
  const auto target = (test_dir() / "occupied.test").string();
  fs.CreateDirectory(target);
  for (const bool batch : {false, true}) {
    con.Query(batch ? "SET threads=4" : "SET threads=1")->ThrowIfError();
    auto result = con.Query(
      absl::StrCat("COPY (SELECT i FROM range(4096) t(i)) TO '", target,
                   "' (FORMAT record_output", batch ? "_batch" : "",
                   ", USE_TMP_FILE true, PRESERVE_ORDER false)"));
    ASSERT_TRUE(result->HasError());
    EXPECT_TRUE(result->GetError().contains("tmp_occupied.test"))
      << result->GetError();
    result.reset();
    EXPECT_FALSE(fs.FileExists((test_dir() / "tmp_occupied.test").string()));
    EXPECT_TRUE(fs.DirectoryExists(target));
  }
}

TEST_F(CopyOutputTest, LaterFailuresRemoveFinalizedPartitionsAndRotatedFiles) {
  con.Query("SET threads=1")->ThrowIfError();
  con.Query("SET async_threads=0")->ThrowIfError();
  const auto output = (test_dir() / "failed").string();
  for (const auto* options :
       {"PARTITION_BY (p)",
        "FILE_SIZE_BYTES '1B', BATCH_SIZE 2048, PRESERVE_ORDER false"}) {
    SCOPED_TRACE(options);
    auto result = con.Query(
      absl::StrCat("COPY (SELECT i%4 AS p, i AS v FROM range(8192) t(i)) TO '",
                   output, "' (FORMAT fail_second, ", options, ")"));
    ASSERT_TRUE(result->HasError());
    EXPECT_TRUE(result->GetError().contains(
      "injected finalization failure after 1 files"))
      << result->GetError();
    result.reset();
    EXPECT_FALSE(fs.DirectoryExists(output));
  }
}

TEST_F(CopyOutputTest, AbandoningStatisticsRetainsEveryFinishedPartition) {
  con.Query("SET threads=1")->ThrowIfError();
  con.Query("SET async_threads=0")->ThrowIfError();
  const auto output = (test_dir() / "partitions").string();
  const auto count = STANDARD_VECTOR_SIZE + 1;
  {
    auto result = con.Query(absl::StrCat(
      "COPY (SELECT i AS p, 42 AS v FROM range(", count, ") t(i)) TO '", output,
      "' (FORMAT record_output, PARTITION_BY (p), RETURN_STATS, "
      "FILENAME_PATTERN 'part_{i}')"));
    result->ThrowIfError();
    auto first = result->Fetch();
    ASSERT_TRUE(first);
    ASSERT_EQ(first->size(), STANDARD_VECTOR_SIZE);
  }
  for (idx_t p = 0; p < count; ++p) {
    ASSERT_TRUE(fs.FileExists(absl::StrCat(output, "/p=", p, "/part_0.test")))
      << p;
  }
}

struct WaitingProducer final : Task {
  TaskExecutionResult Execute(TaskExecutionMode) final {
    return TaskExecutionResult::TASK_FINISHED;
  }
  void Reschedule(std::shared_ptr<Task>) final { ++wakeups; }
  std::atomic<idx_t> wakeups{0};
};

struct FlushEvent final : Event {
  using Event::Event;
  void Schedule() final {}
  void FinalizeFinish() final { done.Notify(); }
  absl::Notification done;
};

struct PendingBatch final : PreparedBatchData {
  std::unique_ptr<ColumnDataCollection> rows;
};

std::unique_ptr<PreparedBatchData> HoldFirstFlush(
  ClientContext&, FunctionData& data, GlobalFunctionData&,
  std::unique_ptr<ColumnDataCollection> rows) {
  auto& gate = *downCast<OutputData>(data).gate;
  if (!gate.first.test_and_set()) {
    gate.entered.Notify();
    if (!gate.release.WaitForNotificationWithTimeout(absl::Seconds(10))) {
      throw IOException("partition writer was not released");
    }
  }
  auto batch = std::make_unique<PendingBatch>();
  batch->rows = std::move(rows);
  return batch;
}

void RecordRows(ClientContext&, FunctionData& data, GlobalFunctionData&,
                PreparedBatchData& batch) {
  auto& gate = *downCast<OutputData>(data).gate;
  auto& rows = *downCast<PendingBatch>(batch).rows;
  auto values = rows.GetRows();
  absl::MutexLock lock(gate.mutex);
  for (idx_t i = 0; i < rows.Count(); ++i) {
    gate.rows.push_back(values.GetValue(0, i).GetValue<int64_t>());
  }
}

TEST_F(CopyOutputTest, AStalledPartitionBoundsInputAndWakesBothProducers) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(2)};
  con.Query("SET threads=2")->ThrowIfError();
  con.Query("SET async_threads=0")->ThrowIfError();
  con
    .Query(absl::StrCat("SET partitioned_write_flush_threshold=",
                        STANDARD_VECTOR_SIZE))
    ->ThrowIfError();
  con.BeginTransaction();
  absl::Cleanup rollback = [&] { con.Rollback(); };
  auto pending = con.Submit("SELECT 1");
  pending->ThrowIfError();
  auto& context = *con.context;
  FlushGate gate;
  auto writer = Writer("stalled_output", false);
  writer.prepare_batch = HoldFirstFlush;
  writer.flush_batch = RecordRows;
  auto data = std::make_unique<OutputData>();
  data->gate = &gate;
  PhysicalPlan plan{context.memory};
  auto& copy = downCast<PhysicalCopyToFile>(plan.Make<PhysicalCopyToFile>(
    std::vector<LogicalType>{LogicalType::BIGINT}, writer, std::move(data), 0));
  copy.expected_types = {LogicalType::BIGINT, LogicalType::BIGINT};
  copy.names = {"p", "v"};
  copy.file_path = (test_dir() / "stalled").string();
  copy.file_extension = "test";
  copy.parallel = false;
  copy.per_thread_output = false;
  copy.partition_output = true;
  copy.partition_columns = {0};
  copy.write_partition_columns = false;
  copy.hive_file_pattern = true;
  copy.use_tmp_file = false;
  copy.write_empty_file = true;
  copy.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE;
  copy.return_type = CopyFunctionReturnType::CHANGED_ROWS;
  copy.batch_size = STANDARD_VECTOR_SIZE;
  copy.sink_state = copy.GetGlobalSinkState(context);

  ThreadContext first_thread{context}, second_thread{context};
  ExecutionContext first{context, first_thread, nullptr},
    second{context, second_thread, nullptr};
  auto local = copy.GetLocalSinkState(first);
  auto other = copy.GetLocalSinkState(second);
  auto task = std::make_shared<WaitingProducer>();
  auto peer = std::make_shared<WaitingProducer>();
  InterruptState interrupt{task}, other_interrupt{peer};
  OperatorSinkInput input{*copy.sink_state, *local, interrupt};
  OperatorSinkInput other_input{*copy.sink_state, *other, other_interrupt};
  DataChunk chunk, other_chunk;
  chunk.Initialize(context, copy.expected_types);
  other_chunk.Initialize(context, copy.expected_types);
  const auto fill = [](DataChunk& into, int index) {
    into.Reset();
    auto key = FlatVector::Writer<int64_t>(into.data[0], STANDARD_VECTOR_SIZE);
    auto value =
      FlatVector::Writer<int64_t>(into.data[1], STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      key.WriteValue(0);
      value.WriteValue(index * STANDARD_VECTOR_SIZE + i);
    }
  };
  const auto sink = [&](int index) {
    fill(chunk, index);
    return copy.Sink(first, chunk, input);
  };
  using enum SinkResultType;
  ASSERT_EQ(sink(0), NEED_MORE_INPUT);
  fill(other_chunk, 1);
  ASSERT_EQ(copy.Sink(second, other_chunk, other_input), NEED_MORE_INPUT);
  ASSERT_EQ(sink(2), NEED_MORE_INPUT);
  fill(other_chunk, 3);
  auto stalled = std::async(std::launch::async, [&] {
    return copy.Sink(second, other_chunk, other_input);
  });
  absl::Cleanup release = [&] { gate.release.Notify(); };
  ASSERT_TRUE(gate.entered.WaitForNotificationWithTimeout(absl::Seconds(10)));
  ASSERT_EQ(sink(4), NEED_MORE_INPUT);
  ASSERT_EQ(sink(5), NEED_MORE_INPUT);
  ASSERT_EQ(sink(6), BLOCKED);
  EXPECT_EQ(task->wakeups.load(), 0);
  con.Interrupt();
  EXPECT_THROW(copy.Sink(first, chunk, input), InterruptException);
  context.ClearInterrupt();
  std::move(release).Invoke();
  ASSERT_EQ(stalled.get(), NEED_MORE_INPUT);
  EXPECT_GT(task->wakeups.load(), 0);
  ASSERT_EQ(copy.Sink(first, chunk, input), NEED_MORE_INPUT);
  ASSERT_EQ(sink(7), NEED_MORE_INPUT);
  ASSERT_EQ(sink(8), BLOCKED);
  auto wakeups = task->wakeups.load();
  OperatorSinkCombineInput combine_peer{*copy.sink_state, *other,
                                        other_interrupt};
  ASSERT_EQ(copy.Combine(second, combine_peer), SinkCombineResultType::BLOCKED);
  EXPECT_GT(task->wakeups.load(), wakeups);
  EXPECT_EQ(peer->wakeups.load(), 0);
  con.Interrupt();
  EXPECT_THROW(copy.Combine(second, combine_peer), InterruptException);
  context.ClearInterrupt();
  ASSERT_EQ(copy.Sink(first, chunk, input), NEED_MORE_INPUT);
  ASSERT_EQ(sink(9), NEED_MORE_INPUT);
  OperatorSinkCombineInput combine{*copy.sink_state, *local, interrupt};
  ASSERT_EQ(copy.Combine(first, combine), SinkCombineResultType::FINISHED);
  EXPECT_GT(peer->wakeups.load(), 0);
  ASSERT_EQ(copy.Combine(second, combine_peer),
            SinkCombineResultType::FINISHED);

  auto& executor = Executor::Get(context);
  auto pipeline = std::make_shared<Pipeline>(executor);
  auto event = std::make_shared<FlushEvent>(executor);
  auto completed = std::make_shared<FlushEvent>(executor);
  completed->AddDependency(*event);
  OperatorSinkFinalizeInput finalize{*copy.sink_state, interrupt};
  ASSERT_EQ(copy.Finalize(*pipeline, *event, context, finalize),
            SinkFinalizeType::READY);
  event->Finish();
  ASSERT_TRUE(
    completed->done.WaitForNotificationWithTimeout(absl::Seconds(10)));
  {
    absl::MutexLock lock(gate.mutex);
    std::ranges::sort(gate.rows);
    ASSERT_EQ(gate.rows.size(), 10 * STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < gate.rows.size(); ++i) {
      ASSERT_EQ(gate.rows[i], i);
    }
  }
  auto source = copy.GetGlobalSourceState(context);
  auto local_source = copy.GetLocalSourceState(first, *source);
  OperatorSourceInput read{*source, *local_source, interrupt};
  DataChunk count;
  count.Initialize(context, copy.GetTypes());
  ASSERT_EQ(copy.GetData(first, count, read), SourceResultType::FINISHED);
  EXPECT_EQ(count.GetValue(0, 0), Value::BIGINT(10 * STANDARD_VECTOR_SIZE));
  pending->Complete();
  pending->ThrowIfError();
}

}  // namespace
}  // namespace duckdb

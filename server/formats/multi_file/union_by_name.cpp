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

#include "server/formats/multi_file/union_by_name.hpp"

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

class UnionByReaderTask : public BaseExecutorTask {
 public:
  UnionByReaderTask(TaskExecutor& executor, ClientContext& context,
                    std::span<const OpenFileInfo> files,
                    std::atomic<idx_t>& next_file,
                    std::span<std::shared_ptr<BaseUnionData>> readers,
                    TableFunctionFileReaderOptions& options,
                    MultiFileOptions& file_options,
                    MultiFileReader& multi_file_reader,
                    TableFunctionMultiFileWrapper& interface)
    : BaseExecutorTask(executor),
      context(context),
      files(files),
      next_file(next_file),
      readers(readers),
      options(options),
      file_options(file_options),
      multi_file_reader(multi_file_reader),
      interface(interface) {}

  TaskExecutionResult ExecuteTaskStep() override {
    const auto file_idx = next_file++;
    if (file_idx >= files.size()) {
      return TaskExecutionResult::TASK_FINISHED;
    }
    auto reader = multi_file_reader.CreateReader(
      context, files[file_idx], options, file_options, interface);
    readers[file_idx] = reader->GetUnionData(file_idx);
    return next_file < files.size() ? TaskExecutionResult::TASK_NOT_FINISHED
                                    : TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "UnionByReaderTask"; }

 private:
  ClientContext& context;
  std::span<const OpenFileInfo> files;
  std::atomic<idx_t>& next_file;
  std::span<std::shared_ptr<BaseUnionData>> readers;
  TableFunctionFileReaderOptions& options;
  MultiFileOptions& file_options;
  MultiFileReader& multi_file_reader;
  TableFunctionMultiFileWrapper& interface;
};

std::vector<std::shared_ptr<BaseUnionData>> UnionByName::UnionCols(
  ClientContext& context, std::span<const OpenFileInfo> files,
  std::vector<LogicalType>& union_col_types,
  std::vector<Identifier>& union_col_names,
  TableFunctionFileReaderOptions& options, MultiFileOptions& file_options,
  MultiFileReader& multi_file_reader,
  TableFunctionMultiFileWrapper& interface) {
  std::vector<std::shared_ptr<BaseUnionData>> union_readers;
  union_readers.resize(files.size());
  for (auto& file : files) {
    sdb::ConnectionContext::Get(context).CheckFileAccess(
      file.path, RoleCapability::ReadServerFiles);
  }

  std::atomic<idx_t> next_file{0};
  const auto num_tasks =
    std::min<idx_t>(files.size(), TaskScheduler::QueryThreads(context));
  TaskExecutor executor(context);
  // schedule tasks for all files
  for (idx_t task_idx = 0; task_idx < num_tasks; task_idx++) {
    auto task = std::make_unique<UnionByReaderTask>(
      executor, context, files, next_file, union_readers, options, file_options,
      multi_file_reader, interface);
    executor.ScheduleTask(std::move(task));
  }
  // complete all tasks
  executor.WorkOnTasks();

  // now combine the result schemas
  interface.CombineSchemas(context, union_readers, file_options.union_by_name,
                           union_col_types, union_col_names);
  return union_readers;
}

}  // namespace duckdb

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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cmath>
#include <mutex>
#include <ranges>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/lookup_tasks.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/partition_stats.hpp"
#include "server/function/set.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/operator/get.hpp"
#include "server/session/profiler/profiling_node.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

MultiFileGlobalState::MultiFileGlobalState(MultiFileList& file_list_p)
  : file_list(file_list_p) {}

MultiFileGlobalState::MultiFileGlobalState(
  std::unique_ptr<MultiFileList> owned_file_list_p)
  : file_list(*owned_file_list_p),
    owned_file_list(std::move(owned_file_list_p)) {}

MultiFileGlobalState::~MultiFileGlobalState() {
  if (read_ahead) {
    // the file opens scheduled on the async pool reference this state - wait
    // for them before it goes away
    read_ahead->CancelAndDrain();
  }
}

bool MultiFileGlobalState::ClaimsInOrder(ClientContext& context) {
  return Settings::Get<PreserveInsertionOrderSetting>(context);
}

namespace {

class MultiFileFunction : public TableFunction {
 public:
  MultiFileFunction(Identifier name_p, table_function_bind_t bind_p,
                    MultiFileReader::MultiFileParameters parameters)
    : TableFunction(
        std::move(name_p),
        FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
        MultiFileScan, bind_p, MultiFileInitGlobal, MultiFileInitLocal) {
    cardinality = MultiFileCardinality;
    table_scan_progress = MultiFileProgress;
    get_partition_data = MultiFileGetPartitionData;
    stability = FunctionStability::CONSISTENT_WITHIN_QUERY;
    projection_pushdown = true;
    pushdown_complex_filter = MultiFileComplexFilterPushdown;
    get_partition_info = MultiFileGetPartitionInfo;
    get_virtual_columns = MultiFileGetVirtualColumns;
    get_metrics = MultiFileGetMetrics;
    supports_lookup = MultiFileSupportsLookup;
    get_lookup_function = MultiFileGetLookupFunction;
    MultiFileReader::AddParameters(*this, parameters);
  }

  static bool IsEmptyResult(const MultiFileBindData& bind_data) {
    return bind_data.file_options.allow_empty && bind_data.file_list->IsEmpty();
  }

  static std::unique_ptr<FunctionData> MultiFileBindInternal(
    ClientContext& context,
    std::unique_ptr<MultiFileReader> multi_file_reader_p,
    std::shared_ptr<MultiFileList> multi_file_list_p,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names,
    MultiFileOptions file_options_p,
    std::unique_ptr<TableFunctionFileReaderOptions> options_p,
    std::unique_ptr<TableFunctionMultiFileWrapper> interface_p,
    const Identifier& function_name) {
    auto& interface = *interface_p;

    auto result = std::make_unique<MultiFileBindData>();
    result->multi_file_reader = std::move(multi_file_reader_p);
    result->file_list = std::move(multi_file_list_p);
    // auto-detect hive partitioning
    result->file_options = std::move(file_options_p);
    result->bind_data = interface.InitializeBindData(std::move(options_p));
    result->interface = std::move(interface_p);

    if (IsEmptyResult(*result)) {
      result->types.emplace_back(LogicalType::BOOLEAN);
      result->names.emplace_back("empty");
      result->columns = MultiFileColumnDefinition::ColumnsFromNamesAndTypes(
        result->names, result->types);
      return_types = result->types;
      names = result->names;
      return std::move(result);
    }

    // NOTE: the types are checked first on purpose - asking a file list whether
    // it is empty expands it, and a list that is built lazily (e.g. Iceberg's)
    // is not ready to be expanded before its reader has bound
    if (!return_types.empty() && result->file_list->IsEmpty()) {
      // restoring a serialized plan whose files were all pruned away by filter
      // pushdown - there is no file left to bind the readers on, but the schema
      // is already known so we can use it as-is
      result->types = return_types;
      result->names = names;
      result->columns = MultiFileColumnDefinition::ColumnsFromNamesAndTypes(
        result->names, result->types);
      return std::move(result);
    }

    // now bind the readers
    // there are two ways of binding the readers
    // (1) MultiFileReader::Bind -> custom bind, used only for certain lakehouse
    // extensions (2) Interface::BindReader
    bool bound_on_first_file = true;
    if (result->multi_file_reader->Bind(result->file_options,
                                        *result->file_list, result->types,
                                        result->names, result->reader_bind)) {
      result->multi_file_reader->BindOptions(
        result->file_options, *result->file_list, result->types, result->names,
        result->reader_bind);
      bound_on_first_file = false;
    } else {
      result->file_options.AutoDetectHivePartitioning(*result->file_list,
                                                      context);
      interface.BindReader(context, result->types, result->names, *result);
    }
    interface.FinalizeBindData(*result);
    if (result->file_options.file_row_number) {
      // the column is read from the row number virtual column, which not every
      // reader provides
      virtual_column_map_t virtual_columns;
      interface.GetVirtualColumns(context, *result, virtual_columns);
      auto entry = virtual_columns.find(
        MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
      if (entry == virtual_columns.end()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "The file_row_number option is not supported by this reader"));
      }
      result->virtual_columns.insert(*entry);
    }

    if (return_types.empty()) {
      // no expected types - just copy the types
      return_types = result->types;
      names = result->names;
    } else {
      // We're deserializing from a previously successful bind call
      // verify that the amount of columns still matches
      if (return_types.size() != result->types.size()) {
        std::string file_string;
        if (!result->file_options.union_by_name && bound_on_first_file) {
          file_string = result->file_list->GetFirstFile().path;
        } else {
          const auto files = result->file_list->GetAllFiles();
          const auto first_named = absl::c_find_if(
            files, [](const OpenFileInfo& file) { return !file.path.empty(); });
          file_string =
            absl::StrJoin(first_named, files.end(), ",",
                          [](std::string* out, const OpenFileInfo& file) {
                            out->append(file.path);
                          });
        }
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG(
            "Failed to read file(s) \"", file_string,
            "\" - column count mismatch: expected ", return_types.size(),
            " columns but found ", result->types.size(), "\nTable schema: ",
            absl::StrJoin(
              std::views::iota(size_t{0}, return_types.size()), ", ",
              [&](std::string* out, size_t col_idx) {
                absl::StrAppend(out, names[col_idx].GetIdentifierName(), " ",
                                return_types[col_idx].ToString());
              }),
            "\nFile schema: ",
            absl::StrJoin(
              std::views::iota(size_t{0}, result->types.size()), ", ",
              [&](std::string* out, size_t col_idx) {
                absl::StrAppend(out, result->names[col_idx].GetIdentifierName(),
                                " ", result->types[col_idx].ToString());
              }),
            "\n\nPossible solutions:\n* Manually specify which columns to "
            "insert using \"INSERT INTO tbl SELECT ... FROM ",
            function_name.GetIdentifierName(), "(...)\""));
      }
      // expected types - overwrite the types we want to read instead
      result->types = return_types;
      result->table_columns = IdentifiersToStrings(names);
    }
    result->columns = MultiFileColumnDefinition::ColumnsFromNamesAndTypes(
      result->names, result->types);
    return std::move(result);
  }

  static std::unique_ptr<FunctionData> MultiFileBindInterface(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names,
    std::unique_ptr<TableFunctionMultiFileWrapper> interface_p) {
    BindTypeNames(input);
    auto interface = std::move(interface_p);
    auto multi_file_reader = MultiFileReader::Create(input.table_function);

    auto glob_input = multi_file_reader->GetGlobInput(*interface);

    MultiFileOptions file_options;
    interface->InitializeFileOptions(file_options);
    for (auto& kv : input.named_parameters) {
      if (kv.first == "allow_empty") {
        multi_file_reader->ParseOption(kv.first, kv.second, file_options,
                                       context);
        if (file_options.allow_empty) {
          glob_input.allow_empty = true;
        }
        break;
      }
    }

    auto file_list = input.file_list ? std::move(input.file_list)
                                     : multi_file_reader->CreateFileList(
                                         context, input.inputs[0], glob_input);

    auto options = std::make_unique<TableFunctionFileReaderOptions>();
    for (auto& kv : input.named_parameters) {
      if (multi_file_reader->ParseOption(kv.first, kv.second, file_options,
                                         context)) {
        continue;
      }
      if (interface->ParseOption(kv.first, kv.second, file_options, *options)) {
        continue;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Unimplemented option ",
                              SQLQuotedIdentifier::ToString(kv.first)));
    }
    file_options.add_generated_columns = input.add_generated_columns;
    return MultiFileBindInternal(
      context, std::move(multi_file_reader), std::move(file_list), return_types,
      names, std::move(file_options), std::move(options), std::move(interface),
      input.table_function.GetName());
  }

  static std::unique_ptr<FunctionData> MultiFileBindCopyInterface(
    ClientContext& context, CopyFromFunctionBindInput& input,
    std::vector<Identifier>& expected_names,
    std::vector<LogicalType>& expected_types,
    std::unique_ptr<TableFunctionMultiFileWrapper> interface_p) {
    auto interface = std::move(interface_p);
    auto multi_file_reader = MultiFileReader::CreateDefault("COPY");
    std::vector<std::string> paths = {input.info.file_path};
    auto glob_input = multi_file_reader->GetGlobInput(*interface);
    auto file_list =
      multi_file_reader->CreateFileList(context, paths, glob_input);

    auto options = std::make_unique<TableFunctionFileReaderOptions>();
    MultiFileOptions file_options;
    interface->InitializeFileOptions(file_options);
    file_options.auto_detect_hive_partitioning = false;

    for (auto& [option_name, option_values] : input.info.options) {
      if (multi_file_reader->ParseCopyOption(option_name, option_values,
                                             file_options)) {
        continue;
      }
      if (interface->ParseCopyOption(option_name, option_values, *options)) {
        continue;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("Unsupported option for COPY FROM: ",
                              SQLQuotedIdentifier::ToString(option_name)));
    }
    interface->FinalizeCopyBind(*options, expected_names, expected_types);

    return MultiFileBindInternal(
      context, std::move(multi_file_reader), std::move(file_list),
      expected_types, expected_names, std::move(file_options),
      std::move(options), std::move(interface), input.tf.name);
  }

  static std::unique_ptr<MultiFileList> MultiFileFilterPushdown(
    ClientContext& context, const MultiFileBindData& data,
    const std::vector<ColumnIndex>& column_indexes,
    optional_ptr<TableFilterSet> filters) {
    if (!filters) {
      return nullptr;
    }
    MultiFileDynamicPushdownInfo pushdown_info(context, data.file_options,
                                               data.names, data.types,
                                               column_indexes, *filters);
    auto new_list = data.multi_file_reader->DynamicFilterPushdown(
      *data.file_list, pushdown_info);
    return new_list;
  }

  static bool TakeFile(MultiFileGlobalState& gstate, OpenFileInfo& file) {
    if (gstate.files_wanted.load(std::memory_order_relaxed) ==
          gstate.files_taken.load(std::memory_order_relaxed) ||
        !gstate.file_list.Scan(gstate.file_list_scan, file)) {
      return false;
    }
    gstate.files_taken.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  static void ListFilesAhead(const MultiFileGlobalState& gstate) {
    constexpr idx_t kAhead = 16;
    const auto taken = gstate.files_taken.load(std::memory_order_relaxed);
    const auto readers = gstate.one_row_files ? 0 : gstate.max_threads - 1;
    const auto ahead =
      kAhead *
      (gstate.shows_progress.load(std::memory_order_relaxed) ? taken : readers);
    if (ahead == 0) {
      return;
    }
    const auto files = std::min(
      taken + ahead, gstate.files_wanted.load(std::memory_order_relaxed));
    for (idx_t i = 0; i < kAhead && gstate.file_list.ExpandAhead(files); i++) {
    }
  }

  // Queries the metadataprovider for another file to scan, updating the
  // files/reader lists in the process. Returns true if resized
  static bool TryGetNextFile(MultiFileGlobalState& global_state,
                             std::unique_lock<absl::Mutex>& parallel_lock) {
    D_ASSERT(parallel_lock.owns_lock());
    OpenFileInfo scanned_file;
    if (!TakeFile(global_state, scanned_file)) {
      return false;
    }
    auto budget = global_state.claim_budget.load();
    while (
      budget != DConstants::INVALID_INDEX && budget != 0 &&
      !global_state.claim_budget.compare_exchange_weak(budget, budget - 1)) {
    }

    // Push the file in the reader data, to be opened later
    global_state.readers.push_back(
      std::make_unique<MultiFileReaderData>(std::move(scanned_file)));

    return true;
  }

  static void ReplaceEmptyFile(MultiFileGlobalState& gstate) {
    SDB_PARK_ONCE_ON_FAILURE("pause_before_replacing_empty_file");
    {
      absl::MutexLock guard(gstate.lock);
      gstate.files_wanted.fetch_add(1, std::memory_order_relaxed);
      if (gstate.read_ahead) {
        gstate.read_ahead->Resume();
      }
    }
    SDB_PARK_ONCE_ON_FAILURE("pause_after_replacing_empty_file");
  }

  static ReaderInitializeType InitializeReader(
    MultiFileReaderData& reader_data, const MultiFileBindData& bind_data,
    const std::vector<ColumnIndex>& global_column_ids,
    optional_ptr<TableFilterSet> table_filters, ClientContext& context,
    optional_idx file_idx, MultiFileGlobalState& global_state) {
    auto& reader = *reader_data.reader;
    // Mark the file in the file list we are scanning here
    reader.file_list_idx = file_idx;
    reader.sample_options = global_state.sample_options;

    // 'reader_bind.schema' could be set explicitly by:
    // 1. The MultiFileReader::Bind call
    // 2. The 'schema' parquet option
    auto& global_columns = bind_data.reader_bind.schema.empty()
                             ? bind_data.columns
                             : bind_data.reader_bind.schema;
    return bind_data.multi_file_reader->InitializeReader(
      reader_data, bind_data, global_columns, global_column_ids, table_filters,
      context, global_state);
  }

  static bool TrySkipFileFromFilters(ClientContext& context,
                                     const MultiFileBindData& bind_data,
                                     MultiFileGlobalState& global_state,
                                     MultiFileReaderData& reader_data,
                                     idx_t file_index) {
    D_ASSERT(reader_data.file_state == MultiFileFileState::UNOPENED);
    if (reader_data.union_data ||
        !MultiFileReader::CanSkipFileFromFilters(
          context, reader_data.file_to_be_opened, file_index,
          bind_data.file_options, bind_data.reader_bind,
          global_state.column_indexes, global_state.filters)) {
      return false;
    }
    reader_data.file_state = MultiFileFileState::SKIPPED;
    return true;
  }

  //! Opens a file already marked OPENING. The parallel lock must not be held on
  //! entry, it is re-locked on return.
  static bool OpenMarkedFile(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& global_state,
    MultiFileReaderData& current_reader_data, idx_t current_file_index,
    std::unique_lock<absl::Mutex>& parallel_lock,
    optional_ptr<LocalTableFunctionState> local_state = nullptr) {
    D_ASSERT(!parallel_lock.owns_lock());
    D_ASSERT(current_reader_data.file_state == MultiFileFileState::OPENING);
    try {
      // hold the lock on the file we are opening, so other threads can wait for
      // the file to be opened
      absl::MutexLock file_lock(current_reader_data.file_mutex);

      bool can_skip_file = false;
      if (current_reader_data.union_data) {
        auto& union_data = *current_reader_data.union_data;
        current_reader_data.reader = bind_data.multi_file_reader->CreateReader(
          context, *global_state.global_state, union_data, bind_data);
      } else {
        current_reader_data.reader = bind_data.multi_file_reader->CreateReader(
          context, *global_state.global_state,
          current_reader_data.file_to_be_opened, current_file_index, bind_data);
      }
      auto init_result = InitializeReader(
        current_reader_data, bind_data, global_state.column_indexes,
        global_state.filters, context, current_file_index, global_state);
      if (init_result == ReaderInitializeType::SKIP_READING_FILE) {
        //! File can be skipped entirely, close it and move on
        can_skip_file = true;
      } else {
        current_reader_data.reader->PrepareReader(context,
                                                  *global_state.global_state);
        if (global_state.read_ahead) {
          current_reader_data.reader->PrepareReadAhead(
            context, *global_state.global_state);
        }
        if (local_state &&
            current_reader_data.reader->NeedsLocalState(*local_state)) {
          current_reader_data.reader->PrepareLocalState(context, *local_state);
        }
      }

      // Now re-lock the state and add the reader
      parallel_lock.lock();
      global_state.files_opened++;
      if (can_skip_file) {
        current_reader_data.file_state = MultiFileFileState::SKIPPED;
        // release the reader so its file handle is closed; skipped files are
        // never scanned, so nothing else needs the reader
        current_reader_data.reader = nullptr;
        return false;
      }
      current_reader_data.file_state = MultiFileFileState::OPEN;
      return true;
    } catch (...) {
      SDB_PARK_ONCE_ON_FAILURE("pause_failed_file_open");
      parallel_lock.lock();
      global_state.error_opening_file = true;
      throw;
    }
  }

  static bool OpenFile(ClientContext& context,
                       const MultiFileBindData& bind_data,
                       MultiFileGlobalState& global_state,
                       MultiFileReaderData& current_reader_data,
                       idx_t current_file_index,
                       std::unique_lock<absl::Mutex>& parallel_lock,
                       optional_ptr<LocalTableFunctionState> local_state) {
    D_ASSERT(parallel_lock.owns_lock());
    D_ASSERT(current_reader_data.file_state == MultiFileFileState::UNOPENED);
    current_reader_data.file_state = MultiFileFileState::OPENING;
    parallel_lock.unlock();
    return OpenMarkedFile(context, bind_data, global_state, current_reader_data,
                          current_file_index, parallel_lock, local_state);
  }

  //! Record an error of an async file open. Read-ahead is optional, and a scan
  //! drains the opens it scheduled before it goes away - without a read-ahead
  //! to report to, the error only marks the scan as failed
  static void PushAsyncOpenError(MultiFileGlobalState& gstate,
                                 irs::pg::SqlErrorData error) {
    if (gstate.read_ahead) {
      gstate.read_ahead->PushError(std::move(error));
    }
    gstate.error_opening_file = true;
  }

  //! Open a file on the read-ahead async pool. Runs off the operator thread;
  //! records errors instead of throwing.
  static void OpenMarkedFileAsync(ClientContext& context,
                                  const MultiFileBindData& bind_data,
                                  MultiFileGlobalState& gstate,
                                  MultiFileReaderData& reader_data,
                                  idx_t file_index) {
    // OpenMarkedFile expects the parallel lock unlocked on entry and locks it
    // before it returns
    std::unique_lock<absl::Mutex> parallel_lock(gstate.lock, std::defer_lock);
    try {
      OpenMarkedFile(context, bind_data, gstate, reader_data, file_index,
                     parallel_lock);
    } catch (...) {
      if (!parallel_lock.owns_lock()) {
        parallel_lock.lock();
      }
      PushAsyncOpenError(gstate, irs::pg::ToSqlError(std::current_exception()));
    }
    if (file_index == gstate.file_index || gstate.error_opening_file) {
      gstate.async_open_settled.SignalAll();
    }
  }

  //! Schedule async opens for upcoming unopened files on the async pool, ahead
  //! of decoding. Lock held on entry. Always schedules the front unopened file
  //! (forward progress), then fills up to the open-ahead window.
  static void ScheduleFileOpens(ClientContext& context,
                                const MultiFileBindData& bind_data,
                                MultiFileGlobalState& gstate,
                                std::unique_lock<absl::Mutex>& parallel_lock) {
    auto& read_ahead = *gstate.read_ahead;
    idx_t file_index = gstate.file_index;
    idx_t files_open_ahead = 0;
    bool progress_guaranteed = false;
    while (!progress_guaranteed ||
           read_ahead.CanScheduleOpen(files_open_ahead)) {
      const bool has_file_to_read = file_index < gstate.readers.size();
      if (!has_file_to_read && !TryGetNextFile(gstate, parallel_lock)) {
        return;
      }
      auto current_file_index = file_index++;
      auto& reader_data = *gstate.readers[current_file_index];
      switch (reader_data.file_state) {
        case MultiFileFileState::UNOPENED:
          if (TrySkipFileFromFilters(context, bind_data, gstate, reader_data,
                                     current_file_index)) {
            break;  // skipped file - keep scanning for a real file to guarantee
                    // progress
          }
          reader_data.file_state = MultiFileFileState::OPENING;
          {
            MultiFileReaderData* reader_ptr = &reader_data;
            read_ahead.ScheduleFileOpen(
              [&context, &bind_data, &gstate, reader_ptr, current_file_index] {
                OpenMarkedFileAsync(context, bind_data, gstate, *reader_ptr,
                                    current_file_index);
              },
              [&gstate] {
                // the reader stays in OPENING, so tell every waiter to stop
                // instead of polling forever
                gstate.error_opening_file = true;
                gstate.async_open_settled.SignalAll();
              });
          }
          files_open_ahead++;
          progress_guaranteed = true;
          break;
        case MultiFileFileState::OPENING:
        case MultiFileFileState::OPEN:
          // the front file is already being/been opened - forward progress is
          // guaranteed
          files_open_ahead++;
          progress_guaranteed = true;
          break;
        default:
          break;  // SKIPPED / CLOSED - keep scanning ahead
      }
    }
  }

  //! Helper function that try to start opening a next file. Parallel lock
  //! should be locked when calling.
  static bool TryOpenNextFile(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& global_state,
    std::unique_lock<absl::Mutex>& parallel_lock, idx_t& opened_index,
    optional_ptr<LocalTableFunctionState> local_state) {
    if (!parallel_lock.owns_lock()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("parallel_lock is not held in TryOpenNextFile, "
                              "this should not happen"));
    }

    const auto file_lookahead_limit = TaskScheduler::QueryThreads(context);

    idx_t file_index = global_state.file_index;
    if (!global_state.claims_in_order) {
      file_index = std::max<idx_t>(file_index, global_state.first_unopened);
    }
    idx_t i = 0;
    while (i < file_lookahead_limit) {
      // Try to get new files to open in this loop too otherwise we will only
      // ever open 1 file ahead
      const bool has_file_to_read = file_index < global_state.readers.size();
      if (!has_file_to_read && !TryGetNextFile(global_state, parallel_lock)) {
        return false;
      }
      auto current_file_index = file_index++;

      auto& current_reader_data = *global_state.readers[current_file_index];
      if (current_reader_data.file_state == MultiFileFileState::UNOPENED) {
        global_state.first_unopened = current_file_index + 1;
        if (TrySkipFileFromFilters(context, bind_data, global_state,
                                   current_reader_data, current_file_index)) {
          //! Intentionally do not increase 'i'
          continue;
        }

        if (!OpenFile(context, bind_data, global_state, current_reader_data,
                      current_file_index, parallel_lock, local_state)) {
          //! Intentionally do not increase 'i'
          continue;
        }
        opened_index = current_file_index;
        return true;
      }
      i++;
    }

    return false;
  }

  //! Wait for a file to become available. Parallel lock should be locked when
  //! calling.
  static void WaitForFile(idx_t file_index, MultiFileGlobalState& global_state,
                          std::unique_lock<absl::Mutex>& parallel_lock) {
    while (true) {
      // Get pointer to file mutex before unlocking
      auto& file_mutex = global_state.readers[file_index]->file_mutex;

      // To get the file lock, we first need to release the parallel_lock to
      // prevent deadlocking. Note that this requires getting the ref to the
      // file mutex pointer with the lock still held: readers get be resized
      parallel_lock.unlock();
      absl::MutexLock current_file_lock(file_mutex);
      parallel_lock.lock();

      // Here we have both locks which means we can stop waiting if:
      // - the thread opening the file is done and the file is available
      // - the thread opening the file has failed
      // - the file was somehow scanned till the end while we were waiting
      if (!HasFilesToRead(global_state, parallel_lock) ||
          global_state.readers[global_state.file_index]->file_state !=
            MultiFileFileState::OPENING ||
          global_state.error_opening_file) {
        return;
      }
    }
  }

  //! Wait for the front file's async open. Parallel lock should be locked when
  //! calling, it is held on return.
  static void WaitForAsyncOpen(ClientContext& context,
                               MultiFileGlobalState& gstate,
                               std::unique_lock<absl::Mutex>& parallel_lock) {
    D_ASSERT(parallel_lock.owns_lock());
    auto& read_ahead = *gstate.read_ahead;
    auto still_opening = [&] {
      return HasFilesToRead(gstate, parallel_lock) &&
             !gstate.error_opening_file &&
             gstate.readers[gstate.file_index]->file_state ==
               MultiFileFileState::OPENING;
    };
    while (still_opening()) {
      parallel_lock.unlock();
      SDB_PARK_ONCE_ON_FAILURE("pause_async_open_wait");
      // the open may be queued behind other async work or the async pool may be
      // gone, so run tasks inline
      const bool ran_task = read_ahead.TryRunPendingTask();
      parallel_lock.lock();
      if (ran_task || !still_opening()) {
        continue;
      }
      // the open is in flight: sleep until it settles; the timeout bounds
      // interrupt latency and covers a cancellation that signals without the
      // lock
      gstate.async_open_settled.WaitWithTimeout(parallel_lock.mutex(),
                                                absl::Milliseconds(10));
      parallel_lock.unlock();
      context.InterruptCheck();
      parallel_lock.lock();
    }
  }

  static bool ScansIntoOutput(const BaseFileReader& reader,
                              const MultiFileReaderData& reader_data,
                              const MultiFileGlobalState& gstate,
                              idx_t output_columns) {
    auto& expressions = reader_data.expressions;
    if (!reader.CanScanIntoOutput() || !gstate.projection_ids.empty() ||
        expressions.size() != output_columns ||
        reader.column_indexes.size() != output_columns) {
      return false;
    }
    for (idx_t i = 0; i < output_columns; i++) {
      auto& expression = *expressions[i];
      if (expression.GetExpressionClass() != ExpressionClass::BOUND_REF ||
          downCast<BoundReferenceExpression>(expression).Index() != i) {
        return false;
      }
    }
    return true;
  }

  static void InitializeDecodeChunk(ClientContext& context,
                                    BaseFileReader& reader,
                                    MultiFileReaderData& reader_data,
                                    MultiFileGlobalState& gstate,
                                    MultiFileDecodeState& state,
                                    idx_t file_index, idx_t output_columns) {
    auto& projection_ids = gstate.projection_ids;
    auto& scan_chunk = state.scan_chunk;
    auto& executor = state.executor;

    if (!reader_data.extra_columns.empty()) {
      if (!gstate.multi_file_reader_state ||
          !gstate.multi_file_reader_state->supports_local_extra_columns) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("MultiFileReader added local extra columns without declaring "
                  "support in its global state"));
      }
    }
    if (!projection_ids.empty()) {
      std::vector<LogicalType> extra_columns;
      if (gstate.multi_file_reader_state) {
        extra_columns =
          reader_data.GetExtraColumns(*gstate.multi_file_reader_state);
      }
      const auto expected_expression_count =
        gstate.scanned_types.size() + extra_columns.size();
      if (reader_data.expressions.size() != expected_expression_count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("MultiFileReader input schema contains ",
                  expected_expression_count,
                  " columns, but the reader produced ",
                  reader_data.expressions.size(), " expressions"));
      }
      for (idx_t i = 0; i < gstate.scanned_types.size(); i++) {
        if (reader_data.expressions[i]->GetReturnType() !=
            gstate.scanned_types[i]) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("MultiFileReader input column ", i, " has type ",
                    gstate.scanned_types[i].ToString(),
                    ", but the reader expression has type ",
                    reader_data.expressions[i]->GetReturnType().ToString()));
        }
      }
      for (idx_t i = 0; i < extra_columns.size(); i++) {
        auto expression_idx = gstate.scanned_types.size() + i;
        if (reader_data.expressions[expression_idx]->GetReturnType() !=
            extra_columns[i]) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("MultiFileReader extra column ", i,
                                  " has type ", extra_columns[i].ToString(),
                                  ", but the reader expression has type ",
                                  reader_data.expressions[expression_idx]
                                    ->GetReturnType()
                                    .ToString()));
        }
      }
    }
    state.scan_chunk_file_index = file_index;
    state.filter_executor.ClearExpressions();
    if (reader_data.remaining_filter) {
      state.filter_executor.AddExpression(*reader_data.remaining_filter);
    }
    executor.ClearExpressions();
    state.scans_into_output =
      ScansIntoOutput(reader, reader_data, gstate, output_columns);
    if (state.scans_into_output) {
      scan_chunk.Destroy();
      return;
    }
    //! Initialize the intermediate chunk to be used by the underlying reader
    //! before being finalized
    std::vector<LogicalType> intermediate_chunk_types;
    auto& local_column_ids = reader.column_indexes;
    auto& local_columns = reader.GetColumns();
    for (idx_t i = 0; i < local_column_ids.size(); i++) {
      auto& local_id = local_column_ids[i];

      auto primary_index = local_id.GetPrimaryIndex();
      auto cast_entry = reader.cast_map.find(primary_index);
      auto expr_entry = reader.expression_map.find(ProjectionIndex(i));
      if (cast_entry != reader.cast_map.end()) {
        intermediate_chunk_types.push_back(cast_entry->second);
      } else if (expr_entry != reader.expression_map.end()) {
        auto& expression = expr_entry->second.expression;
        intermediate_chunk_types.push_back(expression->GetReturnType());
      } else if (local_id.IsRowIdColumn()) {
        //! FIXME: should this generically check for all virtual columns??
        intermediate_chunk_types.push_back(LogicalType::ROW_TYPE);
      } else {
        auto& col = local_columns[primary_index];
        //! FIXME: do we need to check whether the MultiFileInfo implementation
        //! supports pushdown ??
        if (local_id.HasType()) {
          intermediate_chunk_types.push_back(local_id.GetScanType());
        } else {
          intermediate_chunk_types.push_back(col.type);
        }
      }
    }
    if (scan_chunk.ColumnCount() == 0 ||
        scan_chunk.GetTypes() != intermediate_chunk_types) {
      scan_chunk.Destroy();
      scan_chunk.Initialize(BufferAllocator::Get(context),
                            intermediate_chunk_types);
    }

    if (!projection_ids.empty()) {
      for (auto& id : projection_ids) {
        executor.AddExpression(*reader_data.expressions[id]);
      }
    } else {
      for (auto& expr : reader_data.expressions) {
        executor.AddExpression(*expr);
      }
    }
  }

  static void ApplyRemainingFilter(MultiFileDecodeState& state,
                                   DataChunk& chunk,
                                   std::span<idx_t> survivors) {
    if (state.filter_executor.expressions.empty() || chunk.size() == 0) {
      return;
    }
    SelectionVector selected(chunk.size());
    const auto count = state.filter_executor.SelectExpression(chunk, selected);
    if (count == chunk.size()) {
      return;
    }
    chunk.Slice(selected, count);
    if (!survivors.empty()) {
      for (idx_t i = 0; i < count; i++) {
        survivors[i] = survivors[selected.get_index(i)];
      }
    }
  }

  //! Whether the plan pins the partitions the scan reads (rather than only
  //! ordering them) - they are then numbered the way get_partition_stats
  //! numbered them when the query was planned
  static bool PinsPartitions(const MultiFileBindData& bind_data) {
    auto& order = bind_data.scan_order;
    return bind_data.partitions_to_scan ||
           (order && (order->row_group_offset != 0 ||
                      order->leading_null_group_offset != 0));
  }

  static bool PlansSample(const MultiFileGlobalState& gstate) {
    return gstate.sample_options && !gstate.sample_options->is_percentage;
  }

  //! The column of an opened file the order column of the scan is read from as
  //! it is - a cast or a default would not keep its order, so there is none
  //! then
  static optional_idx OrderColumnOf(const MultiFileBindData& bind_data,
                                    MultiFileGlobalState& gstate,
                                    MultiFileReaderData& reader_data) {
    auto& order = *bind_data.scan_order;
    if (bind_data.file_list->GetExpandResult() ==
          FileExpandResult::SINGLE_FILE &&
        bind_data.reader_bind.schema.empty()) {
      if (bind_data.IsHivePartitioningColumn(
            order.column_idx.GetPrimaryIndex())) {
        return optional_idx();
      }
      return order.column_idx.GetPrimaryIndex();
    }
    if (order.column_idx.HasChildren()) {
      return optional_idx();
    }
    for (idx_t i = 0;
         i < gstate.column_indexes.size() && i < reader_data.expressions.size();
         i++) {
      auto& column_index = gstate.column_indexes[i];
      if (column_index.IsVirtualColumn() || column_index.HasChildren() ||
          column_index.GetPrimaryIndex() !=
            order.column_idx.GetPrimaryIndex()) {
        continue;
      }
      auto& expression = *reader_data.expressions[i];
      if (expression.GetExpressionType() != ExpressionType::BOUND_REF) {
        return optional_idx();
      }
      auto& reader = *reader_data.reader;
      const auto scan_index =
        downCast<BoundReferenceExpression>(expression).Index();
      if (scan_index >= reader.column_ids.size()) {
        return optional_idx();
      }
      const auto local_id =
        reader.column_ids[MultiFileLocalIndex(scan_index)].GetId();
      if (local_id >= reader.GetColumns().size() ||
          reader.cast_map.find(local_id) != reader.cast_map.end() ||
          reader.GetColumns()[local_id].type != expression.GetReturnType()) {
        return optional_idx();
      }
      return local_id;
    }
    return optional_idx();
  }

  //! Runs work(file_idx) for every file of the scan, on as many threads as the
  //! query has
  class PlanFileTask final : public BaseExecutorTask {
   public:
    PlanFileTask(TaskExecutor& executor, std::atomic<idx_t>& next_file,
                 idx_t file_count, const std::function<void(idx_t)>& work)
      : BaseExecutorTask(executor),
        next_file(next_file),
        file_count(file_count),
        work(work) {}

    TaskExecutionResult ExecuteTaskStep() override {
      const auto file_idx = next_file++;
      if (file_idx >= file_count) {
        return TaskExecutionResult::TASK_FINISHED;
      }
      work(file_idx);
      return next_file < file_count ? TaskExecutionResult::TASK_NOT_FINISHED
                                    : TaskExecutionResult::TASK_FINISHED;
    }

    std::string TaskType() const override { return "PlanFileTask"; }

   private:
    std::atomic<idx_t>& next_file;
    const idx_t file_count;
    const std::function<void(idx_t)>& work;
  };

  static void ForEachFile(ClientContext& context, idx_t file_count,
                          const std::function<void(idx_t)>& work) {
    std::atomic<idx_t> next_file{0};
    const auto task_count =
      std::min<idx_t>(file_count, TaskScheduler::QueryThreads(context));
    TaskExecutor executor(context);
    for (idx_t i = 0; i < task_count; i++) {
      executor.ScheduleTask(
        std::make_unique<PlanFileTask>(executor, next_file, file_count, work));
    }
    executor.WorkOnTasks();
  }

  //! The partitions of one file of a planned scan, with the statistics of the
  //! order column in each
  struct FilePartitions {
    bool listed = false;
    bool opened = false;
    std::vector<PartitionStatistics> partitions;
    std::vector<RowGroupReorderer::PartitionOrderStatistics> statistics;
  };

  static bool CreatePlannedReader(ClientContext& context,
                                  const MultiFileBindData& bind_data,
                                  MultiFileGlobalState& gstate,
                                  idx_t file_idx) {
    auto& reader_data = *gstate.readers[file_idx];
    if (reader_data.union_data) {
      reader_data.reader = bind_data.multi_file_reader->CreateReader(
        context, *gstate.global_state, *reader_data.union_data, bind_data);
    } else {
      reader_data.reader = bind_data.multi_file_reader->CreateReader(
        context, *gstate.global_state, reader_data.file_to_be_opened, file_idx,
        bind_data);
    }
    return InitializeReader(reader_data, bind_data, gstate.column_indexes,
                            gstate.filters, context, file_idx,
                            gstate) != ReaderInitializeType::SKIP_READING_FILE;
  }

  static void OpenClaimedFile(ClientContext& context,
                              const MultiFileBindData& bind_data,
                              MultiFileGlobalState& gstate, idx_t file_idx,
                              std::unique_lock<absl::Mutex>& parallel_lock) {
    auto& reader_data = *gstate.readers[file_idx];
    reader_data.file_state = MultiFileFileState::OPENING;
    parallel_lock.unlock();
    bool opened = false;
    try {
      absl::MutexLock file_lock(reader_data.file_mutex);
      opened = CreatePlannedReader(context, bind_data, gstate, file_idx);
      if (opened) {
        reader_data.reader->SetPartitionsToScan(
          std::move(reader_data.planned_partitions),
          std::move(reader_data.planned_sampling));
        reader_data.reader->PrepareReader(context, *gstate.global_state);
        if (gstate.read_ahead) {
          reader_data.reader->PrepareReadAhead(context, *gstate.global_state);
        }
      }
      parallel_lock.lock();
    } catch (...) {
      parallel_lock.lock();
      gstate.error_opening_file = true;
      throw;
    }
    reader_data.file_state =
      opened ? MultiFileFileState::OPEN : MultiFileFileState::SKIPPED;
    if (!opened) {
      reader_data.reader = nullptr;
    }
  }

  static optional_idx NextPlannedFileToOpen(
    ClientContext& context, const MultiFileGlobalState& gstate) {
    const auto lookahead = TaskScheduler::QueryThreads(context);
    idx_t files_ahead = 0;
    for (auto claim = gstate.planned_claim + 1;
         claim < gstate.planned_files.size() && files_ahead < lookahead;
         claim++) {
      const auto file_index = gstate.planned_files[claim];
      switch (gstate.readers[file_index]->file_state) {
        case MultiFileFileState::UNOPENED:
          return file_index;
        case MultiFileFileState::OPENING:
        case MultiFileFileState::OPEN:
          files_ahead++;
          break;
        default:
          break;
      }
    }
    return optional_idx();
  }

  //! Open a file of a planned scan, unless the filters skip it, and list its
  //! partitions
  static void ListFilePartitions(ClientContext& context,
                                 const MultiFileBindData& bind_data,
                                 MultiFileGlobalState& gstate, idx_t file_idx,
                                 FilePartitions& result) {
    auto& reader_data = *gstate.readers[file_idx];
    if (reader_data.file_state == MultiFileFileState::UNOPENED &&
        !PinsPartitions(bind_data) &&
        TrySkipFileFromFilters(context, bind_data, gstate, reader_data,
                               file_idx)) {
      // the partitions of a file the filters skip are not read - only pinned
      // partitions need its numbering
      result.listed = true;
      return;
    }
    if (reader_data.file_state == MultiFileFileState::UNOPENED) {
      result.opened = true;
      reader_data.file_state =
        CreatePlannedReader(context, bind_data, gstate, file_idx)
          ? MultiFileFileState::OPEN
          : MultiFileFileState::SKIPPED;
    }
    if (!reader_data.reader) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("A file of a scan that plans its partitions was "
                              "released before planning"));
    }
    if (!reader_data.reader->ListPartitions(context, result.partitions)) {
      return;
    }
    result.listed = true;
    // a file the filters skip has no rows to order - its partitions stay
    // unordered, and are not read
    const auto order_column =
      bind_data.scan_order && reader_data.file_state == MultiFileFileState::OPEN
        ? OrderColumnOf(bind_data, gstate, reader_data)
        : optional_idx();
    for (auto& partition : result.partitions) {
      if (order_column.IsValid() && partition.partition_row_group) {
        auto storage_index = bind_data.scan_order->column_idx;
        storage_index.SetIndex(order_column.GetIndex());
        result.statistics.push_back(
          {partition.partition_row_group->GetColumnStatistics(storage_index),
           partition.partition_row_group->MinMaxIsExact(storage_index)});
      } else {
        result.statistics.emplace_back();
      }
      partition.partition_row_group.reset();
    }
    if (reader_data.file_state != MultiFileFileState::OPEN) {
      reader_data.reader = nullptr;
      return;
    }
    gstate.readers[file_idx] =
      reader_data.union_data
        ? std::make_unique<MultiFileReaderData>(reader_data.union_data)
        : std::make_unique<MultiFileReaderData>(reader_data.reader->file);
  }

  //! Plan the partitions a scan reads (MultiFileBindData::PlansPartitions):
  //! every file is opened, the partitions of all of them are numbered in file
  //! order - as get_partition_stats numbers them - and ordered and selected as
  //! the plan asks. Every file is then told which of its partitions to read in
  //! which order, and the claims are made in the planned order across the files
  static void PlanPartitions(ClientContext& context,
                             const MultiFileBindData& bind_data,
                             MultiFileGlobalState& gstate) {
    {
      std::unique_lock<absl::Mutex> parallel_lock(gstate.lock);
      while (TryGetNextFile(gstate, parallel_lock)) {
      }
    }
    // the files are opened and their partitions listed in parallel, as a scan
    // opens the files it reads
    std::vector<FilePartitions> listed(gstate.readers.size());
    ForEachFile(context, listed.size(), [&](idx_t file_idx) {
      ListFilePartitions(context, bind_data, gstate, file_idx,
                         listed[file_idx]);
    });
    std::vector<PartitionStatistics> partitions;
    std::vector<RowGroupReorderer::PartitionOrderStatistics> statistics;
    std::vector<idx_t> file_starts;
    for (idx_t file_idx = 0; file_idx < listed.size(); file_idx++) {
      auto& file = listed[file_idx];
      gstate.files_opened += file.opened;
      if (!file.listed) {
        if (PinsPartitions(bind_data)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
            ERR_MSG("The row groups of \"",
                    gstate.readers[file_idx]->reader->GetFileName(),
                    "\" are no longer known - the files of the scan changed "
                    "after the query was planned"));
        }
        // the partitions cannot be planned - every file is read in the regular
        // way
        for (auto& opened : gstate.readers) {
          if (opened->file_state == MultiFileFileState::OPEN) {
            opened->reader->PrepareReader(context, *gstate.global_state);
          } else if (opened->file_state == MultiFileFileState::SKIPPED) {
            opened->reader = nullptr;
          }
        }
        return;
      }
    }
    for (auto& file : listed) {
      file_starts.push_back(partitions.size());
      for (idx_t i = 0; i < file.partitions.size(); i++) {
        partitions.push_back(std::move(file.partitions[i]));
        statistics.push_back(std::move(file.statistics[i]));
      }
    }
    file_starts.push_back(partitions.size());

    std::vector<idx_t> order;
    if (bind_data.scan_order) {
      order = RowGroupReorderer::OrderPartitions(
        *bind_data.scan_order, statistics, [&](idx_t partition) {
          auto& stats = partitions[partition];
          return stats.count_type == CountType::COUNT_EXACT ? stats.count : 0;
        });
    } else {
      for (idx_t i = 0; i < partitions.size(); i++) {
        order.push_back(i);
      }
    }
    if (bind_data.partitions_to_scan) {
      auto& to_scan = *bind_data.partitions_to_scan;
      for (auto partition : to_scan) {
        if (partition >= partitions.size()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_T_R_SERIALIZATION_FAILURE),
            ERR_MSG(
              "The files of the scan changed after the query was planned"));
        }
      }
      irs::containers::FlatHashSet<idx_t> wanted(to_scan.begin(),
                                                 to_scan.end());
      std::vector<idx_t> kept;
      for (auto partition : order) {
        if (wanted.count(partition)) {
          kept.push_back(partition);
        }
      }
      order = std::move(kept);
    }
    std::optional<ScanSamplingInfo> sampling;
    std::vector<idx_t> partition_rows;
    if (PlansSample(gstate)) {
      idx_t rows = 0;
      for (auto& partition : partitions) {
        partition_rows.push_back(rows);
        rows += partition.count;
      }
      sampling = ScanSamplingInfo::FromOptions(*gstate.sample_options, rows);
      sampling->SetRowCount(rows);
      std::vector<idx_t> sampled;
      for (auto partition : order) {
        if (sampling->KeepsAnyRow(partition_rows[partition],
                                  partitions[partition].count)) {
          sampled.push_back(partition);
        }
      }
      order = std::move(sampled);
    }

    std::vector<std::vector<idx_t>> file_partitions(gstate.readers.size());
    for (auto partition : order) {
      const auto file_idx =
        NumericCast<idx_t>(absl::c_upper_bound(file_starts, partition) -
                           file_starts.begin()) -
        1;
      file_partitions[file_idx].push_back(partition - file_starts[file_idx]);
      gstate.planned_files.push_back(file_idx);
    }
    gstate.planned_claims_left.resize(gstate.readers.size());
    for (idx_t file_idx = 0; file_idx < gstate.readers.size(); file_idx++) {
      gstate.planned_claims_left[file_idx] = file_partitions[file_idx].size();
    }
    for (idx_t file_idx = 0; file_idx < gstate.readers.size(); file_idx++) {
      auto& reader_data = *gstate.readers[file_idx];
      if (reader_data.file_state != MultiFileFileState::UNOPENED ||
          file_partitions[file_idx].empty()) {
        // none of the partitions of this file are read
        reader_data.file_state = MultiFileFileState::SKIPPED;
        reader_data.reader = nullptr;
        continue;
      }
      reader_data.planned_partitions = std::move(file_partitions[file_idx]);
      if (sampling) {
        reader_data.planned_sampling = sampling;
        reader_data.planned_sampling->first_row =
          partition_rows[file_starts[file_idx]];
      }
    }
    gstate.file_index = gstate.readers.size();
    gstate.planned = true;
  }

  //! Claim the next planned partition (see PlanPartitions). The parallel lock
  //! is held on entry, and released when a partition is claimed
  static MultiFileClaimResult ClaimPlannedJob(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& gstate,
    ScanReadAheadJobWrapper<MultiFileScanJobState>& job,
    std::unique_lock<absl::Mutex>& parallel_lock,
    std::vector<std::shared_ptr<BaseFileReader>>& retired) {
    while (gstate.planned_claim < gstate.planned_files.size()) {
      if (gstate.error_opening_file) {
        return MultiFileClaimResult::EXHAUSTED;
      }
      const auto file_index = gstate.planned_files[gstate.planned_claim];
      auto& reader_data = *gstate.readers[file_index];
      if (reader_data.file_state == MultiFileFileState::UNOPENED) {
        OpenClaimedFile(context, bind_data, gstate, file_index, parallel_lock);
        continue;
      }
      if (reader_data.file_state == MultiFileFileState::OPENING) {
        const auto ahead = NextPlannedFileToOpen(context, gstate);
        if (ahead.IsValid()) {
          OpenClaimedFile(context, bind_data, gstate, ahead.GetIndex(),
                          parallel_lock);
          continue;
        }
        auto& file_mutex = reader_data.file_mutex;
        parallel_lock.unlock();
        absl::MutexLock file_lock(file_mutex);
        parallel_lock.lock();
        continue;
      }
      gstate.planned_claim++;
      auto reader = reader_data.reader;
      const bool claimed =
        reader && reader->TryInitializeScan(context, *gstate.global_state,
                                            *job.scan_state);
      if (--gstate.planned_claims_left[file_index] == 0 && reader) {
        // this was the last partition of the file - it is finished once its
        // scans are
        reader_data.file_state = MultiFileFileState::CLOSED;
        reader->FinishFile(context, *gstate.global_state);
        reader_data.closed_reader = reader;
        retired.push_back(std::move(reader_data.reader));
      }
      if (!claimed) {
        continue;
      }
      job.reader = std::move(reader);
      job.reader_data = reader_data;
      job.batch_index = gstate.batch_index++;
      job.file_index = file_index;
      parallel_lock.unlock();
      job.reader->PrepareScan(context, *gstate.global_state, *job.scan_state);
      return MultiFileClaimResult::CLAIMED;
    }
    bind_data.interface->FinishReading(context, *gstate.global_state,
                                       *job.scan_state);
    return MultiFileClaimResult::EXHAUSTED;
  }

  static FileClaim TryClaimFile(
    ClientContext& context, MultiFileGlobalState& gstate,
    ScanReadAheadJobWrapper<MultiFileScanJobState>& job, idx_t file_index,
    std::unique_lock<absl::Mutex>& parallel_lock) {
    if (auto reader = gstate.readers[file_index]->reader;
        reader && reader->NeedsLocalState(*job.scan_state)) {
      parallel_lock.unlock();
      reader->PrepareLocalState(context, *job.scan_state);
      parallel_lock.lock();
      const auto& now = *gstate.readers[file_index];
      if (now.file_state != MultiFileFileState::OPEN || now.reader != reader) {
        return FileClaim::RETRY;
      }
    }
    auto& reader_data = *gstate.readers[file_index];
    if (!reader_data.reader->TryInitializeScan(context, *gstate.global_state,
                                               *job.scan_state)) {
      return FileClaim::DONE;
    }
    job.reader = reader_data.reader;
    job.reader_data = reader_data;
    job.batch_index = gstate.batch_index++;
    job.file_index = file_index;
    if (gstate.held_memory) {
      HoldFile(context, *gstate.held_memory, job);
    }
    parallel_lock.unlock();
    job.reader->PrepareScan(context, *gstate.global_state, *job.scan_state);
    return FileClaim::CLAIMED;
  }

  static void HoldFile(ClientContext& context, HeldMemory& memory,
                       ScanReadAheadJobWrapper<MultiFileScanJobState>& job) {
    const auto bytes =
      downCast<TableFunctionFileReader>(*job.reader).HeldBytes(context);
    if (memory.waiting_jobs.load(std::memory_order_relaxed) > 0 ||
        !job.hold.TryGrow(memory, bytes)) {
      job.waits_for = memory;
      job.waits_for_bytes = bytes;
      memory.waiting_jobs.fetch_add(1, std::memory_order_relaxed);
    }
  }

  static void CloseFile(ClientContext& context, MultiFileGlobalState& gstate,
                        MultiFileReaderData& reader_data,
                        std::vector<std::shared_ptr<BaseFileReader>>& retired) {
    reader_data.file_state = MultiFileFileState::CLOSED;
    reader_data.reader->FinishFile(context, *gstate.global_state);
    reader_data.closed_reader = reader_data.reader;
    retired.push_back(std::move(reader_data.reader));
  }

  static bool TakeRun(MultiFileGlobalState& gstate,
                      ScanReadAheadJobWrapper<MultiFileScanJobState>& job) {
    const auto finished = job.run.size();
    job.run.clear();
    job.run.reserve(gstate.run_files);
    job.run_position = 0;
    job.hold.Release();
    OpenFileInfo file;
    absl::MutexLock guard(gstate.lock);
    gstate.files_done += finished;
    job.run_begin = gstate.files_taken.load(std::memory_order_relaxed);
    while (job.run.size() < gstate.run_files && TakeFile(gstate, file)) {
      if (gstate.held_memory) {
        const auto bytes = ListedBytes(file);
        if (!job.hold.TryGrow(*gstate.held_memory,
                              bytes.IsValid() ? bytes.GetIndex() : 0)) {
          gstate.file_list_scan.current_file_idx--;
          gstate.files_taken.fetch_sub(1, std::memory_order_relaxed);
          break;
        }
      }
      job.run.push_back(std::move(file));
    }
    return !job.run.empty();
  }

  static optional_idx ListedBytes(const OpenFileInfo& file) {
    return file.extended_info ? file.extended_info->file_size : optional_idx();
  }

  static bool OpenOwnFile(ClientContext& context,
                          const MultiFileBindData& bind_data,
                          MultiFileGlobalState& gstate,
                          MultiFileScanJobState& job, OpenFileInfo file,
                          idx_t file_index) {
    if (gstate.shares_mapping && job.own_data) {
      downCast<TableFunctionFileReader>(*job.reader)
        .Reopen(context, std::move(file), file_index);
    } else {
      auto own_data = std::make_unique<MultiFileReaderData>(std::move(file));
      if (TrySkipFileFromFilters(context, bind_data, gstate, *own_data,
                                 file_index)) {
        return false;
      }
      own_data->reader = bind_data.multi_file_reader->CreateReader(
        context, *gstate.global_state, own_data->file_to_be_opened, file_index,
        bind_data);
      if (InitializeReader(*own_data, bind_data, gstate.column_indexes,
                           gstate.filters, context, file_index,
                           gstate) == ReaderInitializeType::SKIP_READING_FILE) {
        return false;
      }
      job.own_data = std::move(own_data);
      job.reader = job.own_data->reader;
      job.reader_data = *job.own_data;
      job.file_index = file_index;
    }
    gstate.files_opened.fetch_add(1, std::memory_order_relaxed);
    job.reader->PrepareReader(context, *gstate.global_state);
    return job.reader->TryInitializeScan(context, *gstate.global_state,
                                         *job.scan_state);
  }

  static MultiFileClaimResult ClaimFromRun(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& gstate,
    ScanReadAheadJobWrapper<MultiFileScanJobState>& job, bool takes_runs) {
    if (job.own_data) {
      job.reader->FinishFile(context, *gstate.global_state);
    }
    while (job.run_position < job.run.size() ||
           (takes_runs && TakeRun(gstate, job))) {
      const auto file_index = job.run_begin + job.run_position;
      if (OpenOwnFile(context, bind_data, gstate, job,
                      std::move(job.run[job.run_position++]), file_index)) {
        job.batch_index = file_index;
        job.reader->PrepareScan(context, *gstate.global_state, *job.scan_state);
        return MultiFileClaimResult::CLAIMED;
      }
    }
    bind_data.interface->FinishReading(context, *gstate.global_state,
                                       *job.scan_state);
    return MultiFileClaimResult::EXHAUSTED;
  }

  static optional_idx AverageListedBytes(const MultiFileList& files) {
    const auto listed = files.GetFileCount(1).count;
    const auto sampled = std::min<idx_t>(listed, 16);
    idx_t bytes = 0;
    for (idx_t i = 0; i < sampled; i++) {
      MultiFileListScanData position;
      position.current_file_idx = i * listed / sampled;
      OpenFileInfo file;
      files.Scan(position, file);
      const auto size = ListedBytes(file);
      if (!size.IsValid()) {
        return optional_idx();
      }
      bytes += size.GetIndex();
    }
    return sampled == 0 ? optional_idx() : optional_idx(bytes / sampled);
  }

  static void PlanRuns(MultiFileGlobalState& gstate) {
    constexpr idx_t RUN_BYTES = idx_t(1) << 18;
    constexpr idx_t OPEN_BYTES = idx_t(1) << 13;
    constexpr idx_t RUNS_PER_THREAD = 4;
    constexpr idx_t SMALL_FILE_OPENERS = 12;
    constexpr idx_t SMALL_FILE_BYTES = idx_t(1) << 17;
    idx_t per_run = 1;
    if (const auto bytes = AverageListedBytes(gstate.file_list);
        bytes.IsValid()) {
      per_run = std::max<idx_t>(RUN_BYTES / (bytes.GetIndex() + OPEN_BYTES), 1);
      gstate.max_threads =
        std::min(gstate.max_threads, SMALL_FILE_OPENERS *
                                       (SMALL_FILE_BYTES + bytes.GetIndex()) /
                                       SMALL_FILE_BYTES);
    }
    auto files = gstate.max_threads * RUNS_PER_THREAD * per_run;
    if (const auto wanted = gstate.files_wanted.load(std::memory_order_relaxed);
        wanted != DConstants::INVALID_INDEX) {
      files = std::min(files, wanted);
    }
    files = std::min(files, gstate.file_list.GetFileCount(files).count);
    const auto runs = std::max<idx_t>((files + per_run - 1) / per_run, 1);
    gstate.max_threads = std::min(gstate.max_threads, runs);
    gstate.run_files = std::min(
      std::max<idx_t>(files / (gstate.max_threads * RUNS_PER_THREAD), 1),
      per_run);
  }

  static bool MappingIsPerScan(const MultiFileBindData& bind_data,
                               const MultiFileGlobalState& gstate) {
    auto& reader_bind = bind_data.reader_bind;
    auto& interface = *bind_data.interface;
    return interface.settings.reopen &&
           reader_bind.hive_partitioning_indexes.empty() &&
           reader_bind.schema.empty() && !gstate.multi_file_reader_state &&
           (interface.settings.reuses_local_state ||
            !interface.function.init_local) &&
           absl::c_all_of(
             gstate.column_indexes, [&](const ColumnIndex& column) {
               const auto index = column.GetPrimaryIndex();
               return index ==
                        MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER ||
                      index == COLUMN_IDENTIFIER_EMPTY ||
                      (!column.IsVirtualColumn() &&
                       reader_bind.filename_idx != index);
             });
  }

  static MultiFileClaimResult ClaimNextJobInternal(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& gstate,
    ScanReadAheadJobWrapper<MultiFileScanJobState>& job, bool takes_runs) {
    if (gstate.one_row_files) {
      return ClaimFromRun(context, bind_data, gstate, job, takes_runs);
    }
    const auto previous = std::move(job.reader);
    const auto previous_file = job.file_index;
    auto& retired = job.retired;
    std::unique_lock<absl::Mutex> parallel_lock(gstate.lock);
    if (gstate.planned) {
      return ClaimPlannedJob(context, bind_data, gstate, job, parallel_lock,
                             retired);
    }
    if (!gstate.claims_in_order && previous &&
        gstate.readers[previous_file]->file_state == MultiFileFileState::OPEN) {
      const auto claim =
        TryClaimFile(context, gstate, job, previous_file, parallel_lock);
      if (claim == FileClaim::CLAIMED) {
        return MultiFileClaimResult::CLAIMED;
      }
      if (claim == FileClaim::DONE) {
        CloseFile(context, gstate, *gstate.readers[previous_file], retired);
      }
    }

    while (true) {
      if (gstate.claim_budget == 0) {
        return MultiFileClaimResult::EXHAUSTED;
      }
      if (gstate.error_opening_file) {
        // the flag only says a file failed, the error itself lives on the
        // read-ahead - report before ending
        if (gstate.read_ahead) {
          gstate.read_ahead->ThrowIfError();
        }
        return MultiFileClaimResult::EXHAUSTED;
      }

      //! If we don't have a file to read, and the MultiFileList has no new file
      //! for us - end the scan
      if (!HasFilesToRead(gstate, parallel_lock) &&
          !TryGetNextFile(gstate, parallel_lock)) {
        bind_data.interface->FinishReading(context, *gstate.global_state,
                                           *job.scan_state);
        return MultiFileClaimResult::EXHAUSTED;
      }

      auto& current_reader_data = *gstate.readers[gstate.file_index];
      if (current_reader_data.file_state == MultiFileFileState::OPEN) {
        const auto claim =
          TryClaimFile(context, gstate, job, gstate.file_index, parallel_lock);
        if (claim == FileClaim::CLAIMED) {
          return MultiFileClaimResult::CLAIMED;
        }
        if (claim == FileClaim::RETRY) {
          continue;
        }
        // Set state to the next file
        ++gstate.file_index;
        CloseFile(context, gstate, current_reader_data, retired);
        continue;
      } else if (current_reader_data.file_state ==
                   MultiFileFileState::SKIPPED ||
                 current_reader_data.file_state == MultiFileFileState::CLOSED) {
        ++gstate.file_index;
        continue;
      }

      if (gstate.read_ahead) {
        // read-ahead: open files on the async pool ahead of decoding, then wait
        // for the front one
        ScheduleFileOpens(context, bind_data, gstate, parallel_lock);
      } else {
        idx_t opened_index;
        const auto local_state =
          gstate.claims_in_order
            ? nullptr
            : optional_ptr<LocalTableFunctionState>(job.scan_state.get());
        if (TryOpenNextFile(context, bind_data, gstate, parallel_lock,
                            opened_index, local_state)) {
          if (!gstate.claims_in_order &&
              TryClaimFile(context, gstate, job, opened_index, parallel_lock) ==
                FileClaim::CLAIMED) {
            return MultiFileClaimResult::CLAIMED;
          }
          continue;
        }
      }

      // Check if the current file is being opened, in that case we need to wait
      // for it.
      if (current_reader_data.file_state == MultiFileFileState::OPENING) {
        if (gstate.read_ahead) {
          WaitForAsyncOpen(context, gstate, parallel_lock);
        } else {
          WaitForFile(gstate.file_index, gstate, parallel_lock);
        }
      }
    }
  }

  static MultiFileClaimResult ClaimNextJob(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& gstate,
    ScanReadAheadJobWrapper<MultiFileScanJobState>& job,
    bool takes_runs = true) {
    const auto result =
      ClaimNextJobInternal(context, bind_data, gstate, job, takes_runs);
    job.retired.clear();
    if (result == MultiFileClaimResult::CLAIMED) {
      ListFilesAhead(gstate);
    }
    return result;
  }

  static std::unique_ptr<LocalTableFunctionState> MultiFileInitLocal(
    ExecutionContext& context, TableFunctionInitInput& input,
    GlobalTableFunctionState* gstate_p) {
    auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
    auto& gstate = downCast<MultiFileGlobalState>(*gstate_p);

    if (IsEmptyResult(bind_data)) {
      return nullptr;
    }

    auto result = std::make_unique<MultiFileLocalState>(context.client);

    if (gstate.read_ahead) {
      // read-ahead jobs bring their own scan state, start empty and claim a job
      // in the first Scan() call
      return std::move(result);
    }

    result->job =
      std::make_unique<ScanReadAheadJobWrapper<MultiFileScanJobState>>();
    result->job->scan_state = bind_data.interface->InitializeLocalState(
      context.client, *gstate.global_state);

    if (ClaimNextJob(context.client, bind_data, gstate, *result->job) !=
        MultiFileClaimResult::CLAIMED) {
      result->job.reset();
      return std::move(result);
    }
    result->job_state = MultiFileJobState::SCHEDULE;
    return std::move(result);
  }

  static void InitializeReadAhead(ClientContext& context,
                                  const MultiFileBindData& bind_data,
                                  MultiFileGlobalState& gstate) {
    auto& interface = *bind_data.interface;
    if (interface.SupportsReadAhead(bind_data)) {
      gstate.read_ahead =
        ScanReadAhead::Create(context, interface.settings.read_ahead_job_bytes);
    }
  }

  static std::unique_ptr<GlobalTableFunctionState> MultiFileInitGlobal(
    ClientContext& context, TableFunctionInitInput& input) {
    auto& bind_data = input.bind_data->CastNoConst<MultiFileBindData>();
    std::unique_ptr<MultiFileGlobalState> result;

    if (IsEmptyResult(bind_data)) {
      result = std::make_unique<MultiFileGlobalState>(*bind_data.file_list);
      result->file_list.InitializeScan(result->file_list_scan);
      result->file_index = 0;
      result->column_indexes = input.column_indexes;
      result->filters = input.filters.get();
      result->op = input.op;
      result->max_threads = 1;
      return std::move(result);
    }

    // before instantiating a scan trigger a dynamic filter pushdown if possible
    // - unless the plan pinned the partitions to read, which are numbered over
    // the files of the bind
    auto new_list =
      PinsPartitions(bind_data)
        ? nullptr
        : MultiFileFilterPushdown(context, bind_data, input.column_indexes,
                                  input.filters);
    if (new_list) {
      result = std::make_unique<MultiFileGlobalState>(std::move(new_list));
    } else {
      result = std::make_unique<MultiFileGlobalState>(*bind_data.file_list);
    }
    auto& file_list = result->file_list;
    file_list.InitializeScan(result->file_list_scan);

    auto& global_columns = bind_data.reader_bind.schema.empty()
                             ? bind_data.columns
                             : bind_data.reader_bind.schema;
    result->multi_file_reader_state =
      bind_data.multi_file_reader->InitializeGlobalState(
        context, bind_data.file_options, bind_data.reader_bind, file_list,
        global_columns, input.column_indexes);

    result->column_indexes = input.column_indexes;
    result->filters = input.filters.get();
    result->sample_options = input.sample_options;
    result->op = input.op;
    const bool plans_partitions =
      bind_data.PlansPartitions() || PlansSample(*result);
    const bool repeatable_percentage_sample =
      input.sample_options && input.sample_options->repeatable &&
      input.sample_options->is_percentage;
    if (!repeatable_percentage_sample) {
      InitializeReadAhead(context, bind_data, *result);
    }
    const auto whole_file_column =
      bind_data.interface->settings.whole_file_column;
    result->one_row_files = whole_file_column.IsValid() && !plans_partitions &&
                            !result->read_ahead &&
                            bind_data.union_readers.empty();
    if ((result->one_row_files ||
         (whole_file_column.IsValid() && result->read_ahead)) &&
        absl::c_any_of(input.column_indexes, [&](const ColumnIndex& column) {
          return whole_file_column == column.GetPrimaryIndex();
        })) {
      result->held_memory = std::make_unique<HeldMemory>(
        BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() / 4);
    }

    if (file_list.IsEmpty()) {
      result->readers.clear();
    } else if (!bind_data.union_readers.empty()) {
      for (auto& reader : bind_data.union_readers) {
        result->readers.push_back(
          std::make_unique<MultiFileReaderData>(reader));
      }
      if (result->readers.size() != file_list.GetTotalFileCount()) {
        result->readers.clear();
      }
    } else if (bind_data.initial_reader && !result->one_row_files) {
      // we can only use the initial reader if it was constructed from the first
      // file
      if (bind_data.initial_reader->GetFileName() ==
          file_list.GetFirstFile().path) {
        result->readers.push_back(std::make_unique<MultiFileReaderData>(
          std::move(bind_data.initial_reader)));
      }
    }

    result->file_index = 0;
    result->global_state =
      bind_data.interface->InitializeGlobalState(context, bind_data, *result);
    result->max_threads = TaskScheduler::QueryThreads(context);
    result->claims_in_order = MultiFileGlobalState::ClaimsInOrder(context);
    result->files_taken.store(result->readers.size(),
                              std::memory_order_relaxed);

    // Ensure all readers are initialized and FileListScan is sync with readers
    // list
    for (auto& reader_data : result->readers) {
      OpenFileInfo file_name;
      idx_t file_idx = result->file_list_scan.current_file_idx;
      file_list.Scan(result->file_list_scan, file_name);
      if (reader_data->union_data) {
        if (file_name.path != reader_data->union_data->GetFileName()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Mismatch in filename order and union reader "
                                  "order in multi file scan"));
        }
      } else {
        D_ASSERT(reader_data->reader);
        if (file_name.path != reader_data->reader->GetFileName()) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Mismatch in filename order and reader order "
                                  "in multi file scan"));
        }
        auto init_result =
          InitializeReader(*reader_data, bind_data, input.column_indexes,
                           input.filters, context, file_idx, *result);
        result->files_opened++;
        if (init_result == ReaderInitializeType::SKIP_READING_FILE) {
          //! File can be skipped entirely, close it and move on - planning the
          //! partitions still numbers its partitions, and releases it
          //! afterwards
          reader_data->file_state = MultiFileFileState::SKIPPED;
          if (!plans_partitions) {
            reader_data->reader = nullptr;
          }
          result->file_index++;
        }
      }
    }
    if (plans_partitions) {
      PlanPartitions(context, bind_data, *result);
    }

    if (input.row_limit.IsValid() && whole_file_column.IsValid()) {
      result->files_wanted.store(
        std::max<idx_t>(input.row_limit.GetIndex(),
                        result->files_taken.load(std::memory_order_relaxed)),
        std::memory_order_relaxed);
    }

    auto expand_result = bind_data.file_list->GetExpandResult();
    auto max_threads = bind_data.interface->MaxThreads(context, bind_data,
                                                       *result, expand_result);
    if (max_threads.IsValid()) {
      result->max_threads =
        std::min<idx_t>(result->max_threads, max_threads.GetIndex());
    }
    if (result->one_row_files) {
      result->shares_mapping = MappingIsPerScan(bind_data, *result);
      PlanRuns(*result);
    } else if (const auto wanted =
                 result->files_wanted.load(std::memory_order_relaxed);
               wanted != DConstants::INVALID_INDEX) {
      result->max_threads =
        std::min<idx_t>(result->max_threads, std::max<idx_t>(wanted, 1));
    }
    if (result->planned) {
      result->max_threads = std::min<idx_t>(
        result->max_threads, std::max<idx_t>(result->planned_files.size(), 1));
    }
    if (repeatable_percentage_sample) {
      // the vectors a repeatable sample keeps follow from the order its random
      // numbers are drawn in
      result->max_threads = 1;
    }
    InitializeProjection(bind_data, input, result);
    return std::move(result);
  }

  static void InitializeProjection(
    const MultiFileBindData& bind_data, TableFunctionInitInput& input,
    std::unique_ptr<MultiFileGlobalState>& result) {
    bool require_extra_columns =
      result->multi_file_reader_state &&
      result->multi_file_reader_state->RequiresExtraColumns();
    if (input.CanRemoveFilterColumns() || require_extra_columns) {
      if (!input.projection_ids.empty()) {
        result->projection_ids = input.projection_ids;
      } else {
        result->projection_ids.resize(input.column_indexes.size());
        for (idx_t i = 0; i < input.column_indexes.size(); i++) {
          result->projection_ids[i] = i;
        }
      }

      const auto table_types = bind_data.types;
      for (const auto& col_idx : input.column_indexes) {
        auto column_id = col_idx.GetPrimaryIndex();
        if (col_idx.IsVirtualColumn()) {
          auto entry = bind_data.virtual_columns.find(column_id);
          if (entry == bind_data.virtual_columns.end()) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_INTERNAL_ERROR),
              ERR_MSG("MultiFileReader - virtual column definition not found"));
          }
          result->scanned_types.emplace_back(entry->second.type);
        } else {
          result->scanned_types.push_back(
            col_idx.HasType() ? col_idx.GetScanType() : table_types[column_id]);
        }
      }
    }
  }

  static bool MultiFileSupportsLookup(ClientContext& context,
                                      const LogicalGet& get,
                                      TableFunctionLookupInfo& info) {
    auto& bind_data = downCast<MultiFileBindData>(*get.bind_data);
    if (IsEmptyResult(bind_data)) {
      return false;
    }
    info.remote =
      FileSystem::IsRemoteFile(bind_data.file_list->GetFirstFile().path);
    if (!bind_data.interface->SupportsLookup(bind_data, info) ||
        get.function.get_multi_file_reader ||
        bind_data.file_options.hive_partitioning ||
        bind_data.file_options.filename) {
      return false;
    }
    auto& column_ids = get.GetColumnIds();
    for (idx_t i = 0; i < column_ids.size(); i++) {
      info.fetchable[i] = info.fetchable[i] && !column_ids[i].IsVirtualColumn();
    }
    return true;
  }

  static TableFunction MultiFileGetLookupFunction(ClientContext& context,
                                                  const LogicalGet& source) {
    TableFunction lookup;
    lookup.init_global = MultiFileLookupInitGlobal;
    lookup.init_local = MultiFileLookupInitLocal;
    lookup.in_out_function = MultiFileLookup;
    return lookup;
  }

  static std::unique_ptr<GlobalTableFunctionState> MultiFileLookupInitGlobal(
    ClientContext& context, TableFunctionInitInput& input) {
    auto& bind_data = input.bind_data->CastNoConst<MultiFileBindData>();
    auto result = std::make_unique<MultiFileGlobalState>(*bind_data.file_list);
    auto& global_columns = bind_data.reader_bind.schema.empty()
                             ? bind_data.columns
                             : bind_data.reader_bind.schema;
    result->multi_file_reader_state =
      bind_data.multi_file_reader->InitializeGlobalState(
        context, bind_data.file_options, bind_data.reader_bind,
        *bind_data.file_list, global_columns, input.column_indexes);
    result->column_indexes = input.column_indexes;
    result->filters = input.filters.get();
    result->op = input.op;
    result->global_state =
      bind_data.interface->InitializeGlobalState(context, bind_data, *result);
    result->max_threads = TaskScheduler::QueryThreads(context);
    InitializeProjection(bind_data, input, result);
    return std::move(result);
  }

  static std::unique_ptr<LocalTableFunctionState> MultiFileLookupInitLocal(
    ExecutionContext& context, TableFunctionInitInput&,
    GlobalTableFunctionState*) {
    return std::make_unique<MultiFileLookupLocalState>();
  }

  static MultiFileReaderData& GetLookupReader(
    ClientContext& context, const MultiFileBindData& bind_data,
    MultiFileGlobalState& gstate, idx_t file_index) {
    auto& reader_data = [&]() -> MultiFileReaderData& {
      absl::MutexLock guard(gstate.lock);
      if (gstate.readers.size() <= file_index) {
        gstate.readers.resize(file_index + 1);
      }
      auto& slot = gstate.readers[file_index];
      if (!slot) {
        MultiFileListScanData position;
        position.current_file_idx = file_index;
        OpenFileInfo file;
        bind_data.file_list->Scan(position, file);
        slot = std::make_unique<MultiFileReaderData>(std::move(file));
      }
      return *slot;
    }();
    absl::MutexLock guard(reader_data.file_mutex);
    if (reader_data.file_state == MultiFileFileState::UNOPENED) {
      reader_data.reader = bind_data.multi_file_reader->CreateReader(
        context, *gstate.global_state, reader_data.file_to_be_opened,
        file_index, bind_data);
      gstate.files_opened++;
      if (InitializeReader(reader_data, bind_data, gstate.column_indexes,
                           gstate.filters, context, file_index,
                           gstate) == ReaderInitializeType::SKIP_READING_FILE) {
        reader_data.file_state = MultiFileFileState::SKIPPED;
        reader_data.reader = nullptr;
        return reader_data;
      }
      reader_data.reader->PrepareReader(context, *gstate.global_state);
      reader_data.file_state = MultiFileFileState::OPEN;
    }
    return reader_data;
  }

  struct LookupOutput {
    DataChunk& output;
    std::span<idx_t> survivors;
    idx_t found = 0;
    absl::Mutex lock;
  };

  static void LookupFileGroup(ClientContext& context,
                              MultiFileBindData& bind_data,
                              MultiFileGlobalState& gstate,
                              MultiFileLookupLocalState& lstate,
                              MultiFileLookupWorkspace& workspace,
                              const MultiFileLookupGroup& group,
                              LookupOutput& result) {
    auto& reader_data =
      GetLookupReader(context, bind_data, gstate, group.file_index);
    if (!reader_data.reader) {
      return;
    }
    auto& reader = *reader_data.reader;
    if (workspace.scan_chunk_file_index != group.file_index) {
      InitializeDecodeChunk(context, reader, reader_data, gstate, workspace,
                            group.file_index,
                            workspace.file_output.ColumnCount());
    }
    auto& scan_chunk = workspace.scans_into_output ? workspace.file_output
                                                   : workspace.scan_chunk;
    const auto count = group.end - group.begin;
    workspace.survivors.resize(count);
    scan_chunk.Reset();
    reader.Lookup(
      context, *gstate.global_state, *lstate.scan_states.at(group.file_index),
      std::span<const int64_t>(lstate.rows.data() + group.begin, count),
      workspace.survivors, scan_chunk);
    ApplyRemainingFilter(workspace, scan_chunk, workspace.survivors);
    const auto read = scan_chunk.size();
    if (read == 0) {
      return;
    }
    if (!workspace.scans_into_output) {
      workspace.file_output.Reset();
      workspace.file_output.SetChildCardinality(read);
    }
    bind_data.multi_file_reader->FinalizeChunk(
      context, bind_data, reader, reader_data, scan_chunk,
      workspace.file_output, workspace.executor,
      gstate.multi_file_reader_state);
    absl::MutexLock guard(result.lock);
    for (idx_t c = 0; c < result.output.ColumnCount(); c++) {
      VectorOperations::Copy(workspace.file_output.data[c],
                             result.output.data[c], read, 0, result.found);
    }
    for (idx_t r = 0; r < read; r++) {
      result.survivors[result.found + r] =
        lstate.order[group.begin + workspace.survivors[r]].position;
    }
    result.found += read;
  }

  static OperatorResultType MultiFileLookup(ExecutionContext& context,
                                            TableFunctionInput& data,
                                            DataChunk& input,
                                            DataChunk& output) {
    auto& bind_data = data.bind_data->CastNoConst<MultiFileBindData>();
    auto& gstate = downCast<MultiFileGlobalState>(*data.global_state);
    auto& lstate = downCast<MultiFileLookupLocalState>(*data.local_state);
    const auto count = input.size();
    const auto files = input.data[0].Values<idx_t>();
    const auto rows = input.data[1].Values<int64_t>();
    auto* const lookups = lstate.sorting.Start(count);
    for (idx_t i = 0; i < count; i++) {
      lookups[i] = {files[i].GetValue(), rows[i].GetValue(), i};
    }
    lstate.order = lstate.sorting.Sort(
      count, irs::ordering::TwoWords{[](const MultiFileLookupRow& lookup,
                                        size_t depth) {
        return depth == 0 ? lookup.file : irs::OrderedWord<0>(lookup.row);
      }});
    lstate.rows.resize(count);
    lstate.groups.clear();
    for (idx_t i = 0; i < count; i++) {
      const auto file_index = lstate.order[i].file;
      lstate.rows[i] = lstate.order[i].row;
      if (lstate.groups.empty() ||
          lstate.groups.back().file_index != file_index) {
        lstate.groups.push_back({file_index, i, i});
        auto& scan_state = lstate.scan_states[file_index];
        if (!scan_state) {
          scan_state = bind_data.interface->InitializeLocalState(
            context.client, *gstate.global_state);
        }
      }
      lstate.groups.back().end = i + 1;
    }
    const auto pool =
      bind_data.interface->LookupPool(context.client, bind_data);
    const auto threads = pool == TaskSchedulerType::ASYNC
                           ? TaskScheduler::QueryAsyncThreads(context.client)
                           : TaskScheduler::QueryThreads(context.client);
    const auto tasks = std::min<idx_t>(lstate.groups.size(), threads);
    while (lstate.workspaces.size() < tasks) {
      lstate.workspaces.push_back(std::make_unique<MultiFileLookupWorkspace>(
        context.client, output.GetTypes()));
    }
    LookupOutput result{output, data.pk_survivors};
    if (tasks <= 1) {
      for (auto& group : lstate.groups) {
        LookupFileGroup(context.client, bind_data, gstate, lstate,
                        *lstate.workspaces[0], group, result);
      }
    } else {
      RunLookupTasks(
        context.client, tasks, lstate.groups.size(),
        [&](idx_t task, idx_t group) {
          LookupFileGroup(context.client, bind_data, gstate, lstate,
                          *lstate.workspaces[task], lstate.groups[group],
                          result);
        },
        pool);
    }
    output.SetCardinalityUnsafe(result.found);
    return OperatorResultType::NEED_MORE_INPUT;
  }

  static OperatorPartitionData MultiFileGetPartitionData(
    ClientContext& context, TableFunctionGetPartitionInput& input) {
    auto& bind_data = input.bind_data->CastNoConst<MultiFileBindData>();
    auto& data = downCast<MultiFileLocalState>(*input.local_state);
    auto& gstate = downCast<MultiFileGlobalState>(*input.global_state);
    auto& job = *data.job;
    OperatorPartitionData partition_data(job.batch_index);
    bind_data.multi_file_reader->GetPartitionData(
      context, bind_data.reader_bind, *job.reader_data,
      gstate.multi_file_reader_state, input.partition_info, partition_data);
    return partition_data;
  }

  //! Emit the current output to the caller, or signal the loop to continue when
  //! there is nothing to emit yet.
  static bool EmitOutput(TableFunctionInput& data_p, DataChunk& output) {
    if (output.size() == 0 && data_p.results_execution_mode ==
                                AsyncResultsExecutionMode::SYNCHRONOUS) {
      return false;
    }
    data_p.async_result = SourceResultType::HAVE_MORE_OUTPUT;
    return true;
  }

  static MultiFileDecodeResult DecodeCurrentJob(ClientContext& context,
                                                TableFunctionInput& data_p,
                                                MultiFileLocalState& data,
                                                MultiFileGlobalState& gstate,
                                                MultiFileBindData& bind_data,
                                                DataChunk& output) {
    auto& job = *data.job;
    if (data.scan_chunk_file_index != job.file_index) {
      // if the file changes we need to initialize the chunk again
      InitializeDecodeChunk(context, *job.reader, *job.reader_data, gstate,
                            data, job.file_index, output.ColumnCount());
    }
    auto& scan_chunk = data.scans_into_output ? output : data.scan_chunk;
    if (!data.resuming_blocked_scan && !data.scans_into_output) {
      // A BLOCKED scan leaves partial data in the chunk (e.g. filter prefetch
      // from parquet) that the resume must keep. Hence, we only reset if we are
      // not resuming from a blocked scan.
      scan_chunk.Reset();
    }
    const auto interrupt =
      data_p.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR
        ? data_p.interrupt_state
        : nullptr;
    auto res = job.reader->Scan(context, *gstate.global_state, *job.scan_state,
                                scan_chunk, interrupt);

    data.resuming_blocked_scan =
      res.GetResultType() == AsyncResultType::BLOCKED;
    if (res.GetResultType() == AsyncResultType::BLOCKED) {
      return data_p.HandleBlocked(res) ? MultiFileDecodeResult::RETURN_TO_CALLER
                                       : MultiFileDecodeResult::CONTINUE;
    }

    ApplyRemainingFilter(data, scan_chunk, {});
    if (!data.scans_into_output) {
      output.SetChildCardinality(scan_chunk.size());
    }
    if (scan_chunk.size() > 0) {
      data.rows_scanned += scan_chunk.size();
      bind_data.multi_file_reader->FinalizeChunk(
        context, bind_data, *job.reader, *job.reader_data, scan_chunk, output,
        data.executor, gstate.multi_file_reader_state);
      output.SetChildCardinality(output.size());
    }
    if (res.GetResultType() == AsyncResultType::HAVE_MORE_OUTPUT) {
      // More chunks left on this batch, lets keep going
      return EmitOutput(data_p, output)
               ? MultiFileDecodeResult::RETURN_TO_CALLER
               : MultiFileDecodeResult::CONTINUE;
    }
    if (res.GetResultType() != AsyncResultType::FINISHED) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected result in MultiFileScan, must be FINISHED, is ",
                magic_enum::enum_name(res.GetResultType())));
    }
    return MultiFileDecodeResult::JOB_FINISHED;
  }

  //! Claims the next job and schedules its I/O, filling io_tasks when the I/O
  //! was detached to the pool.
  static std::unique_ptr<ScanReadAheadJobWrapper<MultiFileScanJobState>>
  ProduceJob(ClientContext& context, const MultiFileBindData& bind_data,
             MultiFileGlobalState& gstate, MultiFileLocalState& lstate,
             std::vector<std::unique_ptr<AsyncTask>>& io_tasks,
             ScanReadAheadProduce& outcome) {
    auto job =
      std::make_unique<ScanReadAheadJobWrapper<MultiFileScanJobState>>();
    // jobs recycle finished scan states, create a fresh one when none was
    // available
    job->scan_state = lstate.spare_state ? std::move(lstate.spare_state)
                                         : gstate.state_pool.TryPop();
    if (!job->scan_state) {
      job->scan_state = bind_data.interface->InitializeLocalState(
        context, *gstate.global_state);
    }
    if (ClaimNextJob(context, bind_data, gstate, *job) !=
        MultiFileClaimResult::CLAIMED) {
      return nullptr;
    }
    if (job->waits_for) {
      return job;
    }
    auto scheduled =
      job->reader->ScheduleIO(context, *gstate.global_state, *job->scan_state);
    if (scheduled.GetResultType() == AsyncResultType::FINISHED) {
      RecycleScanState(gstate, lstate, std::move(job->scan_state));
      if (gstate.files_wanted.load(std::memory_order_relaxed) !=
          DConstants::INVALID_INDEX) {
        ReplaceEmptyFile(gstate);
      }
      gstate.read_ahead->SkipBatch(job->batch_index);
      outcome = ScanReadAheadProduce::SKIPPED;
      return nullptr;
    }
    if (scheduled.GetResultType() == AsyncResultType::BLOCKED) {
      // if we got blocked, we have tasks for the pool
      io_tasks = scheduled.ExtractAsyncTasks();
    }
    return job;
  }

  static void RecycleScanState(MultiFileGlobalState& gstate,
                               MultiFileLocalState& lstate,
                               std::unique_ptr<LocalTableFunctionState> state) {
    if (lstate.spare_state) {
      gstate.state_pool.Push(std::move(state));
    } else {
      lstate.spare_state = std::move(state);
    }
  }

  static ScanReadAheadAcquire AcquireNextPerThread(ClientContext& context,
                                                   TableFunctionInput& input,
                                                   MultiFileLocalState& lstate,
                                                   MultiFileGlobalState& gstate,
                                                   MultiFileBindData& bind_data,
                                                   bool takes_runs) {
    if (lstate.job_state == MultiFileJobState::NONE) {
      if (!lstate.job ||
          ClaimNextJob(context, bind_data, gstate, *lstate.job, takes_runs) !=
            MultiFileClaimResult::CLAIMED) {
        if (gstate.held_memory) {
          lstate.job.reset();
        }
        return ScanReadAheadAcquire::EXHAUSTED;
      }
      lstate.job_state = MultiFileJobState::SCHEDULE;
    }
    if (lstate.job_state == MultiFileJobState::SCHEDULE) {
      return ScheduleClaimedJob(context, input, lstate, gstate);
    }
    return ScanReadAheadAcquire::ACQUIRED;
  }

  static ScanReadAheadAcquire ScheduleClaimedJob(ClientContext& context,
                                                 TableFunctionInput& input,
                                                 MultiFileLocalState& lstate,
                                                 MultiFileGlobalState& gstate) {
    auto& job = *lstate.job;
    auto scheduled =
      job.reader->ScheduleIO(context, *gstate.global_state, *job.scan_state);
    lstate.job_state = MultiFileJobState::DECODE;
    if (scheduled.GetResultType() == AsyncResultType::BLOCKED &&
        input.HandleBlocked(scheduled)) {
      return ScanReadAheadAcquire::PARKED;
    }
    return ScanReadAheadAcquire::ACQUIRED;
  }

  static ScanReadAheadAcquire AcquireNextReadAhead(
    ClientContext& context, TableFunctionInput& data_p,
    MultiFileLocalState& lstate, MultiFileGlobalState& gstate,
    MultiFileBindData& bind_data) {
    auto& read_ahead = *gstate.read_ahead;
    if (lstate.job_state == MultiFileJobState::WAIT_IO) {
      // resuming after parking, the job's I/O has completed
      read_ahead.WaitForJob(*lstate.job);
      lstate.job_state = MultiFileJobState::DECODE;
      return ScanReadAheadAcquire::ACQUIRED;
    }
    if (gstate.held_memory) {
      lstate.job.reset();
      lstate.scan_chunk.Reset();
    }
    std::unique_ptr<ScanReadAheadJob> claimed;
    auto acquired = read_ahead.AcquireJob(
      context, data_p,
      [&](std::vector<std::unique_ptr<AsyncTask>>& io_tasks,
          ScanReadAheadProduce& outcome) {
        return ProduceJob(context, bind_data, gstate, lstate, io_tasks,
                          outcome);
      },
      claimed);
    if (acquired == ScanReadAheadAcquire::EXHAUSTED) {
      // finish scan states left in the recycle pool so per-file accounting
      // completes
      if (lstate.spare_state) {
        bind_data.interface->FinishReading(context, *gstate.global_state,
                                           *lstate.spare_state);
        lstate.spare_state.reset();
      }
      while (auto state = gstate.state_pool.TryPop()) {
        bind_data.interface->FinishReading(context, *gstate.global_state,
                                           *state);
      }
      return acquired;
    }
    lstate.job = downCast<ScanReadAheadJobWrapper<MultiFileScanJobState>>(
      std::move(claimed));
    if (lstate.job->waits_for) {
      lstate.job->waits_for = nullptr;
      return ScheduleClaimedJob(context, data_p, lstate, gstate);
    }
    lstate.job_state = acquired == ScanReadAheadAcquire::PARKED
                         ? MultiFileJobState::WAIT_IO
                         : MultiFileJobState::DECODE;
    return acquired;
  }

  static void MultiFileScan(ClientContext& context, TableFunctionInput& data_p,
                            DataChunk& output) {
    if (!data_p.local_state) {
      data_p.async_result = SourceResultType::FINISHED;
      return;
    }
    auto& data = downCast<MultiFileLocalState>(*data_p.local_state);
    auto& gstate = downCast<MultiFileGlobalState>(*data_p.global_state);
    auto& bind_data = data_p.bind_data->CastNoConst<MultiFileBindData>();

    do {
      // Acquire a job whenever we don't hold one ready to decode
      if (data.job_state != MultiFileJobState::DECODE) {
        if (data_p.bound_keeper) {
          data_p.bound_keeper->Tighten();
        }
        const bool enough_rows =
          data.job_state == MultiFileJobState::NONE && data_p.enough_rows &&
          data_p.enough_rows->load(std::memory_order_relaxed);
        auto acquired =
          enough_rows && !gstate.one_row_files ? ScanReadAheadAcquire::EXHAUSTED
          : gstate.read_ahead
            ? AcquireNextReadAhead(context, data_p, data, gstate, bind_data)
            : AcquireNextPerThread(context, data_p, data, gstate, bind_data,
                                   !enough_rows);
        switch (acquired) {
          case ScanReadAheadAcquire::PARKED:
            return;
          case ScanReadAheadAcquire::EXHAUSTED:
            data_p.async_result = SourceResultType::FINISHED;
            return;
          case ScanReadAheadAcquire::ACQUIRED:
            data.rows_before_job = data.rows_scanned;
            break;
        }
      }
      switch (
        DecodeCurrentJob(context, data_p, data, gstate, bind_data, output)) {
        case MultiFileDecodeResult::CONTINUE:
          break;
        case MultiFileDecodeResult::RETURN_TO_CALLER:
          return;
        case MultiFileDecodeResult::JOB_FINISHED: {
          if (gstate.read_ahead) {
            // hand the scan state back so learned reader state carries over to
            // jobs created later
            RecycleScanState(gstate, data, std::move(data.job->scan_state));
          }
          data.job_state = MultiFileJobState::NONE;
          if (gstate.files_wanted.load(std::memory_order_relaxed) !=
                DConstants::INVALID_INDEX &&
              data.rows_scanned == data.rows_before_job) {
            ReplaceEmptyFile(gstate);
          }
          // emit any trailing chunk, then loop to acquire the next job
          if (EmitOutput(data_p, output)) {
            return;
          }
          break;
        }
      }
      if (data.scans_into_output) {
        output.Reset();
      }
    } while (true);
  }

  static std::unique_ptr<BaseStatistics> MultiFileScanStatsExtended(
    ClientContext& context, TableFunctionGetStatisticsInput& input) {
    auto result = MultiFileScanStatsInternal(context, input);
    if (!result) {
      return nullptr;
    }
    auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
    auto& column_index = input.column_index;
    if (!column_index.IsVirtualColumn() && !column_index.IsPushdownExtract() &&
        result->GetType() != bind_data.types[column_index.GetPrimaryIndex()]) {
      // the column is read as a type other than the one the file stores it as -
      // the statistics of the file describe the stored type, so they say
      // nothing about the column the scan produces
      return nullptr;
    }
    return result;
  }

  static std::unique_ptr<BaseStatistics> MultiFileScanStatsInternal(
    ClientContext& context, TableFunctionGetStatisticsInput& input) {
    auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
    auto& column_index = input.column_index;

    auto reader = bind_data.initial_reader ? bind_data.initial_reader
                                           : bind_data.statistics_reader.lock();
    if (!reader) {
      // no reader
      return nullptr;
    }
    // scanning single file and we have the metadata read already
    if (column_index.IsVirtualColumn()) {
      return nullptr;
    }

    auto primary_index = column_index.GetPrimaryIndex();
    const auto& col_name = bind_data.names[primary_index];
    auto& file_row_number_idx = bind_data.reader_bind.file_row_number_idx;
    if (file_row_number_idx.IsValid() &&
        file_row_number_idx.GetIndex() == primary_index) {
      // the column is read from the row number virtual column of the reader
      if (bind_data.file_list->GetExpandResult() ==
          FileExpandResult::MULTIPLE_FILES) {
        return nullptr;
      }
      return reader->GetVirtualColumnStatistics(
        context, MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
    }

    // a hive partitioning column overrides any file column of the same name -
    // the statistics stored in the file describe the overridden column and can
    // even have a different type, so they cannot be used here
    for (auto& hive_partitioning_index :
         bind_data.reader_bind.hive_partitioning_indexes) {
      if (hive_partitioning_index.index == primary_index) {
        return nullptr;
      }
    }

    // NOTE: we do not want to parse the file metadata for the sole purpose of
    // getting column statistics
    const bool multiple_files = bind_data.file_list->GetExpandResult() ==
                                FileExpandResult::MULTIPLE_FILES;
    std::vector<std::shared_ptr<BaseUnionData>> locked_union_readers;
    for (auto& union_reader : bind_data.statistics_union_readers) {
      locked_union_readers.push_back(union_reader.lock());
      if (!locked_union_readers.back()) {
        return nullptr;
      }
    }
    auto& union_readers = bind_data.union_readers.empty()
                            ? locked_union_readers
                            : bind_data.union_readers;
    if (multiple_files &&
        (!bind_data.file_options.union_by_name || union_readers.empty())) {
      // multiple files, but no union_by_name: no luck!
      return nullptr;
    }
    auto result = reader->GetStatistics(context, col_name);
    if (result && multiple_files) {
      for (idx_t i = 1; i < union_readers.size(); i++) {
        auto& union_reader = *union_readers[i];
        auto stats = union_reader.GetStatistics(context, col_name);
        if (!stats || result->GetType() != stats->GetType()) {
          return nullptr;
        }
        result->Merge(*stats);
      }
    }
    if (!result || !column_index.IsPushdownExtract()) {
      return result;
    }
    auto storage_index = StorageIndex::FromColumnIndex(column_index);
    return result->PushdownExtract(storage_index.GetChildIndexes()[0]);
  }

  static double MultiFileProgress(
    ClientContext& context, const FunctionData* bind_data_p,
    const GlobalTableFunctionState* global_state) {
    auto& gstate = downCast<MultiFileGlobalState>(*global_state);
    if (gstate.planned) {
      // the planned partitions are claimed across the files - the claims made
      // tell the progress
      absl::MutexLock parallel_lock(gstate.lock);
      if (gstate.planned_files.empty()) {
        return 100.0;
      }
      return 100.0 * static_cast<double>(gstate.planned_claim) /
             static_cast<double>(gstate.planned_files.size());
    }

    gstate.shows_progress.store(true, std::memory_order_relaxed);
    auto count_info = gstate.file_list.GetFileCount();
    const auto total_count = count_info.EstimateTotal();
    if (total_count == 0) {
      return count_info.type == FileExpansionType::ALL_FILES_EXPANDED ? 100.0
                                                                      : 0.0;
    }
    if (gstate.one_row_files) {
      absl::MutexLock guard(gstate.lock);
      return 100.0 * static_cast<double>(gstate.files_done) / total_count;
    }
    absl::MutexLock parallel_lock(gstate.lock);
    double total_progress =
      100.0 * static_cast<double>(gstate.completed_file_index);
    // iterate over the files we haven't completed yet
    for (idx_t i = gstate.completed_file_index;
         i <= gstate.file_index && i < gstate.readers.size(); i++) {
      auto& reader_data_ptr = gstate.readers[i];
      if (!reader_data_ptr) {
        continue;
      }
      auto& reader_data = *reader_data_ptr;
      // Initialize progress_in_file with a default value to avoid uninitialized
      // variable usage
      double progress_in_file = 0.0;
      if (reader_data.file_state == MultiFileFileState::OPEN) {
        // file is currently open - get the progress within the file
        progress_in_file = reader_data.reader->GetProgressInFile(context);
      } else if (reader_data.file_state == MultiFileFileState::SKIPPED) {
        // file was skipped (e.g. pruned by a filter) - there is nothing left to
        // read
        progress_in_file = 100.0;
      } else if (reader_data.file_state == MultiFileFileState::CLOSED) {
        // file has been closed - check if the reader is still in use
        auto reader = reader_data.closed_reader.lock();
        if (!reader) {
          // reader has been destroyed - we are done with this file
          progress_in_file = 100.0;
        } else {
          // file is still being read
          progress_in_file = reader->GetProgressInFile(context);
        }
      }
      progress_in_file =
        std::max<double>(std::min<double>(progress_in_file, 100.0), 0.0);
      total_progress += progress_in_file;
      if (i == gstate.completed_file_index && progress_in_file >= 100) {
        // if the progress in this file is 100, we have completed the file
        // we don't need to check anymore in the next iteration
        gstate.completed_file_index++;
      }
    }
    return total_progress / total_count;
  }

  static std::unique_ptr<NodeStatistics> MultiFileCardinality(
    ClientContext& context, const FunctionData* bind_data) {
    auto& data = downCast<MultiFileBindData>(*bind_data);
    if (IsEmptyResult(data)) {
      return std::make_unique<NodeStatistics>(idx_t(0));
    }
    auto file_list_cardinality_estimate =
      data.multi_file_reader->GetCardinality(*data.file_list);
    if (file_list_cardinality_estimate) {
      return file_list_cardinality_estimate;
    }
    if (data.file_options.union_by_name) {
      // for UNION BY NAME - check if we can get a cardinality estimate from the
      // (already opened) union readers
      bool has_exact_cardinality = true;
      idx_t cardinality = 0;
      for (auto& union_data : data.union_readers) {
        auto file_cardinality = union_data->TryGetCardinalityEstimate();
        if (!file_cardinality.IsValid()) {
          has_exact_cardinality = false;
          break;
        }
        cardinality += file_cardinality.GetIndex();
      }
      if (has_exact_cardinality) {
        return std::make_unique<NodeStatistics>(cardinality);
      }
    }
    // get the file count - for >500 files we allow an estimate: at most twice
    // as many, as the folders that are not listed yet can be empty
    const auto listed = data.file_list->GetFileCount(500);
    const auto estimated_file_count = static_cast<idx_t>(std::llround(
      std::min(listed.EstimateTotal(), 2 * static_cast<double>(listed.count))));
    return data.interface->GetCardinality(context, data, estimated_file_count);
  }

  static void MultiFileComplexFilterPushdown(
    ClientContext& context, LogicalGet& get, FunctionData* bind_data_p,
    std::vector<std::unique_ptr<Expression>>& filters) {
    auto& data = downCast<MultiFileBindData>(*bind_data_p);

    MultiFilePushdownInfo info(get.table_index, data.names, get.GetColumnIds(),
                               get.extra_info);
    auto new_list = data.multi_file_reader->ComplexFilterPushdown(
      context, *data.file_list, data.file_options, info, filters);

    if (new_list) {
      data.file_list = std::move(new_list);
      MultiFileReader::PruneReaders(data, *data.file_list);
    }
  }

  static TablePartitionInfo MultiFileGetPartitionInfo(
    ClientContext& context, TableFunctionPartitionInput& input) {
    auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
    if (IsEmptyResult(bind_data)) {
      return TablePartitionInfo::NOT_PARTITIONED;
    }
    return bind_data.multi_file_reader->GetPartitionInfo(
      context, bind_data.reader_bind, input);
  }

  static virtual_column_map_t MultiFileGetVirtualColumns(
    ClientContext& context, optional_ptr<FunctionData> bind_data_p) {
    auto& bind_data = downCast<MultiFileBindData>(*bind_data_p);
    virtual_column_map_t result;
    if (IsEmptyResult(bind_data)) {
      return result;
    }
    MultiFileReader::GetVirtualColumns(context, bind_data.reader_bind, result);

    bind_data.interface->GetVirtualColumns(context, bind_data, result);

    bind_data.virtual_columns = result;
    return result;
  }

  static void MultiFileGetMetrics(TableFunctionGetMetricsInput& input) {
    auto& gstate = downCast<MultiFileGlobalState>(*input.global_state);
    if (input.local_state) {
      auto& local = downCast<MultiFileLocalState>(*input.local_state);
      input.operator_metrics.rows_scanned = local.rows_scanned;
    }
    auto files_loaded = gstate.files_opened.load();
    input.operator_metrics.AddExtraInfo("Total Files Read",
                                        absl::StrCat(files_loaded));

    constexpr size_t FILE_NAME_LIST_LIMIT = 5;
    auto file_paths =
      gstate.file_list.GetDisplayFileList(FILE_NAME_LIST_LIMIT + 1);
    if (!file_paths.empty()) {
      const auto shown = static_cast<ptrdiff_t>(
        std::min<idx_t>(file_paths.size(), FILE_NAME_LIST_LIMIT));
      input.operator_metrics.AddExtraInfo(
        "Filename(s)",
        absl::StrCat(
          absl::StrJoin(file_paths.begin(), file_paths.begin() + shown, ", ",
                        [](std::string* out, const OpenFileInfo& file) {
                          out->append(file.path);
                        }),
          files_loaded > FILE_NAME_LIST_LIMIT ? ", ..." : ""));
    }
  }

 private:
  static bool HasFilesToRead(MultiFileGlobalState& gstate,
                             std::unique_lock<absl::Mutex>& parallel_lock) {
    D_ASSERT(parallel_lock.owns_lock());
    return (gstate.file_index.load() < gstate.readers.size());
  }
};

}  // namespace

static std::unique_ptr<TableFunctionMultiFileWrapper> WrapAs(
  const std::shared_ptr<TableFunctionInfo>& info) {
  return std::make_unique<TableFunctionMultiFileWrapper>(
    downCast<const TableFunctionMultiFileInfo>(
      std::shared_ptr<const TableFunctionInfo>(info)));
}

static std::unique_ptr<TableFunctionMultiFileWrapper> Wrap(
  TableFunction function, TableFunctionMultiFileSettings settings) {
  return std::make_unique<TableFunctionMultiFileWrapper>(
    std::make_shared<const TableFunctionMultiFileInfo>(std::move(function),
                                                       std::move(settings)));
}

std::unique_ptr<FunctionData> TableFunctionMultiFileWrapper::MultiFileBindWith(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names,
  TableFunction single_file_function, TableFunctionMultiFileSettings settings) {
  return MultiFileFunction::MultiFileBindInterface(
    context, input, return_types, names,
    Wrap(std::move(single_file_function), std::move(settings)));
}

std::unique_ptr<FunctionData> TableFunctionMultiFileWrapper::MultiFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  if (!input.table_function.function_info) {
    // the wrapped function is reached through the function info, which a caller
    // binding the function itself has to pass along
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Multi-file table function ",
              SQLQuotedIdentifier::ToString(input.table_function.GetName()),
              " was bound without its function info"));
  }
  return MultiFileFunction::MultiFileBindInterface(
    context, input, return_types, names,
    WrapAs(input.table_function.function_info));
}

std::unique_ptr<FunctionData> TableFunctionMultiFileWrapper::MultiFileBindCopy(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types) {
  return MultiFileFunction::MultiFileBindCopyInterface(
    context, input, expected_names, expected_types,
    WrapAs(input.tf.function_info));
}

std::unique_ptr<FunctionData>
TableFunctionMultiFileWrapper::MultiFileBindCopyWith(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types, TableFunction single_file_function,
  TableFunctionMultiFileSettings settings) {
  return MultiFileFunction::MultiFileBindCopyInterface(
    context, input, expected_names, expected_types,
    Wrap(std::move(single_file_function), std::move(settings)));
}

std::unique_ptr<FunctionData>
TableFunctionMultiFileWrapper::MultiFileBindCopyRules(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types,
  std::shared_ptr<const CopyFromRules> rules) {
  auto interface = WrapAs(input.tf.function_info);
  interface->copy_rules = std::move(rules);
  auto parsed = input.info.Copy();
  parsed->options.clear();
  CopyFromFunctionBindInput parsed_input{*parsed, input.tf, input.relation,
                                         input.binder};
  return MultiFileFunction::MultiFileBindCopyInterface(
    context, parsed_input, expected_names, expected_types,
    std::move(interface));
}

static void ScanGetMetrics(TableFunctionGetMetricsInput& input) {
  MultiFileFunction::MultiFileGetMetrics(input);
  if (!input.global_state) {
    return;
  }
  auto& gstate = downCast<MultiFileGlobalState>(*input.global_state);
  if (gstate.global_state) {
    TableFunctionMultiFileWrapper::CollectMetrics(input.context, gstate,
                                                  input.operator_metrics);
  }
}

class ScannedFilePartition final : public PartitionRowGroup {
 public:
  ScannedFilePartition(const MultiFileBindData& bind_data_p,
                       std::shared_ptr<PartitionRowGroup> file_p)
    : bind_data(bind_data_p), file(std::move(file_p)) {}

  optionally_owned_ptr<const BaseStatistics> GetColumnStatistics(
    const StorageIndex& storage_index) final {
    if (bind_data.IsHivePartitioningColumn(storage_index.GetPrimaryIndex())) {
      return {};
    }
    return file->GetColumnStatistics(storage_index);
  }

  bool MinMaxIsExact(const StorageIndex& storage_index) final {
    return !bind_data.IsHivePartitioningColumn(
             storage_index.GetPrimaryIndex()) &&
           file->MinMaxIsExact(storage_index);
  }

 private:
  const MultiFileBindData& bind_data;
  const std::shared_ptr<PartitionRowGroup> file;
};

std::vector<PartitionStatistics>
TableFunctionMultiFileWrapper::GetPartitionStats(
  ClientContext& context, GetPartitionStatsInput& input) {
  std::vector<PartitionStatistics> result;
  auto& bind_data = downCast<MultiFileBindData>(*input.bind_data);
  if (bind_data.file_list->GetExpandResult() != FileExpandResult::SINGLE_FILE ||
      !bind_data.initial_reader) {
    return result;
  }
  auto& reader = downCast<TableFunctionFileReader>(*bind_data.initial_reader);
  auto& function = reader.GetFunction();
  if (!function.get_partition_stats || !reader.bind_data) {
    return result;
  }
  BoundTableFunction bound_function(function);
  GetPartitionStatsInput file_input(bound_function, reader.bind_data.get());
  result = function.get_partition_stats(context, file_input);
  if (bind_data.reader_bind.hive_partitioning_indexes.empty()) {
    return result;
  }
  for (auto& partition : result) {
    if (partition.partition_row_group) {
      partition.partition_row_group = std::make_shared<ScannedFilePartition>(
        bind_data, std::move(partition.partition_row_group));
    }
  }
  return result;
}

static std::vector<column_t> TableFunctionMultiFileGetRowIdColumns(
  ClientContext&, optional_ptr<FunctionData>) {
  return {MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX,
          MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER};
}

static void TableFunctionMultiFileSetScanOrder(
  ClientContext&, std::unique_ptr<RowGroupOrderOptions> order_options,
  optional_ptr<FunctionData> bind_data) {
  downCast<MultiFileBindData>(*bind_data).scan_order =
    std::shared_ptr<RowGroupOrderOptions>(std::move(order_options));
}

static void TableFunctionMultiFileSetPartitionsToScan(
  std::vector<idx_t> partition_indices, optional_ptr<FunctionData> bind_data) {
  downCast<MultiFileBindData>(*bind_data).partitions_to_scan =
    std::make_shared<std::vector<idx_t>>(std::move(partition_indices));
}

TableFunction TableFunctionMultiFileWrapper::CreateFunction(
  TableFunction single_file_function, Identifier name,
  TableFunctionMultiFileSettings settings, table_function_bind_t bind) {
  auto& wrapped_signature = single_file_function.GetSignature();
  if (wrapped_signature.GetPositionalParameterCount() != 1 ||
      wrapped_signature.GetParameter(0).GetType() != LogicalType::VARCHAR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Only table functions taking a single VARCHAR file path can be "
              "wrapped in a multi file function, ",
              SQLQuotedIdentifier::ToString(single_file_function.name),
              " does not"));
  }
  if (settings.reader_type.empty()) {
    settings.reader_type = name.GetIdentifierName();
  }
  MultiFileFunction result(std::move(name), bind ? bind : MultiFileBind,
                           settings.parameters);
  // forward the options and the pushdown capabilities of the wrapped function
  auto& signature = result.GetSignature();
  auto wrapped_options = single_file_function.GetSignature().GetTypedKwargs();
  if (wrapped_options) {
    signature.ExtendTypedKwargs(
      [&](TypedKwargs& options) { options = options.Merge(*wrapped_options); });
  }
  result.projection_pushdown = single_file_function.projection_pushdown;
  result.filter_pushdown = single_file_function.filter_pushdown;
  result.filter_prune = single_file_function.filter_prune;
  result.supports_pushdown_type = single_file_function.supports_pushdown_type;
  result.pushdown_expression = single_file_function.pushdown_expression;
  result.late_materialization = single_file_function.late_materialization;
  if (single_file_function.get_partition_stats) {
    // the row groups of the scan are those of its files
    result.get_partition_stats = GetPartitionStats;
  }
  if (single_file_function.get_metrics) {
    // the metrics of the scan include those the wrapped function keeps per file
    result.get_metrics = ScanGetMetrics;
  }
  if (single_file_function.statistics) {
    // the statistics of the scan are those of its files, combined
    result.statistics_extended = MultiFileFunction::MultiFileScanStatsExtended;
  }
  if (settings.lookup) {
    result.get_row_id_columns = TableFunctionMultiFileGetRowIdColumns;
  }
  if (settings.scans_partitions && single_file_function.get_partition_stats) {
    // the scan reads the partitions of its files in a planned order, or only
    // some of them - see PlanPartitions
    result.set_scan_order = TableFunctionMultiFileSetScanOrder;
    result.set_partitions_to_scan = TableFunctionMultiFileSetPartitionsToScan;
  }
  // NOTE: callbacks that take bind data are NOT forwarded - through the wrapper
  // they are handed the bind data of the multi-file scan, not the bind data the
  // wrapped function produced for a file. A format that wants one sets it on
  // the function this returns
  if (!bind) {
    // the bind below reads the wrapped function from here - a function that
    // brought its own bind does not need this, and leaves the slot to whoever
    // binds it
    result.function_info = std::make_shared<TableFunctionMultiFileInfo>(
      std::move(single_file_function), std::move(settings));
  }
  return std::move(result);
}

TableFunctionSet TableFunctionMultiFileWrapper::CreateFunctionSet(
  TableFunction single_file_function, Identifier name,
  TableFunctionMultiFileSettings settings, table_function_bind_t bind) {
  return MultiFileReader::CreateFunctionSet(
    CreateFunction(std::move(single_file_function), std::move(name),
                   std::move(settings), bind));
}

}  // namespace duckdb

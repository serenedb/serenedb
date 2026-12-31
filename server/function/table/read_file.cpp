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

#include <optional>

#include "iresearch/io/cache/caching_mode.hpp"
#include "iresearch/io/cache/read_ahead.hpp"
#include "iresearch/io/files/concurrent_read.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/async_task.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/rows/input.hpp"
#include "server/function/set.hpp"
#include "server/function/table/range.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/operator/get.hpp"

namespace duckdb {
namespace {

constexpr idx_t MAX_CONTENT_BYTES = std::numeric_limits<uint32_t>::max();
constexpr idx_t KEPT_BUFFER_BYTES = idx_t(1) << 20;

enum class FileColumn : uint8_t {
  FILENAME,
  CONTENT,
  SIZE,
  LAST_MODIFIED,
  FILE_ROW_NUMBER,
  NONE,
};

enum class FilterStage : uint8_t {
  NAME,
  METADATA,
  CONTENT,
};

constexpr FilterStage StageOf(FileColumn column) {
  switch (column) {
    case FileColumn::CONTENT:
      return FilterStage::CONTENT;
    case FileColumn::SIZE:
    case FileColumn::LAST_MODIFIED:
      return FilterStage::METADATA;
    case FileColumn::FILENAME:
    case FileColumn::FILE_ROW_NUMBER:
    case FileColumn::NONE:
      return FilterStage::NAME;
  }
}

struct ReadFileBindData final : public TableFunctionData {
  ReadFileBindData(OpenFileInfo file_p, LogicalType content_type_p,
                   bool listed_p)
    : file(std::move(file_p)),
      content_type(std::move(content_type_p)),
      remote(FileSystem::IsRemoteFile(file.path)),
      listed(listed_p) {}

  const OpenFileInfo file;
  const LogicalType content_type;
  const bool remote;
  const bool listed;
};

struct OpenedFile {
  std::unique_ptr<FileHandle> handle;
  std::optional<FileMetadata> metadata;
  AllocatedData content;
  bool opened = false;
  bool skipped = false;
};

class FilterStates {
 public:
  TableFilterState& Get(ClientContext& context, idx_t position,
                        const TableFilter& filter) {
    if (states.size() <= position) {
      states.resize(position + 1);
    }
    auto& [known, state] = states[position];
    if (known != &filter) {
      known = &filter;
      state = ExpressionFilterState::Initialize(context, filter);
    }
    return *state;
  }

 private:
  std::vector<std::pair<const TableFilter*, std::unique_ptr<TableFilterState>>>
    states;
};

struct ReadFileGlobalState final : public GlobalTableFunctionState {
  ReadFileGlobalState(const OpenFileInfo& file_p,
                      const LogicalType& content_type_p, bool listed_p)
    : file(file_p),
      content_type(content_type_p),
      remote(FileSystem::IsRemoteFile(file.path)),
      listed(listed_p) {}

  const OpenFileInfo& file;
  const LogicalType& content_type;
  std::vector<FileColumn> columns;
  optional_ptr<const TableFilterSet> filters;
  OpenedFile opened;
  std::atomic<bool> claimed{false};
  std::atomic<bool> done{false};
  bool remote;
  bool listed;
  bool reads_content = false;
  bool reads_metadata = false;
};

struct ReadFileLocalState final : public LocalTableFunctionState {
  AllocatedData content;
  FilterStates filters;
};

void CheckContentSize(const std::string& path, idx_t size) {
  if (size > MAX_CONTENT_BYTES) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("File '", path, "' size (",
              StringUtil::BytesToHumanReadableString(size),
              ") exceeds maximum allowed file (",
              StringUtil::BytesToHumanReadableString(MAX_CONTENT_BYTES), ")"));
  }
}

template<typename WRITE>
void NullUnless(Vector& target, bool bad_value_is_null, WRITE&& write) {
  try {
    write();
  } catch (const irs::FeatureNotSupported&) {
    FlatVector::SetNull(target, 0, true);
  } catch (const irs::DataException&) {
    if (!bad_value_is_null) {
      throw;
    }
    FlatVector::SetNull(target, 0, true);
  }
}

void WriteColumn(const ReadFileGlobalState& state, OpenedFile& opened,
                 FileColumn column, Vector& target) {
  switch (column) {
    case FileColumn::FILENAME:
      FlatVector::GetDataMutable<string_t>(target)[0] =
        StringVector::AddString(target, state.file.path);
      return;
    case FileColumn::SIZE:
      NullUnless(target, false, [&] {
        FlatVector::GetDataMutable<int64_t>(target)[0] =
          opened.metadata ? opened.metadata->file_size
                          : NumericCast<int64_t>(opened.handle->GetFileSize());
      });
      return;
    case FileColumn::LAST_MODIFIED:
      NullUnless(target, true, [&] {
        const auto modified =
          opened.metadata
            ? opened.metadata->last_modification_time
            : opened.handle->file_system.GetLastModifiedTime(*opened.handle);
        FlatVector::GetDataMutable<timestamp_tz_t>(target)[0] =
          timestamp_tz_t(modified);
      });
      return;
    case FileColumn::FILE_ROW_NUMBER:
      FlatVector::GetDataMutable<int64_t>(target)[0] = 0;
      return;
    case FileColumn::CONTENT:
    case FileColumn::NONE:
      return;
  }
}

LogicalType ColumnType(const ReadFileGlobalState& state, FileColumn column) {
  switch (column) {
    case FileColumn::FILENAME:
      return LogicalType::VARCHAR;
    case FileColumn::CONTENT:
      return state.content_type;
    case FileColumn::LAST_MODIFIED:
      return LogicalType::TIMESTAMP_TZ;
    case FileColumn::SIZE:
    case FileColumn::FILE_ROW_NUMBER:
    case FileColumn::NONE:
      return LogicalType::BIGINT;
  }
}

bool Passes(TableFilterState& filter, Vector& value) {
  SelectionVector selection;
  idx_t approved = 1;
  filter.executor->FilterSelection(selection, value, 1, approved);
  return approved == 1;
}

bool PassesStage(ClientContext& context, const ReadFileGlobalState& state,
                 OpenedFile& opened, FilterStage stage, FilterStates& filters,
                 optional_ptr<DataChunk> output = nullptr) {
  if (!state.filters) {
    return true;
  }
  idx_t position = 0;
  for (auto& entry : *state.filters) {
    const auto index = entry.GetIndex().GetIndex();
    const auto column = state.columns[index];
    if (StageOf(column) != stage) {
      position++;
      continue;
    }
    auto& filter = filters.Get(context, position++, entry.Filter());
    if (output) {
      if (!Passes(filter, output->data[index])) {
        return false;
      }
      continue;
    }
    Vector value(ColumnType(state, column), idx_t(1));
    WriteColumn(state, opened, column, value);
    if (!Passes(filter, value)) {
      return false;
    }
  }
  return true;
}

std::optional<FileMetadata> ListedMetadata(const OpenFileInfo& file) {
  if (!file.extended_info || !file.extended_info->file_size.IsValid() ||
      !file.extended_info->last_modified) {
    return std::nullopt;
  }
  FileMetadata metadata;
  metadata.file_size =
    NumericCast<int64_t>(file.extended_info->file_size.GetIndex());
  metadata.last_modification_time = *file.extended_info->last_modified;
  return metadata;
}

bool OpenHandle(ClientContext& context, const ReadFileGlobalState& state,
                OpenedFile& opened) {
  auto& fs = FileSystem::GetFileSystem(context);
  if (!state.reads_content && state.reads_metadata) {
    opened.metadata = ListedMetadata(state.file);
    if (opened.metadata) {
      return true;
    }
  }
  if (state.reads_content || !state.listed ||
      (state.reads_metadata && state.remote)) {
    auto flags = FileFlags::FILE_FLAGS_READ;
    if (state.remote) {
      flags |= FileFlags::FILE_FLAGS_DIRECT_IO;
      flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
    }
    if (state.reads_content) {
      flags.SetCompression(FileCompressionType::AUTO_DETECT);
    }
    opened.handle = fs.OpenFile(state.file, flags);
    return true;
  }
  if (state.reads_metadata) {
    opened.metadata = fs.GetStatsIfExists(state.file);
    return opened.metadata.has_value();
  }
  if (!state.remote || (state.file.extended_info &&
                        state.file.extended_info->file_size.IsValid())) {
    return true;
  }
  return fs.FileExists(state.file.path);
}

bool Open(ClientContext& context, const ReadFileGlobalState& state,
          OpenedFile& opened, FilterStates& filters) {
  if (!opened.opened) {
    opened.opened = true;
    opened.skipped =
      !PassesStage(context, state, opened, FilterStage::NAME, filters) ||
      !OpenHandle(context, state, opened) ||
      !PassesStage(context, state, opened, FilterStage::METADATA, filters);
    if (opened.skipped) {
      opened.handle.reset();
    }
  }
  return !opened.skipped;
}

string_t ReadContent(ClientContext& context, const ReadFileGlobalState& state,
                     OpenedFile& opened, AllocatedData& buffer) {
  const auto& path = state.file.path;
  idx_t size = opened.content.GetSize();
  auto data = opened.content.get();
  if (!data) {
    const idx_t expected = opened.handle->GetFileSize();
    CheckContentSize(path, expected);
    if (buffer.GetSize() / 2 > std::max(expected, KEPT_BUFFER_BYTES)) {
      buffer.Reset();
    }
    size = ReadFileToEnd(context, *opened.handle, path,
                         BufferAllocator::Get(context), buffer, expected, 0,
                         MAX_CONTENT_BYTES);
    CheckContentSize(path, size);
    data = buffer.get();
  }
  const string_t content(const_char_ptr_cast(data),
                         NumericCast<uint32_t>(size));
  if (state.content_type.id() == LogicalTypeId::VARCHAR &&
      !irs::utf8_utils::IsValid(content.GetData(), content.GetSize())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                    ERR_MSG("read_text: could not read content of file '", path,
                            "' as valid UTF-8 encoded text. You may want to "
                            "use read_blob instead."));
  }
  return content;
}

bool EmitRow(ClientContext& context, const ReadFileGlobalState& state,
             OpenedFile& opened, FilterStates& filters, AllocatedData& buffer,
             DataChunk& output) {
  if (!Open(context, state, opened, filters)) {
    return false;
  }
  for (idx_t i = 0; i < state.columns.size(); i++) {
    const auto column = state.columns[i];
    auto& target = output.data[i];
    if (column != FileColumn::CONTENT) {
      WriteColumn(state, opened, column, target);
      continue;
    }
    NullUnless(target, false, [&] {
      FlatVector::GetDataMutable<string_t>(target)[0] =
        ReadContent(context, state, opened, buffer);
      if (opened.content.IsSet()) {
        StringVector::AddAuxiliaryData(
          target, std::make_unique<OwnedDataHolder<AllocatedData>>(
                    std::move(opened.content)));
      }
    });
  }
  opened.handle.reset();
  if (!PassesStage(context, state, opened, FilterStage::CONTENT, filters,
                   output)) {
    output.Reset();
    return false;
  }
  output.SetChildCardinality(1);
  return true;
}

template<LogicalTypeId CONTENT>
std::unique_ptr<FunctionData> ReadFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  const std::pair<const char*, LogicalTypeId> schema[] = {
    {"filename", LogicalTypeId::VARCHAR},
    {"content", CONTENT},
    {"size", LogicalTypeId::BIGINT},
    {"last_modified", LogicalTypeId::TIMESTAMP_TZ}};
  names.reserve(std::size(schema));
  return_types.reserve(std::size(schema));
  for (const auto& [name, type] : schema) {
    names.emplace_back(name);
    return_types.emplace_back(type);
  }
  return std::make_unique<ReadFileBindData>(
    TableFunctionFileBindInput::GetFile(context, input), LogicalType(CONTENT),
    static_cast<bool>(TableFunctionFileBindInput::Get(input).file));
}

std::unique_ptr<GlobalTableFunctionState> ReadFileInitGlobal(
  ClientContext&, TableFunctionInitInput& input) {
  auto& bind = downCast<ReadFileBindData>(*input.bind_data);
  auto& file_input = TableFunctionFileInitInput::Get(input);
  auto result = std::make_unique<ReadFileGlobalState>(
    file_input.file ? *file_input.file : bind.file, bind.content_type,
    file_input.file || bind.listed);
  result->columns.reserve(input.column_ids.size());
  for (const auto column_id : input.column_ids) {
    const auto virtual_column = file_input.VirtualColumn(column_id);
    if (virtual_column != DConstants::INVALID_INDEX) {
      result->columns.push_back(
        virtual_column == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER
          ? FileColumn::FILE_ROW_NUMBER
          : FileColumn::NONE);
      continue;
    }
    const auto column = static_cast<FileColumn>(column_id);
    result->columns.push_back(column);
    result->reads_content =
      result->reads_content || column == FileColumn::CONTENT;
    result->reads_metadata =
      result->reads_metadata || StageOf(column) == FilterStage::METADATA;
  }
  result->filters = input.filters.get();
  return std::move(result);
}

std::unique_ptr<LocalTableFunctionState> ReadFileInitLocal(
  ExecutionContext&, TableFunctionInitInput&, GlobalTableFunctionState*) {
  return std::make_unique<ReadFileLocalState>();
}

void ReadFileReopen(ClientContext&, TableFunctionInput& input) {
  auto& state = downCast<ReadFileGlobalState>(*input.global_state);
  state.remote = FileSystem::IsRemoteFile(state.file.path);
  state.opened = OpenedFile();
  state.claimed.store(false, std::memory_order_relaxed);
  state.done.store(false, std::memory_order_relaxed);
}

bool ReadFileClaim(ClientContext&, TableFunctionInput& input) {
  return !downCast<ReadFileGlobalState>(*input.global_state)
            .claimed.exchange(true, std::memory_order_relaxed);
}

bool ReadFileReadsAhead(optional_ptr<const FunctionData> bind_data) {
  return bind_data && downCast<ReadFileBindData>(*bind_data).remote;
}

bool OpenAhead(ClientContext& context, ReadFileGlobalState& state) {
  FilterStates filters;
  return Open(context, state, state.opened, filters);
}

void ReadFilePrepareReadAhead(ClientContext& context,
                              TableFunctionInput& input) {
  OpenAhead(context, downCast<ReadFileGlobalState>(*input.global_state));
}

idx_t ReadFileHeldBytes(ClientContext& context, TableFunctionInput& input) {
  auto& state = downCast<ReadFileGlobalState>(*input.global_state);
  return OpenAhead(context, state) && state.reads_content
           ? state.opened.handle->GetFileSize()
           : 0;
}

AsyncResult ReadFileScheduleIO(ClientContext& context,
                               TableFunctionInput& input) {
  auto& state = downCast<ReadFileGlobalState>(*input.global_state);
  if (!state.remote || !OpenAhead(context, state) || !state.reads_content ||
      !state.opened.handle->CanSeek()) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  auto& opened = state.opened;
  const idx_t size = opened.handle->GetFileSize();
  CheckContentSize(state.file.path, size);
  if (size == 0) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  opened.content = BufferAllocator::Get(context).Allocate(size);
  std::vector<std::unique_ptr<AsyncTask>> reads;
  reads.reserve((size + ReadAhead::CHUNK_BYTES - 1) / ReadAhead::CHUNK_BYTES);
  for (idx_t offset = 0; offset < size; offset += ReadAhead::CHUNK_BYTES) {
    const FileRead read{opened.content.get() + offset,
                        std::min(ReadAhead::CHUNK_BYTES, size - offset),
                        offset};
    reads.push_back(std::make_unique<CallbackAsyncTask>(
      [&handle = *opened.handle, read, query = QueryContext(context)] {
        ReadFileAt(handle, read, query);
      },
      read.size));
  }
  return AsyncResult::FromTasks(std::move(reads),
                                TaskScheduler::QueryAsyncPool(context));
}

void ReadFileScan(ClientContext& context, TableFunctionInput& input,
                  DataChunk& output) {
  auto& state = downCast<ReadFileGlobalState>(*input.global_state);
  if (state.done.load(std::memory_order_relaxed)) {
    return;
  }
  auto& local = downCast<ReadFileLocalState>(*input.local_state);
  EmitRow(context, state, state.opened, local.filters, local.content, output);
  state.done.store(true, std::memory_order_relaxed);
}

void ReadFileLookup(ClientContext& context, TableFunctionInput& input,
                    DataChunk& output) {
  const auto row = absl::c_find(input.pk_lookups, 0);
  if (row == input.pk_lookups.end()) {
    return;
  }
  auto& state = downCast<ReadFileGlobalState>(*input.global_state);
  OpenedFile opened;
  AllocatedData content;
  if (!EmitRow(context, state, opened,
               downCast<ReadFileLocalState>(*input.local_state).filters,
               content, output)) {
    return;
  }
  input.pk_survivors[0] = NumericCast<idx_t>(row - input.pk_lookups.begin());
  if (!content.IsSet()) {
    return;
  }
  for (idx_t i = 0; i < state.columns.size(); i++) {
    if (state.columns[i] == FileColumn::CONTENT) {
      StringVector::AddAuxiliaryData(
        output.data[i],
        std::make_unique<OwnedDataHolder<AllocatedData>>(std::move(content)));
      return;
    }
  }
}

bool ReadFilePushdownExpression(ClientContext&, const LogicalGet& get,
                                Expression& expr) {
  if (expr.IsVolatile() || expr.CanThrow()) {
    return false;
  }
  return ExpressionIterator::AllExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& ref) {
      const auto column = get.GetColumnIndex(ref.Binding()).GetPrimaryIndex();
      return column <= static_cast<idx_t>(FileColumn::LAST_MODIFIED) &&
             column != static_cast<idx_t>(FileColumn::CONTENT);
    });
}

std::unique_ptr<NodeStatistics> ReadFileCardinality(ClientContext&,
                                                    const FunctionData*) {
  return std::make_unique<NodeStatistics>(1, 1);
}

double ReadFileProgress(ClientContext&, const FunctionData*,
                        const GlobalTableFunctionState* state) {
  return state && downCast<ReadFileGlobalState>(*state).done.load(
                    std::memory_order_relaxed)
           ? 100.0
           : 0.0;
}

template<LogicalTypeId CONTENT>
TableFunction SingleFileFunction(Identifier name) {
  TableFunction function(
    std::move(name),
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ReadFileScan, ReadFileBind<CONTENT>, ReadFileInitGlobal, ReadFileInitLocal);
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("file_compression", LogicalType::VARCHAR);
  });
  function.cardinality = ReadFileCardinality;
  function.table_scan_progress = ReadFileProgress;
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.pushdown_expression = ReadFilePushdownExpression;
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  return function;
}

template<LogicalTypeId CONTENT>
void RegisterReadFile(BuiltinFunctions& set, const char* name,
                      const char* single_file_name) {
  TableFunctionMultiFileSettings settings;
  settings.glob_input = FileGlobOptions::ALLOW_EMPTY;
  settings.parameters = MultiFileReader::MultiFileParameters::ALLOW_EMPTY_ONLY;
  settings.claim_batch = ReadFileClaim;
  settings.supports_read_ahead = ReadFileReadsAhead;
  settings.prepare_read_ahead = ReadFilePrepareReadAhead;
  settings.schedule_io = ReadFileScheduleIO;
  settings.lookup = ReadFileLookup;
  settings.row_id_names = {"file_index", "file_row_number"};
  settings.reuses_local_state = true;
  settings.read_ahead_job_bytes = idx_t(1) << 20;
  settings.lookup_is_io = true;
  settings.whole_file_column = static_cast<idx_t>(FileColumn::CONTENT);
  settings.held_bytes = ReadFileHeldBytes;
  settings.reopen = ReadFileReopen;
  set.AddFunction(TableFunctionMultiFileWrapper::CreateFunctionSet(
    SingleFileFunction<CONTENT>(single_file_name), name, std::move(settings)));
  set.AddFunction(SingleFileFunction<CONTENT>(single_file_name));
}

}  // namespace

void ReadBlobFunction::RegisterFunction(BuiltinFunctions& set) {
  RegisterReadFile<LogicalTypeId::BLOB>(set, "read_blob",
                                        "read_single_blob_file");
}

void ReadTextFunction::RegisterFunction(BuiltinFunctions& set) {
  RegisterReadFile<LogicalTypeId::VARCHAR>(set, "read_text",
                                           "read_single_text_file");
}

}  // namespace duckdb

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/formats/column/filter_selection.hpp"
#include "iresearch/formats/row_input.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/table/range.hpp"
#include "iresearch/parallel/callback_async_task.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/table_filter_state.hpp"
#include "iresearch/storage/caching_mode.hpp"
#include "utf8proc_wrapper.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>

namespace duckdb {

namespace {

constexpr idx_t MAX_CONTENT_BYTES = NumericLimits<uint32_t>::Maximum();
constexpr idx_t KEPT_BUFFER_BYTES = idx_t(1) << 20;

enum class FileColumn : uint8_t { FILENAME, CONTENT, SIZE, LAST_MODIFIED, FILE_ROW_NUMBER, NONE };

enum class FilterStage : uint8_t { NAME, METADATA, CONTENT };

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
	ReadFileBindData(OpenFileInfo file_p, LogicalType content_type_p)
	    : file(std::move(file_p)), content_type(std::move(content_type_p)),
	      remote(FileSystem::IsRemoteFile(file.path)) {
	}

	const OpenFileInfo file;
	const LogicalType content_type;
	const bool remote;
};

struct OpenedFile {
	std::unique_ptr<FileHandle> handle;
	std::optional<FileMetadata> metadata;
	AllocatedData content;
	bool opened = false;
	bool skipped = false;
};

struct ReadFileGlobalState final : public GlobalTableFunctionState {
	std::vector<FileColumn> columns;
	optional_ptr<const TableFilterSet> filters;
	bool reads_content = false;
	bool reads_metadata = false;
	OpenedFile file;
	std::atomic<bool> claimed {false};
	std::atomic<bool> done {false};
};

struct ReadFileLocalState final : public LocalTableFunctionState {
	AllocatedData content;
};

void CheckContentSize(const std::string &path, idx_t size) {
	if (size > MAX_CONTENT_BYTES) {
		throw InvalidInputException(absl::StrCat(
		    "File '", path, "' size (", StringUtil::BytesToHumanReadableString(size),
		    ") exceeds maximum allowed file (", StringUtil::BytesToHumanReadableString(MAX_CONTENT_BYTES), ")"));
	}
}

template <class WRITE>
void NullUnless(Vector &target, ExceptionType null_on, WRITE &&write) {
	try {
		write();
	} catch (std::exception &ex) {
		const auto type = ErrorData(ex).Type();
		if (type != null_on && type != ExceptionType::NOT_IMPLEMENTED) {
			throw;
		}
		FlatVector::SetNull(target, 0, true);
	}
}

void WriteColumn(const ReadFileBindData &bind, OpenedFile &file, FileColumn column, Vector &target) {
	switch (column) {
	case FileColumn::FILENAME:
		FlatVector::GetDataMutable<string_t>(target)[0] = StringVector::AddString(target, bind.file.path);
		return;
	case FileColumn::SIZE:
		NullUnless(target, ExceptionType::NOT_IMPLEMENTED, [&]() {
			FlatVector::GetDataMutable<int64_t>(target)[0] =
			    file.metadata ? file.metadata->file_size : NumericCast<int64_t>(file.handle->GetFileSize());
		});
		return;
	case FileColumn::LAST_MODIFIED:
		NullUnless(target, ExceptionType::CONVERSION, [&]() {
			const auto modified = file.metadata ? file.metadata->last_modification_time
			                                    : file.handle->file_system.GetLastModifiedTime(*file.handle);
			FlatVector::GetDataMutable<timestamp_tz_t>(target)[0] = timestamp_tz_t(modified);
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

LogicalType ColumnType(const ReadFileBindData &bind, FileColumn column) {
	switch (column) {
	case FileColumn::FILENAME:
		return LogicalType::VARCHAR;
	case FileColumn::CONTENT:
		return bind.content_type;
	case FileColumn::LAST_MODIFIED:
		return LogicalType::TIMESTAMP_TZ;
	case FileColumn::SIZE:
	case FileColumn::FILE_ROW_NUMBER:
	case FileColumn::NONE:
		return LogicalType::BIGINT;
	}
}

bool Passes(ClientContext &context, const TableFilter &filter, Vector &value) {
	const auto state = TableFilterState::Initialize(context, filter);
	SelectionVector selection;
	idx_t approved = 1;
	irs::FilterSelection(selection, value, *state, 1, approved);
	return approved == 1;
}

bool PassesStage(ClientContext &context, const ReadFileBindData &bind, const ReadFileGlobalState &state,
                 OpenedFile &file, FilterStage stage) {
	if (!state.filters) {
		return true;
	}
	for (auto &entry : *state.filters) {
		const auto column = state.columns[entry.GetIndex().GetIndex()];
		if (StageOf(column) != stage) {
			continue;
		}
		Vector value(ColumnType(bind, column), idx_t(1));
		WriteColumn(bind, file, column, value);
		if (!Passes(context, entry.Filter(), value)) {
			return false;
		}
	}
	return true;
}

bool OpenHandle(ClientContext &context, const ReadFileBindData &bind, const ReadFileGlobalState &state,
                OpenedFile &file) {
	auto &fs = FileSystem::GetFileSystem(context);
	if (state.reads_content || (state.reads_metadata && bind.remote)) {
		auto flags = FileFlags::FILE_FLAGS_READ;
		if (bind.remote) {
			flags |= FileFlags::FILE_FLAGS_DIRECT_IO;
		}
		flags.SetCachingMode(CachingMode::CACHE_REMOTE_ONLY);
		file.handle = fs.OpenFile(bind.file, flags);
		return true;
	}
	if (state.reads_metadata) {
		file.metadata = fs.GetStatsIfExists(bind.file);
		return file.metadata.has_value();
	}
	if (!bind.remote || (bind.file.extended_info && bind.file.extended_info->options.contains("file_size"))) {
		return true;
	}
	return fs.FileExists(bind.file.path);
}

bool Open(ClientContext &context, const ReadFileBindData &bind, const ReadFileGlobalState &state, OpenedFile &file) {
	if (!file.opened) {
		file.opened = true;
		file.skipped = !PassesStage(context, bind, state, file, FilterStage::NAME) ||
		               !OpenHandle(context, bind, state, file) ||
		               !PassesStage(context, bind, state, file, FilterStage::METADATA);
		if (file.skipped) {
			file.handle.reset();
		}
	}
	return !file.skipped;
}

string_t ReadContent(ClientContext &context, const ReadFileBindData &bind, OpenedFile &file, AllocatedData &buffer) {
	const auto &path = bind.file.path;
	idx_t size = file.content.GetSize();
	auto data = file.content.get();
	if (!data) {
		const idx_t expected = file.handle->GetFileSize();
		CheckContentSize(path, expected);
		if (buffer.GetSize() / 2 > MaxValue(expected, KEPT_BUFFER_BYTES)) {
			buffer.Reset();
		}
		size = ReadFileToEnd(context, *file.handle, path, BufferAllocator::Get(context), buffer, 0, MAX_CONTENT_BYTES);
		CheckContentSize(path, size);
		data = buffer.get();
	}
	const string_t content(const_char_ptr_cast(data), NumericCast<uint32_t>(size));
	if (bind.content_type.id() == LogicalTypeId::VARCHAR && !Utf8Proc::IsValid(content.GetData(), content.GetSize())) {
		throw InvalidInputException("read_text: could not read content of file '%s' as valid UTF-8 encoded text. You "
		                            "may want to use read_blob instead.",
		                            path);
	}
	return content;
}

bool EmitRow(ClientContext &context, const ReadFileBindData &bind, const ReadFileGlobalState &state, OpenedFile &file,
             AllocatedData &buffer, DataChunk &output) {
	if (!Open(context, bind, state, file)) {
		return false;
	}
	for (idx_t i = 0; i < state.columns.size(); i++) {
		const auto column = state.columns[i];
		auto &target = output.data[i];
		if (column != FileColumn::CONTENT) {
			WriteColumn(bind, file, column, target);
			continue;
		}
		NullUnless(target, ExceptionType::NOT_IMPLEMENTED, [&]() {
			FlatVector::GetDataMutable<string_t>(target)[0] = ReadContent(context, bind, file, buffer);
			if (file.content.IsSet()) {
				StringVector::AddAuxiliaryData(target, std::make_unique<SharedDataHolder<AllocatedData>>(
				                                           std::make_shared<AllocatedData>(std::move(file.content))));
			}
		});
	}
	file.handle.reset();
	if (state.filters) {
		for (auto &entry : *state.filters) {
			const auto index = entry.GetIndex().GetIndex();
			if (state.columns[index] == FileColumn::CONTENT && !Passes(context, entry.Filter(), output.data[index])) {
				output.Reset();
				return false;
			}
		}
	}
	output.SetChildCardinality(1);
	return true;
}

template <LogicalTypeId CONTENT>
std::unique_ptr<FunctionData> ReadFileBind(ClientContext &context, TableFunctionBindInput &input,
                                           std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	const std::pair<const char *, LogicalTypeId> schema[] = {{"filename", LogicalTypeId::VARCHAR},
	                                                         {"content", CONTENT},
	                                                         {"size", LogicalTypeId::BIGINT},
	                                                         {"last_modified", LogicalTypeId::TIMESTAMP_TZ}};
	names.reserve(std::size(schema));
	return_types.reserve(std::size(schema));
	for (const auto &[name, type] : schema) {
		names.emplace_back(name);
		return_types.emplace_back(type);
	}
	return std::make_unique<ReadFileBindData>(TableFunctionFileBindInput::GetFile(context, input),
	                                          LogicalType(CONTENT));
}

std::unique_ptr<GlobalTableFunctionState> ReadFileInitGlobal(ClientContext &, TableFunctionInitInput &input) {
	auto &file_input = TableFunctionFileInitInput::Get(input);
	auto result = std::make_unique<ReadFileGlobalState>();
	result->columns.reserve(input.column_ids.size());
	for (const auto column_id : input.column_ids) {
		const auto virtual_column = file_input.VirtualColumn(column_id);
		if (virtual_column != DConstants::INVALID_INDEX) {
			result->columns.push_back(virtual_column == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER
			                              ? FileColumn::FILE_ROW_NUMBER
										  : FileColumn::NONE);
			continue;
		}
		const auto column = static_cast<FileColumn>(column_id);
		result->columns.push_back(column);
		result->reads_content = result->reads_content || column == FileColumn::CONTENT;
		result->reads_metadata = result->reads_metadata || StageOf(column) == FilterStage::METADATA;
	}
	result->filters = input.filters.get();
	return std::move(result);
}

std::unique_ptr<LocalTableFunctionState> ReadFileInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                           GlobalTableFunctionState *) {
	return std::make_unique<ReadFileLocalState>();
}

bool ReadFileClaim(ClientContext &, TableFunctionInput &input) {
	return !input.global_state->Cast<ReadFileGlobalState>().claimed.exchange(true, std::memory_order_relaxed);
}

bool ReadFileReadsAhead(optional_ptr<const FunctionData> bind_data) {
	return bind_data && bind_data->Cast<ReadFileBindData>().remote;
}

void ReadFilePrepareReadAhead(ClientContext &context, TableFunctionInput &input) {
	auto &state = input.global_state->Cast<ReadFileGlobalState>();
	Open(context, input.bind_data->Cast<ReadFileBindData>(), state, state.file);
}

idx_t ReadFileHeldBytes(ClientContext &context, TableFunctionInput &input) {
	auto &state = input.global_state->Cast<ReadFileGlobalState>();
	return Open(context, input.bind_data->Cast<ReadFileBindData>(), state, state.file) && state.reads_content
	           ? state.file.handle->GetFileSize()
			   : 0;
}

AsyncResult ReadFileScheduleIO(ClientContext &context, TableFunctionInput &input) {
	auto &bind = input.bind_data->Cast<ReadFileBindData>();
	auto &state = input.global_state->Cast<ReadFileGlobalState>();
	if (!bind.remote || !Open(context, bind, state, state.file) || !state.reads_content) {
		return SourceResultType::HAVE_MORE_OUTPUT;
	}
	auto &file = state.file;
	const idx_t size = file.handle->GetFileSize();
	CheckContentSize(bind.file.path, size);
	if (size == 0) {
		return SourceResultType::HAVE_MORE_OUTPUT;
	}
	file.content = BufferAllocator::Get(context).Allocate(size);
	std::vector<std::unique_ptr<AsyncTask>> reads;
	for (idx_t offset = 0; offset < size; offset += RemoteRowSource::CHUNK_BYTES) {
		const FileRead read {file.content.get() + offset, MinValue(RemoteRowSource::CHUNK_BYTES, size - offset),
		                     offset};
		reads.push_back(std::make_unique<CallbackAsyncTask>(
		    [&handle = *file.handle, read, query = QueryContext(context)]() { ReadFileAt(handle, read, query); },
		    read.size));
	}
	return AsyncResult::FromTasks(std::move(reads), TaskScheduler::QueryAsyncPool(context));
}

void ReadFileScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ReadFileGlobalState>();
	if (state.done.load(std::memory_order_relaxed)) {
		return;
	}
	EmitRow(context, input.bind_data->Cast<ReadFileBindData>(), state, state.file,
	        input.local_state->Cast<ReadFileLocalState>().content, output);
	state.done.store(true, std::memory_order_relaxed);
}

void ReadFileLookup(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	const auto row = absl::c_find(input.pk_lookups, 0);
	if (row == input.pk_lookups.end()) {
		return;
	}
	OpenedFile file;
	auto content = std::make_shared<AllocatedData>();
	auto &state = input.global_state->Cast<ReadFileGlobalState>();
	if (!EmitRow(context, input.bind_data->Cast<ReadFileBindData>(), state, file, *content, output)) {
		return;
	}
	input.pk_survivors[0] = NumericCast<idx_t>(row - input.pk_lookups.begin());
	for (idx_t i = 0; i < state.columns.size(); i++) {
		if (state.columns[i] == FileColumn::CONTENT) {
			StringVector::AddAuxiliaryData(output.data[i], std::make_unique<SharedDataHolder<AllocatedData>>(content));
		}
	}
}

bool ReadFilePushdownExpression(ClientContext &, const LogicalGet &get, Expression &expr) {
	if (expr.IsVolatile() || expr.CanThrow()) {
		return false;
	}
	bool cheap = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &ref) {
		const auto column = get.GetColumnIndex(ref.Binding()).GetPrimaryIndex();
		cheap = cheap && column <= static_cast<idx_t>(FileColumn::LAST_MODIFIED) &&
		        column != static_cast<idx_t>(FileColumn::CONTENT);
	});
	return cheap;
}

std::unique_ptr<NodeStatistics> ReadFileCardinality(ClientContext &, const FunctionData *) {
	return std::make_unique<NodeStatistics>(1, 1);
}

double ReadFileProgress(ClientContext &, const FunctionData *, const GlobalTableFunctionState *state) {
	return state && state->Cast<ReadFileGlobalState>().done.load(std::memory_order_relaxed) ? 100.0 : 0.0;
}

template <LogicalTypeId CONTENT>
TableFunction SingleFileFunction(Identifier name) {
	TableFunction function(std::move(name), FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                       ReadFileScan, ReadFileBind<CONTENT>, ReadFileInitGlobal, ReadFileInitLocal);
	function.cardinality = ReadFileCardinality;
	function.table_scan_progress = ReadFileProgress;
	function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
	function.pushdown_expression = ReadFilePushdownExpression;
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	return function;
}

template <LogicalTypeId CONTENT>
void RegisterReadFile(BuiltinFunctions &set, const char *name, const char *single_file_name) {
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
	set.AddFunction(TableFunctionMultiFileWrapper::CreateFunctionSet(SingleFileFunction<CONTENT>(single_file_name),
	                                                                 name, std::move(settings)));
	set.AddFunction(SingleFileFunction<CONTENT>(single_file_name));
}

} // namespace

void ReadBlobFunction::RegisterFunction(BuiltinFunctions &set) {
	RegisterReadFile<LogicalTypeId::BLOB>(set, "read_blob", "read_single_blob_file");
}

void ReadTextFunction::RegisterFunction(BuiltinFunctions &set) {
	RegisterReadFile<LogicalTypeId::VARCHAR>(set, "read_text", "read_single_text_file");
}

} // namespace duckdb

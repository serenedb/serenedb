#include "iresearch/arrow/file_scanner/arrow_file_scan.hpp"
#include "iresearch/formats/copy_options.hpp"

#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {
namespace ext_arrow {

namespace {

struct ReadArrowFileData final : public TableFunctionData {
	std::shared_ptr<ArrowFile> TakeFile() const {
		absl::MutexLock guard(file_lock);
		return std::move(file);
	}

	std::unique_ptr<FunctionData> Copy() const override {
		auto result = std::make_unique<ReadArrowFileData>();
		result->path = path;
		result->compression = compression;
		result->estimated_rows = estimated_rows;
		result->has_footer = has_footer;
		result->utf8_validation = utf8_validation;
		return std::move(result);
	}

	bool Equals(const FunctionData &other) const override {
		auto &data = other.Cast<ReadArrowFileData>();
		return path.path == data.path.path && utf8_validation == data.utf8_validation &&
		       compression == data.compression;
	}

	OpenFileInfo path;
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;
	idx_t estimated_rows = 0;
	bool has_footer = false;
	Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
	mutable absl::Mutex file_lock;
	mutable std::shared_ptr<ArrowFile> file;
};

struct ReadArrowFileGlobalState final : public GlobalTableFunctionState {
	explicit ReadArrowFileGlobalState(std::shared_ptr<ArrowFile> file_p) : file(std::move(file_p)) {
	}

	idx_t MaxThreads() const override {
		return file->ClaimCount();
	}

	std::shared_ptr<ArrowFile> file;
};

std::unique_ptr<FunctionData> ReadArrowFileBind(ClientContext &context, TableFunctionBindInput &input,
                                           std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto &file_input = TableFunctionFileBindInput::Get(input);
	auto result = std::make_unique<ReadArrowFileData>();
	result->path = TableFunctionFileBindInput::GetFile(context, input);
	auto compression = input.named_parameters.find("file_compression");
	if (compression != input.named_parameters.end()) {
		result->compression = ParseFileCompressionOption(compression->second);
	}
	auto utf8_validation = input.named_parameters.find("utf8_validation");
	if (utf8_validation != input.named_parameters.end() && !utf8_validation->second.IsNull()) {
		result->utf8_validation = ParseUtf8Validation(StringValue::Get(utf8_validation->second));
	}
	std::shared_ptr<ArrowFile> file;
	if (file_input.file_bind_data) {
		file = file_input.file_bind_data->Cast<ReadArrowFileData>().TakeFile();
	}
	if (!file) {
		file = std::make_shared<ArrowFile>(context, result->path, result->compression);
	}
	irs::containers::ReserveMore(names, file->GetNames().size());
	for (auto &name : file->GetNames()) {
		names.emplace_back(name);
	}
	return_types = file->GetTypes();
	result->estimated_rows = file->EstimatedRowCount();
	result->has_footer = file->HasFooter();
	result->file = std::move(file);
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> ReadArrowFileInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<ReadArrowFileData>();
	auto file = data.TakeFile();
	if (!file) {
		file = std::make_shared<ArrowFile>(context, data.path, data.compression);
	}
	file->utf8_validation = data.utf8_validation;
	file->InitializeScan(input);
	return std::make_unique<ReadArrowFileGlobalState>(std::move(file));
}

std::unique_ptr<LocalTableFunctionState> ReadArrowFileInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                           GlobalTableFunctionState *) {
	return std::make_unique<ArrowFileLocalState>();
}

ArrowFile &FileOf(TableFunctionInput &input) {
	return *input.global_state->Cast<ReadArrowFileGlobalState>().file;
}

bool ReadArrowFileClaim(ClientContext &, TableFunctionInput &input) {
	auto &state = input.local_state->Cast<ArrowFileLocalState>();
	state.claimed_externally = true;
	return FileOf(input).Claim(state);
}

AsyncResult ReadArrowFileScheduleIO(ClientContext &context, TableFunctionInput &input) {
	auto &file = FileOf(input);
	auto &lstate = input.local_state->Cast<ArrowFileLocalState>();
	if (!lstate.prepared) {
		file.PrepareScan(context, lstate);
	}
	return file.ScheduleIO(lstate);
}

void ReadArrowFileScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.local_state->Cast<ArrowFileLocalState>();
	auto &file = FileOf(input);
	if (!state.claimed_externally && !state.prepared && !file.Claim(state)) {
		return;
	}
	do {
		file.Scan(context, state, input.filter_order, output);
	} while (!output.size() && !state.claimed_externally && file.Claim(state));
}

void ReadArrowFileLookup(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	FileOf(input).Lookup(context, input.local_state->Cast<ArrowFileLocalState>(), input.filter_order, input.pk_lookups,
	                     input.pk_survivors, output);
}

} // namespace

TableFunction ReadArrowSingleFileFunction() {
	TableFunction function("read_single_arrow_file",
	                       FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR), ReadArrowFileScan,
	                       ReadArrowFileBind, ReadArrowFileInitGlobal, ReadArrowFileInitLocal);
	function.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("utf8_validation", LogicalType::VARCHAR).Add("file_compression", LogicalType::VARCHAR);
	});
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	function.filter_prune = true;
	function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
	function.table_scan_progress = [](ClientContext &, const FunctionData *, const GlobalTableFunctionState *state) {
		return state ? state->Cast<ReadArrowFileGlobalState>().file->Progress() : 0.0;
	};
	function.cardinality = [](ClientContext &, const FunctionData *bind_data) {
		const auto rows = bind_data->Cast<ReadArrowFileData>().estimated_rows;
		return rows == 0 ? std::make_unique<NodeStatistics>() : std::make_unique<NodeStatistics>(rows);
	};
	return function;
}

TableFunctionMultiFileSettings ReadArrowMultiFileSettings() {
	TableFunctionMultiFileSettings settings;
	settings.reader_type = "ARROW";
	settings.claim_batch = ReadArrowFileClaim;
	settings.schedule_io = ReadArrowFileScheduleIO;
	settings.supports_read_ahead = [](optional_ptr<const FunctionData>) {
		return true;
	};
	settings.lookup = ReadArrowFileLookup;
	settings.supports_lookup = [](optional_ptr<const FunctionData> bind_data) {
		return bind_data && bind_data->Cast<ReadArrowFileData>().has_footer;
	};
	settings.row_id_names = {"file_index", "file_row_number"};
	return settings;
}

} // namespace ext_arrow
} // namespace duckdb

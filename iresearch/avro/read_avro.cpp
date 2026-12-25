#include "iresearch/avro/read_avro.hpp"
#include "iresearch/formats/copy_options.hpp"

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/avro/avro_reader.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/common/file_system.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

namespace {

struct ReadSingleAvroFileData : public TableFunctionData {
	OpenFileInfo file;
	FileCompressionType compression = FileCompressionType::AUTO_DETECT;
	AvroSchema schema;
	bool seekable = false;
	idx_t file_size = 0;
	idx_t schema_columns = 0;
	Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;

	std::shared_ptr<AvroSource> TakeSource() const {
		absl::MutexLock guard(source_lock);
		return std::move(source);
	}

	void SetSource(std::shared_ptr<AvroSource> source_p) {
		absl::MutexLock guard(source_lock);
		source = std::move(source_p);
	}

private:
	mutable absl::Mutex source_lock;
	mutable std::shared_ptr<AvroSource> source;
};

struct ReadSingleAvroFileGlobalState : public GlobalTableFunctionState {
	idx_t MaxThreads() const override {
		return global->MaxThreads();
	}

	std::unique_ptr<AvroReaderGlobal> global;
};

struct ReadSingleAvroFileLocalState : public LocalTableFunctionState {
	explicit ReadSingleAvroFileLocalState(AvroReaderGlobal &global) : scan(global) {
	}

	AvroReader scan;
	bool claimed_externally = false;
};

std::unique_ptr<FunctionData> ReadSingleAvroFileBind(ClientContext &context, TableFunctionBindInput &input,
                                                std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto &file_input = TableFunctionFileBindInput::Get(input);
	auto result = std::make_unique<ReadSingleAvroFileData>();
	result->file = TableFunctionFileBindInput::GetFile(context, input);
	auto compression = input.named_parameters.find("file_compression");
	if (compression != input.named_parameters.end()) {
		result->compression = ParseFileCompressionOption(compression->second);
	}
	auto utf8_validation = input.named_parameters.find("utf8_validation");
	if (utf8_validation != input.named_parameters.end() && !utf8_validation->second.IsNull()) {
		result->utf8_validation = ParseUtf8Validation(StringValue::Get(utf8_validation->second));
	}
	std::shared_ptr<AvroSource> source;
	if (file_input.file_bind_data) {
		source = file_input.file_bind_data->Cast<ReadSingleAvroFileData>().TakeSource();
	}
	if (!source) {
		source = std::make_shared<AvroSource>(context, result->file, result->compression);
	}
	result->schema = ParseAvroSchema(source->header.schema);
	auto root = AvroType::TransformAvroType(result->schema.root_name, result->schema.type);
	std::vector<MultiFileColumnDefinition> columns;
	if (root.type.id() == LogicalTypeId::STRUCT) {
		columns = std::move(root.children);
	} else {
		columns.push_back(std::move(root));
	}
	irs::containers::ReserveMore(names, columns.size());
	irs::containers::ReserveMore(return_types, columns.size());
	for (auto &column : columns) {
		names.push_back(column.name);
		return_types.push_back(column.type);
	}
	if (input.file_info) {
		for (auto &entry : source->header.metadata) {
			input.file_info->metadata.insert(entry.key, irs::utf8_utils::IsValid(entry.value.c_str(), entry.value.size())
			                                                ? Value(entry.value)
			                                                : Value::BLOB_RAW(entry.value));
		}
		input.file_info->columns = std::move(columns);
	}
	result->seekable = !source->Stream();
	result->file_size = source->FileSize();
	result->schema_columns = names.size();
	if (!file_input.schema_only || source->Stream()) {
		result->SetSource(std::move(source));
	}
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> ReadSingleAvroFileInitGlobal(ClientContext &context,
                                                                  TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<ReadSingleAvroFileData>();
	auto &file_input = TableFunctionFileInitInput::Get(input);
	auto result = std::make_unique<ReadSingleAvroFileGlobalState>();
	AvroReaderColumns columns;
	for (idx_t col_idx = 0; col_idx < input.column_indexes.size(); col_idx++) {
		const auto col_id = input.column_indexes[col_idx].GetPrimaryIndex();
		const auto virtual_id = file_input.VirtualColumn(col_id);
		if (virtual_id == DConstants::INVALID_INDEX) {
			columns.reads.push_back(AvroReaderColumn {col_id, col_idx});
		} else if (virtual_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
			columns.file_row_number = col_idx;
		}
	}
	columns.filters = input.filters.get();
	columns.utf8_validation = data.utf8_validation;
	auto source = data.TakeSource();
	if (!source) {
		source = std::make_shared<AvroSource>(context, data.file, data.compression);
	}
	result->global = std::make_unique<AvroReaderGlobal>(context, source, data.schema.type, std::move(columns));
	source->ReadInOrder();
	return std::move(result);
}

std::unique_ptr<LocalTableFunctionState> ReadSingleAvroFileInitLocal(ExecutionContext &context,
                                                                TableFunctionInitInput &input,
                                                                GlobalTableFunctionState *global_state) {
	return std::make_unique<ReadSingleAvroFileLocalState>(*global_state->Cast<ReadSingleAvroFileGlobalState>().global);
}

bool ReadSingleAvroFileClaimBatch(ClientContext &context, TableFunctionInput &input) {
	auto &local = input.local_state->Cast<ReadSingleAvroFileLocalState>();
	local.claimed_externally = true;
	return local.scan.Claim();
}

void ReadSingleAvroFileFinishBatch(ClientContext &context, TableFunctionInput &input) {
	input.local_state->Cast<ReadSingleAvroFileLocalState>().scan.Release();
}

void ReadSingleAvroFileFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &local = input.local_state->Cast<ReadSingleAvroFileLocalState>();
	auto &scan = local.scan;
	while (true) {
		if (!local.claimed_externally && !scan.Claimed() && !scan.Claim()) {
			return;
		}
		if (scan.Park(input)) {
			return;
		}
		scan.UseFilterOrder(input.filter_order);
		if (scan.Scan(output, input) != 0 || local.claimed_externally ||
		    input.async_result.GetResultType() == AsyncResultType::BLOCKED) {
			return;
		}
	}
}

double ReadSingleAvroFileProgress(ClientContext &context, const FunctionData *bind_data,
                                  const GlobalTableFunctionState *global_state) {
	if (!global_state) {
		return 0;
	}
	return 100.0 * global_state->Cast<ReadSingleAvroFileGlobalState>().global->Progress();
}

void ReadSingleAvroFileLookup(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &lstate = input.local_state->Cast<ReadSingleAvroFileLocalState>();
	lstate.scan.UseFilterOrder(input.filter_order);
	lstate.scan.Lookup(input.pk_lookups, input.pk_survivors, output);
}

bool ReadSingleAvroFileSupportsLookup(optional_ptr<const FunctionData> bind_data) {
	return bind_data && bind_data->Cast<ReadSingleAvroFileData>().seekable;
}

std::unique_ptr<FunctionData> ReadAvroMultiFileBind(ClientContext &context, TableFunctionBindInput &input,
                                               std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return TableFunctionMultiFileWrapper::MultiFileBindWith(
	    context, input, return_types, names, ReadAvro::GetSingleFileFunction(), ReadAvro::GetMultiFileSettings());
}

} // namespace

TableFunction ReadAvro::GetSingleFileFunction() {
	TableFunction function("read_single_avro_file", FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                       ReadSingleAvroFileFunction, ReadSingleAvroFileBind, ReadSingleAvroFileInitGlobal,
	                       ReadSingleAvroFileInitLocal);
	function.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("utf8_validation", LogicalType::VARCHAR).Add("file_compression", LogicalType::VARCHAR);
	});
	function.table_scan_progress = ReadSingleAvroFileProgress;
	function.cardinality = [](ClientContext &, const FunctionData *bind_data) {
		auto &data = bind_data->Cast<ReadSingleAvroFileData>();
		return EstimateRows(data.file_size, std::max<idx_t>(data.schema_columns, 1) * 5);
	};
	function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	function.filter_prune = true;
	return function;
}

TableFunctionMultiFileSettings ReadAvro::GetMultiFileSettings() {
	TableFunctionMultiFileSettings settings;
	settings.reader_type = "Avro";
	settings.claim_batch = ReadSingleAvroFileClaimBatch;
	settings.finish_batch = ReadSingleAvroFileFinishBatch;
	settings.lookup = ReadSingleAvroFileLookup;
	settings.supports_lookup = ReadSingleAvroFileSupportsLookup;
	settings.row_storage = true;
	settings.row_id_names = {"file_index", "file_row_number"};
	return settings;
}

std::unique_ptr<TableRef> ReadAvro::Replacement(ClientContext &context, ReplacementScanInput &input) {
	auto table_name = ReplacementScan::GetFullPath(input);
	if (!ReplacementScan::CanReplace(FileNameForRead(table_name, context), {"avro"})) {
		return nullptr;
	}
	auto table_function = std::make_unique<TableFunctionRef>();
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(ConstantExpression::String(table_name));
	table_function->function = std::make_unique<FunctionExpression>("read_avro", std::move(children));
	if (!FileSystem::HasGlob(table_name)) {
		table_function->alias = Identifier(FileSystem::GetFileSystem(context).ExtractBaseName(table_name));
	}
	return std::move(table_function);
}

TableFunctionSet ReadAvro::GetFunctionSet() {
	auto function = TableFunctionMultiFileWrapper::CreateFunction(GetSingleFileFunction(), "read_avro",
	                                                              GetMultiFileSettings(), ReadAvroMultiFileBind);
	return MultiFileReader::CreateFunctionSet(std::move(function));
}

} // namespace duckdb

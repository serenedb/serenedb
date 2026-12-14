#include "iresearch/parquet/parquet_multi_file_info.hpp"
#include "iresearch/common/multi_file/table_function_multi_file.hpp"
#include "iresearch/formats/copy_options.hpp"
#include "iresearch/main/client_context.hpp"

#include <stdint.h>
#include <atomic>

#include "iresearch/common/multi_file/multi_file_function.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/table_filter.hpp"
#include "iresearch/parquet/parquet_crypto.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/multi_file/multi_file_options.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/multi_file/multi_file_states.hpp"
#include <utility>
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/function/partition_stats.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parallel/async_result.hpp"
#include "iresearch/parallel/lookup_tasks.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/table_filter_state.hpp"
#include "iresearch/planner/table_filter_set.hpp"
#include "iresearch/parquet/parquet_column_schema.hpp"
#include "iresearch/parquet/parquet_file_metadata_cache.hpp"
#include "iresearch/parquet/parquet_reader.hpp"
#include "parquet_types.h"

#include <absl/algorithm/container.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
class BaseStatistics;
class ClientContext;
class DataChunk;
class ExecutionContext;
class Expression;
class LogicalGet;
class PhysicalOperator;

struct ParquetMetadataCacheEntry {
	ParquetMetadataCacheEntry(std::shared_ptr<ParquetFileMetadataCache> metadata, ParquetCacheValidity validity,
	                          bool has_deletes);

	std::shared_ptr<ParquetFileMetadataCache> metadata;
	ParquetCacheValidity validity;
	bool has_deletes;
};

struct ParquetReadBindData : public TableFunctionData {
	// These come from the initial_reader, but need to be stored in case the initial_reader is removed by a filter
	idx_t initial_file_cardinality;
	idx_t initial_file_row_groups;
	idx_t initial_file_size = 0;
	idx_t initial_file_data_size = 0;
	idx_t explicit_cardinality = 0; // can be set to inject exterior cardinality knowledge (e.g. from a data lake)
	std::unique_ptr<ParquetFileReaderOptions> options;
	irs::containers::NodeHashMap<idx_t, ParquetReaderProjectionExpression> projection_expressions;

	ParquetOptions &GetParquetOptions() {
		return options->options;
	}
	const ParquetOptions &GetParquetOptions() const {
		return options->options;
	}

	std::unique_ptr<FunctionData> Copy() const override {
		auto result = std::make_unique<ParquetReadBindData>();
		result->initial_file_cardinality = initial_file_cardinality;
		result->initial_file_row_groups = initial_file_row_groups;
		result->initial_file_size = initial_file_size;
		result->initial_file_data_size = initial_file_data_size;
		result->explicit_cardinality = explicit_cardinality;
		result->options = std::make_unique<ParquetFileReaderOptions>(options->options);
		result->projection_expressions = projection_expressions;
		return std::move(result);
	}

	const std::vector<ParquetMetadataCacheEntry> &TryLoadCaches(const MultiFileBindData &bind_data, ClientContext &context);

private:
	std::vector<ParquetMetadataCacheEntry> caches;
	bool attempted_to_load_caches = false;
};

void ParquetMultiFileInfo::BindReader(ClientContext &context, std::vector<LogicalType> &return_types,
                                      std::vector<Identifier> &names, MultiFileBindData &bind_data) {
	auto &parquet_bind = bind_data.bind_data->Cast<ParquetReadBindData>();
	bind_data.reader_bind = bind_data.multi_file_reader->BindReader(
	    context, return_types, names, *bind_data.file_list, bind_data, *parquet_bind.options, bind_data.file_options);
}

static bool ParquetScanPushdownExpression(ClientContext &context, const LogicalGet &get, Expression &expr) {
	return true;
}

static bool ParquetScanSupportPushdownExtract(const FunctionData &bind_data_p, const LogicalIndex &col_idx) {
	auto &bind_data = bind_data_p.Cast<MultiFileBindData>();

	auto &column = bind_data.columns[col_idx.index];
	auto &column_type = column.type;
	return StructType::IsStruct(column_type) || column_type.id() == LogicalTypeId::VARIANT;
}

static std::vector<column_t> ParquetGetRowIdColumns(ClientContext &context, optional_ptr<FunctionData> bind_data) {
	std::vector<column_t> result;
	result.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX);
	result.emplace_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
	return result;
}

ParquetMetadataCacheEntry::ParquetMetadataCacheEntry(std::shared_ptr<ParquetFileMetadataCache> metadata_p,
                                                     ParquetCacheValidity validity_p, bool has_deletes_p)
    : metadata(std::move(metadata_p)), validity(validity_p), has_deletes(has_deletes_p) {
}

//! The cached metadata of every file of the scan - empty unless the metadata of all of them is cached
static std::vector<ParquetMetadataCacheEntry> LoadMetadataCaches(ClientContext &context, MultiFileList &file_list) {
	std::vector<ParquetMetadataCacheEntry> result;
	// if we are reading multiple files - we check if we have caching enabled
	if (!ParquetReader::MetadataCacheEnabled(context)) {
		// no caching - bail
		return result;
	}
	// caching is enabled - check if we have ALL of the metadata cached
	for (auto &file : file_list.Files()) {
		auto metadata_entry = ParquetReader::GetMetadataCacheEntry(context, file);
		if (!metadata_entry) {
			// no cache entry found for this file
			return std::vector<ParquetMetadataCacheEntry>();
		}
		// check if the file has any deletes
		// if it has, skip emitting partition stats
		// FIXME: we could emit partition stats but set count to `COUNT_APPROXIMATE` instead of `COUNT_EXACT`
		bool has_deletes = false;
		if (file.extended_info) {
			file.extended_info->TryGetOption("has_deletes", has_deletes);
		}

		// check if the cache is valid based ONLY on the OpenFileInfo (do not do any file system requests here)
		const auto is_valid = metadata_entry->IsValid(file, context);
		result.emplace_back(std::move(metadata_entry), is_valid, has_deletes);
	}
	return result;
}

const std::vector<ParquetMetadataCacheEntry> &ParquetReadBindData::TryLoadCaches(const MultiFileBindData &bind_data,
                                                                            ClientContext &context) {
	if (attempted_to_load_caches) {
		return caches;
	}
	// only attempt to load the caches once
	attempted_to_load_caches = true;
	caches = LoadMetadataCaches(context, *bind_data.file_list);
	return caches;
}

//! The row groups of every file of the scan, taken from their cached metadata - empty unless all of it can be used
static std::vector<PartitionStatistics>
GetCachedPartitionStats(ClientContext &context, const std::vector<ParquetMetadataCacheEntry> &cached_metadata,
                        const std::shared_ptr<ParquetEncryptionConfig> &encryption_config) {
	std::vector<PartitionStatistics> result;
	if (cached_metadata.empty()) {
		// no cached metadata - bail
		return result;
	}
	std::string encryption_key_hash;
	optional_ptr<const std::string> encryption_key_hash_ptr;
	// first check if all caches are valid and there are no deletes
	for (auto &cache : cached_metadata) {
		if (cache.metadata->IsEncrypted() && encryption_config && !encryption_key_hash_ptr) {
			auto hash_util = context.db->GetMbedTLSUtil(false);
			encryption_key_hash = ParquetFileMetadataCache::CreateEncryptionKeyHash(*encryption_config, *hash_util);
			encryption_key_hash_ptr = encryption_key_hash;
		}
		if (!cache.metadata->CanUseMetadataStatistics(encryption_config, encryption_key_hash_ptr)) {
			return result;
		}
		if (cache.has_deletes) {
			// we have deletes - don't return any partition stats
			// FIXME: we could return with count approximate
			return result;
		}
		if (cache.validity != ParquetCacheValidity::VALID) {
			// we don't know for sure if this cache entry is valid - we can't use these stats
			return result;
		}
	}

	// all caches are valid! we can return the partition stats
	for (auto &cache : cached_metadata) {
		ParquetReader::GetPartitionStats(*cache.metadata->metadata, result);
	}
	return result;
}

//! The row groups of a multi-file parquet scan - those of a single file are read from the file, those of several files
//! only when the metadata of every one of them is cached
static std::vector<PartitionStatistics> ParquetMultiFileGetPartitionStats(ClientContext &context,
                                                                     GetPartitionStatsInput &input) {
	auto &bind_data = input.bind_data->Cast<MultiFileBindData>();
	if (bind_data.file_list->GetExpandResult() == FileExpandResult::SINGLE_FILE) {
		return TableFunctionMultiFileWrapper::GetPartitionStats(context, input);
	}
	// without the bind of a file we do not know the key the files are encrypted with - encrypted files are then not
	// answered from their metadata
	std::shared_ptr<ParquetEncryptionConfig> encryption_config;
	auto &file_bind_data = bind_data.bind_data->Cast<TableFunctionMultiFileData>().options.schema_bind_data;
	if (file_bind_data) {
		encryption_config = ParquetScanFunction::GetFileOptions(*file_bind_data).encryption_config;
	}
	return GetCachedPartitionStats(context, LoadMetadataCaches(context, *bind_data.file_list), encryption_config);
}

ParquetLookupCursor::ParquetLookupCursor(ClientContext &context, ParquetReader &reader,
                                         const std::vector<LogicalType> &scan_types_p, std::vector<idx_t> output_to_scan_col_p)
    : scan_types(scan_types_p), output_to_scan_col(std::move(output_to_scan_col_p)), selection(STANDARD_VECTOR_SIZE) {
	const auto *meta = reader.GetFileMetadata();
	row_group_starts.reserve(meta->row_groups.size() + 1);
	row_group_starts.push_back(0);
	idx_t cum = 0;
	for (auto &rg : meta->row_groups) {
		cum += NumericCast<idx_t>(rg.num_rows);
		row_group_starts.push_back(cum);
	}
	scan_chunk.Initialize(context, scan_types);
	scatter_sel.Initialize(STANDARD_VECTOR_SIZE);
}

namespace {

// Synchronously drain an AsyncResult: while BLOCKED, run the I/O tasks at the
// call site and continue. The lookup TF has no pipeline to suspend onto.
void DrainAsync(AsyncResult result) {
	while (result.GetResultType() == AsyncResultType::BLOCKED) {
		result.ExecuteTasksSynchronously();
	}
}

bool LookupReadsMostOfGroup(std::span<const int64_t> pks, idx_t group_start, idx_t group_end) {
	idx_t needed_vectors = 0;
	idx_t last_vector = DConstants::INVALID_INDEX;
	for (idx_t i = 0; i < pks.size() && NumericCast<idx_t>(pks[i]) < group_end; ++i) {
		const idx_t vector_idx = (NumericCast<idx_t>(pks[i]) - group_start) / STANDARD_VECTOR_SIZE;
		if (vector_idx != last_vector) {
			++needed_vectors;
			last_vector = vector_idx;
		}
	}
	const idx_t group_vectors = (group_end - group_start + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
	return needed_vectors * 2 >= group_vectors;
}

struct ParquetLookupRange {
	idx_t group;
	idx_t begin;
	idx_t end;
};

void LookupRowGroup(ClientContext &context, ParquetReader &reader, ParquetReadGlobalState &reader_gstate,
                    ParquetLookupCursor &cursor, idx_t group, std::span<const int64_t> pks, idx_t begin, idx_t end,
                    std::span<idx_t> survivors, DataChunk &output) {
	const auto group_start = cursor.row_group_starts[group];
	const auto group_rows = cursor.row_group_starts[group + 1] - group_start;
	const auto offset_of = [&](idx_t i) {
		return NumericCast<idx_t>(pks[i]) - group_start;
	};
	auto &scan_state = cursor.reader_lstate.scan_state;
	if (cursor.cur_group != group ||
	    scan_state.offset_in_group > offset_of(begin) / STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE) {
		cursor.reader_lstate.group_index = group;
		reader.PrepareScan(context, reader_gstate, cursor.reader_lstate);
		if (cursor.cur_group == DConstants::INVALID_INDEX) {
			cursor.can_prefetch = scan_state.prefetch_mode;
		}
		scan_state.prefetch_mode = cursor.can_prefetch && LookupReadsMostOfGroup(pks.subspan(begin, end - begin),
		                                                                         group_start, group_start + group_rows);
		DrainAsync(reader.ScheduleIO(context, reader_gstate, cursor.reader_lstate));
		cursor.cur_group = group;
	}
	auto w = output.size();
	auto i = begin;
	while (i < end) {
		const auto vector_start = offset_of(i) / STANDARD_VECTOR_SIZE * STANDARD_VECTOR_SIZE;
		const auto vector_end = MinValue<idx_t>(vector_start + STANDARD_VECTOR_SIZE, group_rows);
		if (vector_start > scan_state.offset_in_group) {
			reader.SkipRows(scan_state, vector_start - scan_state.offset_in_group);
		}
		idx_t selected = 0;
		for (auto j = i; j < end && offset_of(j) < vector_end; j++) {
			const auto row = UnsafeNumericCast<sel_t>(offset_of(j) - vector_start);
			if (selected == 0 || cursor.selection[selected - 1] != row) {
				cursor.selection[selected++] = row;
			}
		}
		scan_state.lookup_rows = std::span<const sel_t>(cursor.selection.data(), selected);
		cursor.scan_chunk.Reset();
		auto result = reader.Scan(context, reader_gstate, cursor.reader_lstate, cursor.scan_chunk, nullptr);
		while (result.GetResultType() == AsyncResultType::BLOCKED) {
			result.ExecuteTasksSynchronously();
			result = reader.Scan(context, reader_gstate, cursor.reader_lstate, cursor.scan_chunk, nullptr);
		}
		scan_state.lookup_rows = {};
		const auto first = w;
		for (idx_t r = 0; r < cursor.scan_chunk.size(); r++) {
			const auto row = vector_start + scan_state.sel.get_index(r);
			while (i < end && offset_of(i) < row) {
				i++;
			}
			if (i < end && offset_of(i) == row) {
				cursor.scatter_sel.set_index(w - first, r);
				survivors[w++] = i++;
			}
		}
		while (i < end && offset_of(i) < vector_end) {
			i++;
		}
		if (w == first) {
			continue;
		}
		for (idx_t c = 0; c < cursor.output_to_scan_col.size(); c++) {
			const auto column = cursor.output_to_scan_col[c];
			if (column != DConstants::INVALID_INDEX) {
				VectorOperations::Copy(cursor.scan_chunk.data[column], output.data[c], cursor.scatter_sel, w - first, 0,
				                       first);
			}
		}
	}
	output.SetCardinalityUnsafe(w);
}

} // namespace

void ParquetLookupRows(ClientContext &context, ParquetReader &reader, ParquetReadGlobalState &reader_gstate,
                       ParquetLookupCursor &cursor, std::span<const int64_t> pks, std::span<idx_t> survivors,
                       DataChunk &output) {
	const auto &starts = cursor.row_group_starts;
	std::vector<ParquetLookupRange> ranges;
	for (idx_t i = 0; i < pks.size();) {
		const auto group =
		    NumericCast<idx_t>(absl::c_upper_bound(starts, NumericCast<idx_t>(pks[i])) - starts.begin()) -
		    1;
		if (group + 1 >= starts.size()) {
			break;
		}
		auto end = i;
		while (end < pks.size() && NumericCast<idx_t>(pks[end]) < starts[group + 1]) {
			end++;
		}
		ranges.push_back({group, i, end});
		i = end;
	}
	cursor.reader_lstate.scan_state.op = nullptr;
	const auto workers = MinValue<idx_t>(ranges.size(), TaskScheduler::QueryThreads(context));
	if (workers <= 1) {
		for (const auto &[group, begin, end] : ranges) {
			LookupRowGroup(context, reader, reader_gstate, cursor, group, pks, begin, end, survivors, output);
		}
		return;
	}
	while (cursor.workers.size() < workers) {
		cursor.workers.push_back(
		    std::make_unique<ParquetLookupCursor>(context, reader, cursor.scan_types, cursor.output_to_scan_col));
		cursor.workers.back()->reader_lstate.scan_state.op = nullptr;
	}
	for (idx_t t = 0; t < workers; t++) {
		cursor.workers[t]->ResetFound(context, output.GetTypes(), pks.size());
	}
	RunLookupTasks(context, workers, ranges.size(), [&](idx_t task, idx_t index) {
		auto &worker = *cursor.workers[task];
		const auto &range = ranges[index];
		LookupRowGroup(context, reader, reader_gstate, worker, range.group, pks, range.begin, range.end,
		               worker.found_rows, worker.found);
	});
	auto w = output.size();
	for (idx_t t = 0; t < workers; t++) {
		w = cursor.workers[t]->AppendFound(output, cursor.output_to_scan_col.data(), survivors.data(), w);
	}
	output.SetCardinalityUnsafe(w);
}

void ParquetScanFunction::AddNamedParameters(TableFunction &table_function) {
	auto add_options = [](TypedKwargs &options) {
		options.Add("binary_as_string", LogicalType::BOOLEAN)
		    .Add("compression", LogicalType::VARCHAR)
		    .Add("file_compression", LogicalType::VARCHAR)
		    .Add("explicit_cardinality", LogicalType::UBIGINT)
		    .Add("encryption_config", LogicalTypeId::ANY)
		    .Add("parquet_version", LogicalType::VARCHAR)
		    .Add("can_have_nan", LogicalType::BOOLEAN)
		    .Add("prefetch_strategy", LogicalType::VARCHAR)
		    .Add("utf8_validation", LogicalType::VARCHAR);
	};
	// the multi-file function already declares options of its own - the single-file function declares none
	auto &signature = table_function.GetSignature();
	if (signature.GetTypedKwargs()) {
		signature.ExtendTypedKwargs(add_options);
	} else {
		signature.WithTypedKwargs("options", add_options);
	}
}

//! Bind a parquet scan. The wrapped single-file function is resolved here rather than taken from the function that
//! is being bound - callers that manage parquet files themselves (e.g. DuckLake) bind this through a TableFunction
//! they construct, which carries none of our info
static std::unique_ptr<FunctionData> ParquetMultiFileBind(ClientContext &context, TableFunctionBindInput &input,
                                                     std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	return TableFunctionMultiFileWrapper::MultiFileBindWith(context, input, return_types, names,
	                                                        ParquetScanFunction::GetSingleFileFunction(),
	                                                        ParquetScanFunction::GetMultiFileSettings());
}

TableFunction ParquetScanFunction::GetMultiFileFunction(Identifier name) {
	// the multi-file parquet reader is the single-file parquet reader wrapped into a multi-file function
	auto result = TableFunctionMultiFileWrapper::CreateFunction(GetSingleFileFunction(), std::move(name),
	                                                            GetMultiFileSettings(), ParquetMultiFileBind);
	// the callbacks below describe the scan rather than one of its files, so they are set on the wrapper
	result.get_row_id_columns = ParquetGetRowIdColumns;
	result.supports_pushdown_extract = ParquetScanSupportPushdownExtract;
	result.pushdown_expression = ParquetScanPushdownExpression;
	result.get_partition_stats = ParquetMultiFileGetPartitionStats;
	result.projection_expression_pushdown = ParquetScanFunction::ProjectionExpressionPushdown;
	result.sampling_pushdown = true;
	return result;
}

std::unique_ptr<BaseFileReaderOptions> ParquetMultiFileInfo::InitializeOptions(ClientContext &context,
                                                                          optional_ptr<TableFunctionInfo> info) {
	return std::make_unique<ParquetFileReaderOptions>(context);
}

bool ParquetMultiFileInfo::ParseCopyOption(ClientContext &context, const Identifier &key, const std::vector<Value> &values,
                                           BaseFileReaderOptions &file_options, std::vector<Identifier> &,
                                           std::vector<LogicalType> &) {
	const auto declared =
	    TableFunctionMultiFileWrapper::GetDeclaredOption(ParquetScanFunction::GetSingleFileFunction(), key);
	if (!declared) {
		return false;
	}
	MultiFileOptions multi_file_options;
	return ParseOption(context, declared->first,
	                   TableFunctionMultiFileWrapper::CopyOptionValue(key, declared->second, values),
	                   multi_file_options, file_options);
}

bool ParquetMultiFileInfo::ParseOption(ClientContext &context, const Identifier &key, const Value &val,
                                       MultiFileOptions &file_options, BaseFileReaderOptions &base_options) {
	auto &parquet_options = base_options.Cast<ParquetFileReaderOptions>();
	auto &options = parquet_options.options;
	if (val.IsNull()) {
		throw BinderException("Cannot use NULL as argument to %s", key);
	}
	if (key == "compression") {
		// COMPRESSION has no effect on parquet read.
		// These options are determined from the file.
		return true;
	}
	if (key == "binary_as_string") {
		options.binary_as_string = BooleanValue::Get(val);
		return true;
	}
	if (key == "file_compression") {
		options.file_compression = FileCompressionType::ParseReadOption(StringValue::Get(val)).ToString();
		return true;
	}
	if (key == "can_have_nan") {
		options.can_have_nan = BooleanValue::Get(val);
		return true;
	}
	if (key == "explicit_cardinality") {
		options.explicit_cardinality = UBigIntValue::Get(val);
		return true;
	}
	if (key == "encryption_config") {
		options.encryption_config = ParquetEncryptionConfig::Create(context, val);
		return true;
	}
	if (key == "prefetch_strategy") {
		options.prefetch_strategy = ParquetPrefetchStrategyOptionFromString(StringValue::Get(val));
		return true;
	}
	if (key == "utf8_validation") {
		options.utf8_validation_option = ParseUtf8Validation(StringValue::Get(val));
		return true;
	}
	return false;
}

std::unique_ptr<TableFunctionData> ParquetMultiFileInfo::InitializeBindData(MultiFileBindData &multi_file_data,
                                                                       std::unique_ptr<BaseFileReaderOptions> options_p) {
	auto result = std::make_unique<ParquetReadBindData>();
	// Set the explicit cardinality if requested
	result->options = irs::utils::downCast<ParquetFileReaderOptions>(std::move(options_p));
	auto &parquet_options = result->GetParquetOptions();
	if (parquet_options.explicit_cardinality) {
		auto file_count = multi_file_data.file_list->GetTotalFileCount();
		result->explicit_cardinality = parquet_options.explicit_cardinality;
		result->initial_file_cardinality = result->explicit_cardinality / (file_count ? file_count : 1);
	}
	return std::move(result);
}

void ParquetMultiFileInfo::GetBindInfo(const TableFunctionData &bind_data_p, BindInfo &info) {
	auto &bind_data = bind_data_p.Cast<ParquetReadBindData>();
	auto &parquet_options = bind_data.GetParquetOptions();
	info.type = ScanType::PARQUET;
	info.InsertOption("binary_as_string", Value::BOOLEAN(parquet_options.binary_as_string));
	info.InsertOption("file_compression", Value(parquet_options.file_compression));
}

optional_idx ParquetMultiFileInfo::MaxThreads(const MultiFileBindData &bind_data_p,
                                              const MultiFileGlobalState &global_state,
                                              FileExpandResult expand_result) {
	if (expand_result == FileExpandResult::MULTIPLE_FILES) {
		// always launch max threads if we are reading multiple files
		return optional_idx();
	}
	auto &bind_data = bind_data_p.bind_data->Cast<ParquetReadBindData>();
	return MaxValue(bind_data.initial_file_row_groups, static_cast<idx_t>(1));
}

void ParquetMultiFileInfo::FinalizeBindData(MultiFileBindData &multi_file_data) {
	auto &bind_data = multi_file_data.bind_data->Cast<ParquetReadBindData>();
	if (multi_file_data.initial_reader) {
		auto &initial_reader = multi_file_data.initial_reader->Cast<ParquetReader>();
		bind_data.initial_file_cardinality = initial_reader.NumRows();
		bind_data.initial_file_row_groups = initial_reader.NumRowGroups();
		bind_data.initial_file_size = initial_reader.GetFileSize();
		bind_data.initial_file_data_size = initial_reader.GetDataSize();
		if (bind_data.initial_file_data_size >= bind_data.initial_file_size) {
			// this should not be possible - we need at least some metadata in the file
			// FIXME: should this throw an error?
			bind_data.initial_file_data_size = bind_data.initial_file_size - 1;
		}
		bind_data.options->options = initial_reader.parquet_options;
	}
}

std::unique_ptr<NodeStatistics> ParquetMultiFileInfo::GetCardinality(ClientContext &context,
                                                                const MultiFileBindData &bind_data, idx_t file_count) {
	auto &parquet_data = bind_data.bind_data->Cast<ParquetReadBindData>();
	if (parquet_data.explicit_cardinality) {
		return std::make_unique<NodeStatistics>(parquet_data.explicit_cardinality);
	}
	if (file_count == 1) {
		// if we have one file we can just use the cardinality of that file
		return std::make_unique<NodeStatistics>(parquet_data.initial_file_cardinality);
	}
	// multiple parquet files
	// check if we have cached Parquet metadata we can use to get the estimate
	auto &caches = parquet_data.TryLoadCaches(bind_data, context);
	if (!caches.empty()) {
		// we have cached Parquet data - use it to get the cardinality estimate
		idx_t cardinality = 0;
		for (auto &cache : caches) {
			// note: since this is just an estimate we don't need to look at whether or not the cache is valid
			cardinality += cache.metadata->metadata->num_rows;
		}
		return std::make_unique<NodeStatistics>(cardinality);
	}
	// we don't have any scan data - check if we can get some intel from the file list
	// in particular - if we have file sizes, we try to estimate rows per file from the file size
	MultiFileListScanData scan_data;
	scan_data.scan_type = MultiFileListScanType::FETCH_IF_AVAILABLE;
	bind_data.file_list->InitializeScan(scan_data);
	OpenFileInfo file;
	idx_t initial_cardinality = MaxValue<idx_t>(parquet_data.initial_file_cardinality, 1ULL);
	idx_t estimated_bytes_per_row = parquet_data.initial_file_data_size / initial_cardinality;
	// for very small cardinalities, compression doesn't really work well
	// to compensate if initial_cardinality is small we decrease estimated_bytes_per_row
	// for 1 row we divide by 10, for 2 rows we divide by 9, etc
	if (initial_cardinality < 10) {
		estimated_bytes_per_row /= 11 - initial_cardinality;
	}
	estimated_bytes_per_row = MaxValue<idx_t>(estimated_bytes_per_row, 10ULL);

	idx_t files_with_sizes = 0;
	idx_t estimated_file_row_count = 0;
	while (bind_data.file_list->Scan(scan_data, file)) {
		if (!file.extended_info) {
			// no extended info
			estimated_file_row_count = 0;
			break;
		}
		idx_t current_file_size;
		if (!file.extended_info->TryGetOption("file_size", current_file_size)) {
			// no file size available
			estimated_file_row_count = 0;
			break;
		}
		// we have the file size - estimate row count based on estimated bytes per row
		files_with_sizes++;
		idx_t rows_in_this_file = MaxValue<idx_t>(current_file_size / estimated_bytes_per_row, 1ULL);
		estimated_file_row_count += rows_in_this_file;
	}
	idx_t per_file_cardinality;
	if (estimated_file_row_count > 0) {
		// use estimate based on file sizes
		per_file_cardinality = estimated_file_row_count / files_with_sizes;
	} else {
		// no estimate based on file sizes - use initial file cardinality
		per_file_cardinality = parquet_data.initial_file_cardinality;
	}
	// if we have several files, our cardinality estimate can be way off if our initial file is ~empty
	// we set the minimum per file cardinality to 1000 just to avoid greatly underestimating
	idx_t min_per_file_cardinality = 1000ULL;
	if (per_file_cardinality < min_per_file_cardinality) {
		per_file_cardinality = min_per_file_cardinality;
	}
	return std::make_unique<NodeStatistics>(per_file_cardinality * file_count);
}

std::unique_ptr<BaseStatistics> ParquetReader::GetStatistics(ClientContext &context, const Identifier &name) {
	return ReadStatistics(name);
}

double ParquetReader::GetProgressInFile(ClientContext &context) {
	auto read_rows = rows_read.load();
	return 100.0 * (static_cast<double>(read_rows) / static_cast<double>(NumRows()));
}

void ParquetMultiFileInfo::AddVirtualColumns(virtual_column_map_t &result) {
	MultiFileReader::AddFileRowNumberColumn(result);
	result.emplace(ParquetReader::COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER,
	               TableColumn("file_row_group_number", LogicalType::UBIGINT));
}

void ParquetMultiFileInfo::GetVirtualColumns(ClientContext &, MultiFileBindData &, virtual_column_map_t &result) {
	AddVirtualColumns(result);
}

std::shared_ptr<BaseFileReader> ParquetMultiFileInfo::CreateReader(ClientContext &context, GlobalTableFunctionState &,
                                                              BaseUnionData &union_data_p,
                                                              const MultiFileBindData &bind_data_p) {
	auto &union_data = union_data_p.Cast<ParquetUnionData>();
	return std::make_shared<ParquetReader>(context, union_data.file, union_data.options, union_data.metadata);
}

std::shared_ptr<BaseFileReader> ParquetMultiFileInfo::CreateReader(ClientContext &context, GlobalTableFunctionState &,
                                                              const OpenFileInfo &file, idx_t file_idx,
                                                              const MultiFileBindData &multi_bind_data) {
	auto &bind_data = multi_bind_data.bind_data->Cast<ParquetReadBindData>();
	return std::make_shared<ParquetReader>(context, file, bind_data.GetParquetOptions(), nullptr,
	                                      bind_data.projection_expressions);
}

std::shared_ptr<BaseFileReader> ParquetMultiFileInfo::CreateReader(ClientContext &context, const OpenFileInfo &file,
                                                              BaseFileReaderOptions &options_p,
                                                              const MultiFileOptions &) {
	auto &options = options_p.Cast<ParquetFileReaderOptions>();
	return std::make_shared<ParquetReader>(context, file, options.options);
}

std::shared_ptr<BaseUnionData> ParquetReader::GetUnionData(idx_t file_idx) {
	auto result = std::make_unique<ParquetUnionData>(file);
	result->names.reserve(columns.size());
	result->types.reserve(columns.size());
	for (auto &column : columns) {
		result->names.push_back(column.name.GetIdentifierName());
		result->types.push_back(column.type);
	}

	result->options = parquet_options;
	result->metadata = metadata;
	if (file_idx == 0) {
		result->reader = shared_from_this();
	} else {
		result->root_schema = std::move(root_schema);
	}
	return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> ParquetMultiFileInfo::InitializeGlobalState(ClientContext &, MultiFileBindData &,
                                                                                 MultiFileGlobalState &global_state) {
	return std::make_unique<ParquetReadGlobalState>(global_state.op);
}

std::unique_ptr<LocalTableFunctionState> ParquetMultiFileInfo::InitializeLocalState(ClientContext &,
                                                                               GlobalTableFunctionState &) {
	return std::make_unique<ParquetReadLocalState>();
}

bool ParquetReader::TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate_p,
                                      LocalTableFunctionState &lstate_p) {
	auto &gstate = gstate_p.Cast<ParquetReadGlobalState>();
	auto &lstate = lstate_p.Cast<ParquetReadLocalState>();
	const auto &order = gstate.row_group_order;
	if (gstate.row_group_index >= (order ? order->size() : NumRowGroups())) {
		// scanned all row groups in this file
		return false;
	}
	// The current reader has rowgroups left to be scanned
	lstate.group_index = order ? (*order)[gstate.row_group_index] : gstate.row_group_index;
	gstate.row_group_index++;
	return true;
}

void ParquetReader::PrepareScan(ClientContext &context, GlobalTableFunctionState &gstate_p,
                                LocalTableFunctionState &lstate_p) {
	auto &gstate = gstate_p.Cast<ParquetReadGlobalState>();
	auto &lstate = lstate_p.Cast<ParquetReadLocalState>();
	lstate.scan_state.op = gstate.op;
	InitializeScan(context, lstate.scan_state, lstate.group_index);
}

AsyncResult ParquetReader::ScheduleIO(ClientContext &context, GlobalTableFunctionState &gstate_p,
                                      LocalTableFunctionState &lstate_p) {
	auto &gstate = gstate_p.Cast<ParquetReadGlobalState>();
	auto &lstate = lstate_p.Cast<ParquetReadLocalState>();
	auto &scan_state = lstate.scan_state;
	auto read_before = scan_state.row_groups_read;
	auto skipped_before = scan_state.row_groups_skipped;
	auto strategy = RegisterRowGroupReads(context, scan_state);
	auto read = scan_state.row_groups_read - read_before;
	auto skipped = scan_state.row_groups_skipped - skipped_before;
	gstate.total_row_groups_to_scan += read + skipped;
	return ScheduleRowGroupReads(scan_state, strategy);
}

void ParquetReader::FinishFile(ClientContext &context, GlobalTableFunctionState &gstate_p) {
	auto &gstate = gstate_p.Cast<ParquetReadGlobalState>();
	gstate.row_group_index = 0;
}

AsyncResult ParquetReader::Scan(ClientContext &context, GlobalTableFunctionState &gstate_p,
                                LocalTableFunctionState &local_state_p, DataChunk &chunk,
                                optional_ptr<const InterruptState>) {
#ifdef DUCKDB_DEBUG_ASYNC_SINK_SOURCE
	{
		AsyncResult test_result;
		if (AsyncResult::TryGenerateTestResult(test_result)) {
			return test_result;
		}
	}
#endif
	auto &gstate = gstate_p.Cast<ParquetReadGlobalState>();
	auto &scan_state = local_state_p.Cast<ParquetReadLocalState>().scan_state;
	const auto decoded_before = scan_state.row_groups_decoded;
	auto result = Process(context, scan_state, chunk);
	if (scan_state.row_groups_decoded != decoded_before) {
		gstate.row_groups_scanned_unreported += scan_state.row_groups_decoded - decoded_before;
	}
	return result;
}

std::unique_ptr<MultiFileReaderInterface> ParquetMultiFileInfo::Copy() {
	return std::make_unique<ParquetMultiFileInfo>();
}

FileGlobInput ParquetMultiFileInfo::GetGlobInput() {
	return FileGlobInput(FileGlobOptions::FALLBACK_GLOB, "parquet");
}

} // namespace duckdb

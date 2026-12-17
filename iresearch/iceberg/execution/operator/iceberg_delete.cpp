#include "iresearch/execution/operator/persistent/physical_merge_into.hpp"
#include "iresearch/iceberg/execution/operator/iceberg_delete.hpp"

#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/execution/operator/persistent/physical_copy_to_file.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"

#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_list.hpp"
#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"

#include "iresearch/iceberg/core/deletes/iceberg_deletion_vector.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {
class IcebergDeleteLocalState;
class IcebergDeleteGlobalState;
class IcebergTableSchemaVersion;

static bool IsScanCreatedByDelete(const PhysicalTableScan &scan) {
	if (scan.function.GetName() != "iceberg_scan") {
		return false;
	}
	if (scan.column_ids.size() < 2) {
		return false;
	}

	bool has_file_name = false;
	bool has_file_row_number = false;
	for (auto &column : scan.column_ids) {
		if (!column.HasPrimaryIndex()) {
			continue;
		}
		auto index = column.GetPrimaryIndex();
		if (index == MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
			has_file_name = true;
		} else if (index == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
			has_file_row_number = true;
		}
		if (has_file_name && has_file_row_number) {
			return true;
		}
	}
	return false;
}

optional_ptr<PhysicalTableScan> IcebergDelete::FindIcebergScan(PhysicalOperator &plan) {
	StackDepth::Check();
	if (plan.type == PhysicalOperatorType::MERGE_ACTION_SOURCE) {
		// the rows of a merge action are pushed into the source by the merge into - look for the scan in the plan
		// that the merge into reads from
		auto &merge_input = plan.Cast<PhysicalMergeActionSource>().merge_input;
		return merge_input ? FindIcebergScan(*merge_input) : nullptr;
	}
	if (plan.type == PhysicalOperatorType::TABLE_SCAN) {
		// does this emit the virtual columns?
		auto &scan = plan.Cast<PhysicalTableScan>();

		if (IsScanCreatedByDelete(scan)) {
			return scan;
		}
		return nullptr;
	}

	for (auto &children : plan.children) {
		auto result = FindIcebergScan(children.get());
		if (result) {
			return result;
		}
	}
	return nullptr;
}

IcebergDelete::IcebergDelete(PhysicalPlan &physical_plan, IcebergTableSchemaVersion &table,
                             optional_ptr<IcebergMultiFileList> multi_file_list, PhysicalOperator &child,
                             std::vector<idx_t> row_id_indexes)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1), table(table),
      multi_file_list(multi_file_list), row_id_indexes(std::move(row_id_indexes)) {
	children.push_back(child);
}

std::unique_ptr<GlobalSinkState> IcebergDelete::GetGlobalSinkState(ClientContext &context) const {
	return std::make_unique<IcebergDeleteGlobalState>();
}

std::unique_ptr<LocalSinkState> IcebergDelete::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<IcebergDeleteLocalState>();
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType IcebergDelete::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<IcebergDeleteGlobalState>();

	if (is_equality_delete) {
		//! The equality-delete file's contents come entirely from the planning-time predicates,
		//! not from the streamed rows - write it exactly once and stop consuming input.
		bool should_write = false;
		{
			absl::MutexLock guard(global_state.lock);
			if (!global_state.equality_delete_written) {
				global_state.equality_delete_written = true;
				should_write = true;
			}
		}
		if (should_write) {
			WriteEqualityDeleteFile(context.client, global_state);
		}
		return SinkResultType::FINISHED;
	}

	auto &local_state = input.local_state.Cast<IcebergDeleteLocalState>();

	auto &file_name_vector = chunk.data[row_id_indexes[0]];
	auto &file_row_number = chunk.data[row_id_indexes[1]];

	UnifiedVectorFormat row_data;
	file_row_number.ToUnifiedFormat(row_data);
	auto file_row_data = UnifiedVectorFormat::GetData<int64_t>(row_data);

	UnifiedVectorFormat file_name_vdata;
	file_name_vector.ToUnifiedFormat(file_name_vdata);
	for (idx_t i = 0; i < chunk.size(); i++) {
		auto row_idx = row_data.sel->get_index(i);
		auto file_name_idx = file_name_vdata.sel->get_index(i);
		if (!file_name_vdata.validity.RowIsValid(file_name_idx)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Filename cannot be NULL!"));
		}
		auto file_name_data = UnifiedVectorFormat::GetData<string_t>(file_name_vdata);
		const auto file_name = file_name_data[file_name_idx].AsView();

		if (local_state.current_file_name.empty() || local_state.current_file_name != file_name) {
			// local_state points to new file, flush to global state
			global_state.Flush(local_state);
			local_state.current_file_name = file_name;
		}
		auto row_number = file_row_data[row_idx];
		local_state.file_row_numbers.push_back(row_number);
	}
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType IcebergDelete::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &global_state = input.global_state.Cast<IcebergDeleteGlobalState>();
	auto &local_state = input.local_state.Cast<IcebergDeleteLocalState>();
	global_state.FinalFlush(local_state);
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//

void IcebergDelete::WriteDeletionVectorFile(ClientContext &context, IcebergDeleteGlobalState &global_state,
                                            const std::string &filename, IcebergDeleteFileInfo delete_file,
                                            const std::set<idx_t> &sorted_deletes) const {
	auto delete_file_path = delete_file.file_name;

	// Build deletion vector data
	irs::containers::NodeHashMap<int32_t, roaring::Roaring> bitmaps;

	// Group row indices by high 32 bits
	for (auto row_idx : sorted_deletes) {
		int64_t row_id = static_cast<int64_t>(row_idx);
		int32_t high_bits = static_cast<int32_t>(row_id >> 32);
		uint32_t low_bits = static_cast<uint32_t>(row_id & 0xFFFFFFFF);

		auto &bitmap = bitmaps[high_bits];
		bitmap.add(low_bits);
	}

	// Serialize the deletion vector to a blob, then wrap it in a valid Puffin file
	// container (Magic + Blob + Footer) so the output is a spec-compliant Puffin file
	// rather than a bare blob. The blob is placed at offset 4, after the leading magic.
	auto blob_data = IcebergDeletionVectorData::ToBlob(bitmaps);
	auto puffin_file = IcebergDeletionVectorData::ToPuffinFile(blob_data, filename, sorted_deletes.size());

	// Write the Puffin file
	auto &fs = FileSystem::GetFileSystem(context);
	auto file_handle =
	    fs.OpenFile(delete_file_path, FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE);
	file_handle->Write(puffin_file.data(), puffin_file.size());
	file_handle->Close();

	delete_file.file_name = delete_file_path;
	delete_file.file_format = "puffin";
	delete_file.delete_count = sorted_deletes.size();
	// The deletion-vector blob is written immediately after the 4-byte leading Puffin magic.
	delete_file.content_offset = 4;
	delete_file.content_size_in_bytes = blob_data.size();
	delete_file.file_size_bytes = puffin_file.size();
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg DELETE, wrote deletion_vector_file '%s' for data_file '%s', delete_count=%llu, "
	           "file_size=%llu bytes",
	           delete_file_path, filename, sorted_deletes.size(), puffin_file.size());
	global_state.written_files.emplace(filename, std::move(delete_file));
}

void IcebergDelete::WritePositionalDeleteFile(ClientContext &context, IcebergDeleteGlobalState &global_state,
                                              const std::string &filename, IcebergDeleteFileInfo delete_file,
                                              std::set<idx_t> sorted_deletes) const {
	auto delete_file_path = delete_file.file_name;
	auto info = std::make_unique<CopyInfo>();
	info->file_path = delete_file_path;
	info->format = "parquet";
	info->is_from = false;

	// generate the field ids to be written by the parquet writer
	// these field ids follow icebergs ids and names for the delete files
	child_list_t<Value> values;
	values.emplace_back("file_path", Value::INTEGER(MultiFileReader::DELETE_FILE_PATH_FIELD_ID));
	values.emplace_back("pos", Value::INTEGER(MultiFileReader::DELETE_POS_FIELD_ID));
	auto field_ids = Value::STRUCT(std::move(values));
	std::vector<Value> field_input;
	field_input.push_back(std::move(field_ids));
	info->options["field_ids"] = std::move(field_input);

	std::vector<std::string> names_to_write {"file_path", "pos"};
	std::vector<LogicalType> types_to_write {LogicalType::VARCHAR, LogicalType::BIGINT};

	auto &copy_fun = IcebergUtils::GetCopyFunction(context, "parquet");
	CopyFunctionBindInput bind_input(*info);

	auto function_data =
	    copy_fun.function.copy_to_bind(context, bind_input, StringsToIdentifiers(names_to_write), types_to_write);
	auto copy_global_state = copy_fun.function.copy_to_initialize_global(context, *function_data, delete_file_path);

	// generate the physical copy to file
	auto copy_return_types = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	PhysicalPlan plan(Allocator::Get(context));

	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto copy_local_state = copy_fun.function.copy_to_initialize_local(execution_context, *function_data);

	CopyFunctionFileStatistics stats;
	copy_fun.function.copy_to_get_written_statistics(context, *function_data, *copy_global_state, stats);

	// run the copy to file
	std::vector<LogicalType> write_types;
	write_types.push_back(LogicalType::VARCHAR);
	write_types.push_back(LogicalType::BIGINT);

	DataChunk write_chunk;
	write_chunk.Initialize(context, write_types);
	// the first vector is constant (the file name)
	Value filename_val(filename);
	write_chunk.data[0].Reference(filename_val, count_t(STANDARD_VECTOR_SIZE));

	idx_t row_count = 0;
	auto row_data = FlatVector::GetDataMutable<int64_t>(write_chunk.data[1]);
	for (auto &row_idx : sorted_deletes) {
		row_data[row_count++] = NumericCast<int64_t>(row_idx);
		if (row_count >= STANDARD_VECTOR_SIZE) {
			write_chunk.SetChildCardinality(row_count);
			copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
			                               write_chunk);
			row_count = 0;
		}
	}
	if (row_count > 0) {
		write_chunk.SetChildCardinality(row_count);
		copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
		                               write_chunk);
	}

	copy_fun.function.copy_to_combine(execution_context, *function_data, *copy_global_state, *copy_local_state);
	copy_fun.function.copy_to_finalize(context, *function_data, *copy_global_state);

	delete_file.file_name = delete_file_path;
	delete_file.file_format = "parquet";
	delete_file.delete_count = stats.row_count;
	delete_file.file_size_bytes = stats.file_size_bytes;
	delete_file.footer_size = stats.footer_size_bytes.GetValue<idx_t>();
	auto pos_stats = stats.column_statistics.find("\"pos\"");
	auto pos_min = pos_stats->second.find("min");
	auto pos_min_value = pos_min->second.GetValue<idx_t>();
	auto pos_max = pos_stats->second.find("max");
	auto pos_max_value = pos_max->second.GetValue<idx_t>();
	delete_file.pos_min_value = pos_min_value;
	delete_file.pos_max_value = pos_max_value;
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg DELETE, wrote positional_delete_file '%s' for data_file '%s', delete_count=%llu, "
	           "file_size=%llu bytes",
	           delete_file_path, filename, stats.row_count, stats.file_size_bytes);
	global_state.written_files.emplace(filename, std::move(delete_file));
}

static void PopulateAlteredManifests(IcebergManifestDeletes &out, const IcebergDeleteData &delete_data) {
	if (delete_data.type != IcebergDeleteType::DELETION_VECTOR) {
		return;
	}
	for (auto &file : delete_data.source_files) {
		out.InvalidateFile(file);
	}
}

void IcebergDelete::FlushDeletes(IcebergTransaction &transaction, ClientContext &context,
                                 IcebergDeleteGlobalState &global_state) const {
	bool write_deletion_vector = table.table_info.table_metadata.iceberg_version >= 3;

	if (!multi_file_list) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("IcebergDelete multi_file_list is NULL"));
	}

	absl::MutexLock guard(global_state.lock);
	for (auto &entry : global_state.deleted_rows) {
		auto &filename = entry.first;
		auto &deleted_rows = entry.second;

		// sort and duplicate eliminate the deletes
		std::set<idx_t> sorted_deletes;
		for (auto &row_idx : deleted_rows) {
			sorted_deletes.insert(row_idx);
		}
		if (sorted_deletes.size() != deleted_rows.size()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("The same row was updated multiple times - this is not (yet) supported in "
			                        "Iceberg. Eliminate duplicate matches prior to running the UPDATE"));
		}
		if (write_deletion_vector) {
			//! Addd the existing delete we're replacing
			auto existing_delete = multi_file_list->GetExistingPositionalDeleteData(filename);
			if (existing_delete) {
				auto &delete_data = *existing_delete;
				PopulateAlteredManifests(global_state.altered_manifests, delete_data);
				delete_data.ToSet(sorted_deletes);
			}
		}

		IcebergDeleteFileInfo delete_file;
		delete_file.data_file_path = filename;
		delete_file.partition_info = multi_file_list->GetScanPlanner().GetPartitionForDataFile(filename);

		auto &fs = FileSystem::GetFileSystem(context);

		const std::string_view file_format = write_deletion_vector ? "puffin" : "parquet";

		auto delete_filename = absl::StrCat(UUID::ToString(UUID::GenerateRandomUUID()), "-deletes.", file_format);
		// Place the delete file in the same directory as the data file it references,
		// so that for partitioned tables it lands in the correct partition folder.
		auto sep = fs.PathSeparator(filename);
		auto last_sep = filename.rfind(sep);
		if (last_sep == std::string::npos) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG("Cannot create valid file path for delete file"));
		}
		delete_file.file_name = fs.JoinPath(std::string_view {filename}.substr(0, last_sep), delete_filename);

		if (!write_deletion_vector) {
			WritePositionalDeleteFile(context, global_state, filename, delete_file, sorted_deletes);
		} else {
			WriteDeletionVectorFile(context, global_state, filename, delete_file, sorted_deletes);
		}
	}
}

partitioned_manifest_entry_map_t IcebergDelete::GenerateDeleteManifestEntries(IcebergDeleteGlobalState &global_state) {
	absl::MutexLock guard(global_state.lock);
	auto &delete_files = global_state.written_files;
	partitioned_manifest_entry_map_t iceberg_delete_files;
	for (auto &delete_entry : delete_files) {
		auto data_file_name = delete_entry.first;
		auto &delete_file = delete_entry.second;

		IcebergManifestEntry manifest_entry;
		manifest_entry.status = IcebergManifestEntryStatusType::ADDED;
		auto &data_file = manifest_entry.data_file;

		// This will only ever be triggered when duckdb-iceberg
		// is built with ICEBERG_ENABLE_EQUALITY_DELETE_WRITES=1
		if (!delete_file.equality_ids.empty()) {
			//! Equality delete: a global delete identified only by the equality field values.
			//! It has no referenced data file, no filename bounds and no partition info.
			data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
			data_file.file_path = delete_file.file_name;
			data_file.file_format = delete_file.file_format;
			data_file.record_count = delete_file.delete_count;
			data_file.file_size_in_bytes = delete_file.file_size_bytes;
			data_file.equality_ids = delete_file.equality_ids;
			//! Record the equality-delete metrics so the file can be pruned safely.
			data_file.lower_bounds = delete_file.lower_bounds;
			data_file.upper_bounds = delete_file.upper_bounds;
			data_file.null_value_counts = delete_file.null_value_counts;
			data_file.nan_value_counts = delete_file.nan_value_counts;
			iceberg_delete_files[delete_file.partition_info.partition_spec_id].push_back(manifest_entry);
			continue;
		}

		data_file.content = IcebergManifestEntryContentType::POSITION_DELETES;
		data_file.file_path = delete_file.file_name;
		data_file.file_format = delete_file.file_format;
		data_file.record_count = delete_file.delete_count;
		data_file.file_size_in_bytes = delete_file.file_size_bytes;
		if (delete_file.content_size_in_bytes.IsValid()) {
			data_file.content_size_in_bytes = delete_file.content_size_in_bytes.GetIndex();
		}
		if (delete_file.content_offset.IsValid()) {
			data_file.content_offset = delete_file.content_offset.GetIndex();
		}

		// set lower and upper bound for the filename column
		data_file.lower_bounds[MultiFileReader::FILENAME_FIELD_ID] = Value::BLOB(data_file_name);
		data_file.upper_bounds[MultiFileReader::FILENAME_FIELD_ID] = Value::BLOB(data_file_name);
		// set referenced_data_file
		data_file.referenced_data_file = data_file_name;
		// copy partition info from the data file being deleted
		auto &partition = delete_file.partition_info;
		data_file.partition_info = partition.fields;
		//! Keyed by the data file's spec, not the table's current one: the values above are expressed in that
		//! spec, and a reader only applies a delete whose partition (spec included) equals the data file's.
		iceberg_delete_files[partition.partition_spec_id].push_back(manifest_entry);
	}
	return iceberg_delete_files;
}

SinkFinalizeType IcebergDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                         OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<IcebergDeleteGlobalState>();

	if (is_equality_delete) {
		//! Ensure the equality-delete file is written even if Sink never ran (e.g. zero matching rows).
		bool should_write = false;
		{
			absl::MutexLock guard(global_state.lock);
			if (!global_state.equality_delete_written) {
				global_state.equality_delete_written = true;
				should_write = true;
			}
		}
		if (should_write) {
			WriteEqualityDeleteFile(context, global_state);
		}
	} else if (global_state.deleted_rows.empty()) {
		// FIXME: replace with get deleted rows
		return SinkFinalizeType::READY;
	}

	auto &iceberg_transaction = IcebergTransaction::Get(context, table.catalog);
	if (!is_equality_delete) {
		// write out the delete rows
		FlushDeletes(iceberg_transaction, context, global_state);
	}

	// write out the new manifest file
	auto &irc_table = table.Cast<IcebergTableSchemaVersion>();

	auto &table_info = irc_table.table_info;
	auto iceberg_delete_files = GenerateDeleteManifestEntries(global_state);

	if (!global_state.written_files.empty()) {
		ApplyTableUpdate(table_info, iceberg_transaction, [&](IcebergTable &tbl) {
			auto &transaction_data = tbl.GetOrCreateTransactionData(iceberg_transaction);
			transaction_data.AddDeleteSnapshot(std::move(iceberg_delete_files),
			                                   std::move(global_state.altered_manifests));
		});
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType IcebergDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                OperatorSourceInput &input) const {
	auto &global_state = sink_state->Cast<IcebergDeleteGlobalState>();
	auto value = Value::BIGINT(NumericCast<int64_t>(global_state.total_deleted_count.load()));
	chunk.data[0].Append(value);
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string IcebergDelete::GetName() const {
	return "ICEBERG_DELETE";
}

InsertionOrderPreservingMap<std::string> IcebergDelete::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

PhysicalOperator &IcebergDelete::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                            IcebergTableSchemaVersion &table, PhysicalOperator &child_plan,
                                            std::vector<idx_t> &&row_id_indexes) {
	auto scan = FindIcebergScan(child_plan);

	optional_ptr<IcebergMultiFileList> multi_file_list;
	if (scan) {
		auto &bind_data = scan->bind_data->Cast<MultiFileBindData>();
		multi_file_list = bind_data.file_list->Cast<IcebergMultiFileList>();
	} else {
		DUCKDB_LOG_DEBUG(context, "Could not find IcebergDelete source. Iceberg Multi File list is empty");
	}

#ifdef ICEBERG_ENABLE_EQUALITY_DELETE_WRITES
	std::vector<IcebergEqualityDeletePredicate> equality_predicates;
	bool is_equality_delete = TryGetEqualityDeletePredicates(context, table, child_plan, equality_predicates);
	return planner.Make<IcebergDelete>(table, multi_file_list, child_plan, std::move(row_id_indexes),
	                                   is_equality_delete, std::move(equality_predicates));
#else
	return planner.Make<IcebergDelete>(table, multi_file_list, child_plan, std::move(row_id_indexes));
#endif
}

PhysicalOperator &IcebergCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                             PhysicalOperator &plan) {
	return PlanDeleteOperation(context, planner, op, plan);
}

PhysicalOperator &IcebergCatalog::PlanDeleteOperation(ClientContext &context, PhysicalPlanGenerator &planner,
                                                      LogicalDelete &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING clause not yet supported for deletion from Iceberg table"));
	}
	auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
	table_entry.PrepareIcebergScanFromEntry(context);

	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	auto &alter = irc_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(table_entry.table_info);
	auto &table_metadata = updated_table.table_metadata;
	auto &schema = table_metadata.GetLatestSchema();
	auto &updated_table_entry = *updated_table.schema_versions[schema.schema_id];

	auto &metadata = updated_table_entry.table_info.table_metadata;
	auto iceberg_version = metadata.iceberg_version;
	if (iceberg_version < 2) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Delete from Iceberg V", metadata.iceberg_version, " tables"));
	}

	std::vector<idx_t> row_id_indexes;
	// we only push 2 columns for positional deletes
	idx_t column_offset = 0;
	if (iceberg_version >= 3) {
		//! The row ids of the table contain the _row_id column, which we're not interested in
		column_offset = 1;
	}
	for (idx_t i = 0; i < 2; i++) {
		auto &bound_ref = op.expressions[column_offset + i]->Cast<BoundReferenceExpression>();
		row_id_indexes.push_back(bound_ref.Index());
	}

	if (!irc_transaction.planning_merge_into) {
		VerifyMergeOnRead(metadata, updated_table_entry.name.GetIdentifierName(), WRITE_DELETE_MODE);
	}

	auto &iceberg_delete =
	    IcebergDelete::PlanDelete(context, planner, updated_table_entry, plan, std::move(row_id_indexes));
	return iceberg_delete;
}

} // namespace duckdb

//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_delete.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/core/deletes/iceberg_delete_data.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

class PhysicalTableScan;
struct IcebergMultiFileList;

struct WrittenColumnInfo {
	WrittenColumnInfo() = default;
	WrittenColumnInfo(LogicalType type_p, int32_t field_id) : type(std::move(type_p)), field_id(field_id) {
	}

	LogicalType type;
	int32_t field_id;
};

//! A single `column = constant` predicate extracted from a DELETE's WHERE clause, used to
//! materialize an Iceberg equality-delete file.
struct IcebergEqualityDeletePredicate {
	//! The Iceberg field-id of the column
	int32_t field_id;
	//! The column name (used both for the parquet column name and its field-id metadata)
	std::string column_name;
	//! The column type
	LogicalType type;
	//! The set of values to delete for this column (cast to `type`). A single value for `col = c`,
	//! multiple for `col IN (c1, c2, ...)` or `col = c1 OR col = c2 OR ...`. The equality-delete rows
	//! are the cross product of every predicate's value set.
	std::vector<Value> values;
};

class IcebergDeleteLocalState : public LocalSinkState {
public:
	std::string current_file_name;
	std::vector<idx_t> file_row_numbers;
};

struct IcebergDeleteFileInfo {
	std::string data_file_path;
	std::string file_name;
	std::string file_format;
	optional_idx footer_size;
	idx_t delete_count;
	idx_t file_size_bytes = 0;
	idx_t pos_max_value;
	idx_t pos_min_value;
	optional_idx content_size_in_bytes;
	optional_idx content_offset;
	//! The partition of the data file this delete targets. A delete file has to be written into a manifest
	//! of that same spec, not the table's current one, or readers can't tell that the two partitions are equal.
	IcebergPartition partition_info;
	//! When non-empty, this is an equality-delete file; holds the field-ids it applies to
	std::vector<int32_t> equality_ids;
	//! Per-field serialized lower/upper bounds of the equality-delete values (field-id -> bound blob).
	irs::containers::NodeHashMap<int32_t, Value> lower_bounds;
	irs::containers::NodeHashMap<int32_t, Value> upper_bounds;
	//! Per-field null/NaN counts used to decide whether bounds can safely prune an equality delete.
	irs::containers::NodeHashMap<int32_t, int64_t> null_value_counts;
	irs::containers::NodeHashMap<int32_t, int64_t> nan_value_counts;
};

class IcebergDeleteGlobalState : public GlobalSinkState {
public:
	explicit IcebergDeleteGlobalState() {
		written_columns["file_path"] = WrittenColumnInfo(LogicalType::VARCHAR, MultiFileReader::FILENAME_FIELD_ID);
		written_columns["pos"] = WrittenColumnInfo(LogicalType::BIGINT, MultiFileReader::ORDINAL_FIELD_ID);
		total_deleted_count = 0;
	}

	absl::Mutex lock;
	irs::containers::NodeHashMap<std::string, IcebergDeleteFileInfo> written_files;
	irs::containers::NodeHashMap<std::string, WrittenColumnInfo> written_columns;
	std::atomic<idx_t> total_deleted_count;
	// data file name -> newly deleted rows.
	irs::containers::NodeHashMap<std::string, std::vector<idx_t>> deleted_rows;
	IcebergManifestDeletes altered_manifests;
	//! Guards the one-time write of the equality-delete file (Sink runs in parallel)
	bool equality_delete_written = false;

	void Flush(IcebergDeleteLocalState &local_state) {
		auto &local_entry = local_state.file_row_numbers;
		if (local_entry.empty()) {
			return;
		}
		absl::MutexLock guard(lock);
		auto &global_entry = deleted_rows[local_state.current_file_name];
		global_entry.insert(global_entry.end(), local_entry.begin(), local_entry.end());
		total_deleted_count += local_entry.size();
		local_entry.clear();
	}

	void FinalFlush(IcebergDeleteLocalState &local_state) {
		Flush(local_state);
	}
};

class IcebergDelete : public PhysicalOperator {
public:
#ifdef ICEBERG_ENABLE_EQUALITY_DELETE_WRITES
	IcebergDelete(PhysicalPlan &physical_plan, IcebergTableSchemaVersion &table,
	              optional_ptr<IcebergMultiFileList> multi_file_list, PhysicalOperator &child,
	              std::vector<idx_t> row_id_indexes, bool is_equality_delete,
	              std::vector<IcebergEqualityDeletePredicate> equality_predicates)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1),
	      is_equality_delete(is_equality_delete), table(table), multi_file_list(multi_file_list),
	      row_id_indexes(std::move(row_id_indexes)), equality_predicates(std::move(equality_predicates)) {
		children.push_back(child);
	}
	//! Whether this delete is written as an Iceberg equality-delete file. Hard-wired to a
	//! `static constexpr false` when the equality-delete write feature is compiled out, so the
	//! dead branches that reference it can never trigger at runtime in shipped builds.
	bool is_equality_delete;
#else
	static constexpr bool is_equality_delete = false;
#endif

	IcebergDelete(PhysicalPlan &physical_plan, IcebergTableSchemaVersion &table,
	              optional_ptr<IcebergMultiFileList> multi_file_list, PhysicalOperator &child,
	              std::vector<idx_t> row_id_indexes);

	//! The table to delete from
	IcebergTableSchemaVersion &table;
	//! MultiFile list of the Iceberg Scan of the table we are deleting from.
	//! May be null when the planner has optimized the
	//! source scan away (e.g. an always-false WHERE clause like `id = NULL`).
	optional_ptr<IcebergMultiFileList> multi_file_list;
	//! The column indexes for the relevant row-id columns
	std::vector<idx_t> row_id_indexes;

	std::vector<IcebergEqualityDeletePredicate> equality_predicates;

public:
	// // Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
	                                    IcebergTableSchemaVersion &table, PhysicalOperator &child_plan,
	                                    std::vector<idx_t> &&row_id_indexes);

	//! Detects whether `child_plan`'s pushed-down filters describe a pure conjunction of equality
	//! predicates, and if so extracts them into `equality_predicates`. Returns false otherwise.
	static bool TryGetEqualityDeletePredicates(ClientContext &context, IcebergTableSchemaVersion &table,
	                                           PhysicalOperator &child_plan,
	                                           std::vector<IcebergEqualityDeletePredicate> &equality_predicates);

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	std::unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	static partitioned_manifest_entry_map_t GenerateDeleteManifestEntries(IcebergDeleteGlobalState &global_state);

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return true;
	}

	std::string GetName() const override;
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;
	void FlushDeletes(IcebergTransaction &transaction, ClientContext &context,
	                  IcebergDeleteGlobalState &global_state) const;

private:
	//! Walk `plan` for the PhysicalTableScan that emits the row-id virtual columns the delete needs.
	static optional_ptr<PhysicalTableScan> FindIcebergScan(PhysicalOperator &plan);
	void WritePositionalDeleteFile(ClientContext &context, IcebergDeleteGlobalState &global_state,
	                               const std::string &filename, IcebergDeleteFileInfo delete_file,
	                               const IcebergDeleteData &deletes) const;
	void WriteDeletionVectorFile(ClientContext &context, IcebergDeleteGlobalState &global_state, const std::string &filename,
	                             IcebergDeleteFileInfo delete_file, IcebergDeleteData &deletes) const;
	//! Writes the Iceberg equality-delete parquet file (one column per equality field, one row of
	//! constants) and records it in `global_state.written_files`.
	void WriteEqualityDeleteFile(ClientContext &context, IcebergDeleteGlobalState &global_state) const;
};

} // namespace duckdb

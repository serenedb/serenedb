//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_insert.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/execution/operator/persistent/physical_copy_to_file.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/common/index_vector.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/core/metadata/partition/iceberg_partition_spec.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"
#include "iresearch/iceberg/execution/operator/iceberg_copy_to_file.hpp"

namespace duckdb {

enum class IcebergInsertVirtualColumns { NONE, WRITE_ROW_ID, WRITE_SEQUENCE_NUMBER, WRITE_ROW_ID_AND_SEQUENCE_NUMBER };

struct IcebergCopyInput {
	//! For a CTAS, IcebergCopyToFile will send the create table request during Pipeline setup and then
	//! Initialize copy options when field id and table location information is known.
	explicit IcebergCopyInput(ClientContext &context, const IcebergTableMetadata &table_metadata,
	                          const IcebergTableSchema &schema, std::unique_ptr<BoundCreateTableInfo> ctas_info = nullptr);

public:
	const IcebergTableMetadata &table_metadata;
	const IcebergTableSchema &schema;
	std::string data_path;
	//! Set of (key, value) options
	identifier_map_t<std::vector<Value>> options;
	//! Partition specification for the table (if partitioned)
	optional_ptr<const IcebergPartitionSpec> partition_spec;
	IcebergInsertVirtualColumns virtual_columns = IcebergInsertVirtualColumns::NONE;
	//! For CREATE TABLE AS: what to create, and (via its `schema`) where.
	std::unique_ptr<BoundCreateTableInfo> ctas_info;
};

struct IcebergCopyOptions {
public:
	IcebergCopyOptions(std::unique_ptr<CopyInfo> info, CopyFunction copy_function);

public:
	std::unique_ptr<CopyInfo> info;
	CopyFunction copy_function;
	std::unique_ptr<FunctionData> bind_data;

	std::string file_path;
	FilenamePattern filename_pattern;
	std::string file_extension;
	CopyOverwriteMode overwrite_mode;
	bool per_thread_output;
	//! default target file size: 512MB, per the Iceberg spec default for write.target-file-size-bytes
	idx_t file_size_bytes = 512ULL * 1024 * 1024;
	//! Row group sizing. DuckDB's parquet copy function ignores the row_group_size(_bytes) copy options;
	//! they are resolved by the COPY binder into these fields on the LogicalCopyToFile instead.
	//! Row groups are flushed when either threshold is hit. Iceberg only defines a byte default
	//! (write.parquet.row-group-size-bytes = 128MB), so we leave batch_size unset unless the table
	//! sets write.parquet.row-group-size - otherwise DuckDB's 122880 row default would always win.
	optional_idx batch_size;
	optional_idx batch_size_bytes = 128ULL * 1024 * 1024;
	CopyFunctionReturnType return_type;

	//! Partitioning
	bool partition_output = false;
	bool write_partition_columns = true;
	bool write_empty_file = true;
	std::vector<idx_t> partition_columns;
	std::vector<BoundOrderByNode> order_columns;
	std::vector<Identifier> names;
	std::vector<LogicalType> expected_types;
	bool partitioned_paths = true;

	//! Set of projection columns to execute prior to inserting (if any)
	std::vector<std::unique_ptr<Expression>> projection_list;
};

class IcebergInsertGlobalState : public GlobalSinkState {
public:
	explicit IcebergInsertGlobalState(ClientContext &context);

public:
	void AddFiles(DataChunk &chunk, const std::string &table_name, const IcebergTableMetadata &table_metadata);

public:
	ClientContext &context;
	absl::Mutex lock;
	std::vector<IcebergManifestEntry> written_files;
	std::atomic<idx_t> insert_count;
};

class IcebergInsert : public PhysicalOperator {
public:
	//! INSERT INTO
	IcebergInsert(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table);
	IcebergInsert(PhysicalPlan &physical_plan, const std::vector<LogicalType> &types, TableCatalogEntry &table);

	//! CREATE TABLE AS. The table itself is created by the IcebergCopyToFile below this insert,
	//! which owns the BoundCreateTableInfo; see `ctas_copy_op`.
	IcebergInsert(PhysicalPlan &physical_plan, LogicalOperator &op);

	//! The table to insert into
	optional_ptr<TableCatalogEntry> table;
	//! When set, this insert is part of an UPDATE: points to the delete operator so Finalize
	//! can call AddUpdateSnapshot instead of AddSnapshot.
	optional_ptr<PhysicalOperator> update_delete_op;
	//! When set, this insert is a CTAS whose table is created lazily by this copy operator (its child).
	//! Sink/Finalize resolve the TableCatalogEntry through it instead of through `table`.
	optional_ptr<IcebergCopyToFile> ctas_copy_op;

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	std::unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	static IcebergCopyToFile &PlanCopyForInsert(ClientContext &context, PhysicalPlanGenerator &planner,
	                                            IcebergCopyInput &copy_input, optional_ptr<PhysicalOperator> plan);
	static IcebergCopyOptions GetCopyOptions(ClientContext &context, const IcebergCopyInput &copy_input);

	static PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
	                                    IcebergTableSchemaVersion &table);
	static std::vector<IcebergManifestEntry> GetInsertManifestEntries(IcebergInsertGlobalState &global_state);
	static void AddWrittenFiles(IcebergInsertGlobalState &global_state, DataChunk &chunk,
	                            optional_ptr<TableCatalogEntry> table);

	//! Resolve the catalog entry this insert is targeting. For INSERT INTO this
	//! is just `this->table`; for CTAS the table is created lazily by the
	//! IcebergCopyToFile below it, so we read it from `ctas_copy_op`.
	optional_ptr<TableCatalogEntry> GetEffectiveTable() const;

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return false;
	}

	std::string GetName() const override;
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

} // namespace duckdb

#include "iresearch/iceberg/execution/scan/iceberg_task_executor.hpp"

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/common/multi_file/multi_file_states.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/iceberg/planning/iceberg_multi_file_reader.hpp"
#include "iresearch/iceberg/function/scan_planning/iceberg_row_filter.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"

namespace duckdb {

IcebergTaskExecutionContext::IcebergTaskExecutionContext(IcebergTableMetadata metadata_p, int32_t schema_id)
    : metadata(std::move(metadata_p)), schema(metadata.GetSchemaFromId(schema_id)) {
}

namespace {

struct IcebergTaskLocalState : public LocalTableFunctionState {
	std::unique_ptr<LocalTableFunctionState> scanner;
	//! Holds the reader's finalized rows, including predicate-only columns, for residual filtering.
	//! After filtering, only the requested output columns are referenced into the result chunk.
	DataChunk chunk;
	std::unique_ptr<ExpressionExecutor> filter;
	SelectionVector selection {STANDARD_VECTOR_SIZE};
};

struct IcebergTaskScanInfo : public TableFunctionInfo {
	std::shared_ptr<IcebergTaskExecutionContext> execution;
	OpenFileInfo file;
	IcebergFileScanTask task;
};

//! The ordinary reader owns mapping and chunk finalization. Only its planner-facing
//! binding and task lookup are replaced for a materialized single-file task.
struct IcebergTaskReader : public IcebergMultiFileReader {
	explicit IcebergTaskReader(std::shared_ptr<TableFunctionInfo> info) : IcebergMultiFileReader(std::move(info)) {
	}

	static std::unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &function) {
		return std::make_unique<IcebergTaskReader>(function.function_info);
	}

	std::shared_ptr<MultiFileList> CreateFileList(ClientContext &, const std::vector<std::string> &, const FileGlobInput &) override {
		auto &info = function_info->Cast<IcebergTaskScanInfo>();
		return std::make_shared<SimpleMultiFileList>(std::vector<OpenFileInfo> {info.file});
	}

	bool Bind(MultiFileOptions &, MultiFileList &, std::vector<LogicalType> &types, std::vector<Identifier> &names,
	          MultiFileReaderBindData &bind) override {
		auto &info = function_info->Cast<IcebergTaskScanInfo>();
		irs::containers::ReserveMore(bind.schema, info.execution->schema.columns.size());
		irs::containers::ReserveMore(names, info.execution->schema.columns.size());
		irs::containers::ReserveMore(types, info.execution->schema.columns.size());
		for (auto &column : info.execution->schema.columns) {
			types.push_back(column->type);
			names.emplace_back(column->name);
			bind.schema.push_back(column->GetMultiFileColumnDefinition());
		}
		QueryResult::DeduplicateColumns(names);
		for (idx_t i = 0; i < names.size(); i++) {
			bind.schema[i].name = names[i];
		}
		bind.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
		return true;
	}

	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind,
	                                      const std::vector<MultiFileColumnDefinition> &columns,
	                                      const std::vector<ColumnIndex> &column_ids, optional_ptr<TableFilterSet> filters,
	                                      ClientContext &context, MultiFileGlobalState &gstate) override {
		auto &info = function_info->Cast<IcebergTaskScanInfo>();
		auto &execution = *info.execution;
		IcebergDeleteExecutionContext delete_context {context, FileSystem::GetFileSystem(context),
		                                              execution.metadata.location, execution.options,
		                                              execution.metadata};
		auto deletes =
		    execution.deletes.ProcessDeletes(delete_context, info.task.original_file_path, info.task.delete_files);
		return InitializeTaskReader(reader_data, bind, columns, column_ids, filters, context, gstate,
		                            execution.metadata.GetSchemas(), execution.metadata.mappings, std::move(deletes),
		                            info.task.partition_constants);
	}
};

} // namespace

IcebergTaskExecutor::IcebergTaskExecutor(ClientContext &context, std::shared_ptr<IcebergTaskExecutionContext> execution,
                                         IcebergFileScanTask task, std::vector<ColumnIndex> column_indexes_p,
                                         std::unique_ptr<Expression> row_filter_p)
    : column_indexes(std::move(column_indexes_p)), row_filter(std::move(row_filter_p)) {
	auto info = std::make_shared<IcebergTaskScanInfo>();
	info->execution = std::move(execution);
	info->file = IcebergMultiFileReader::FileInfo(task.file_path, task.file_format, task.file_size_in_bytes,
	                                              task.first_row_id, task.sequence_number);
	info->task = std::move(task);
	auto &entry = Catalog::GetBuiltinEntry<TableFunctionCatalogEntry>(context, Identifier("parquet_scan"));
	function = *entry.functions.GetFunctionByArguments(context, {LogicalType::VARCHAR});
	function.function_info = info;
	function.get_multi_file_reader = IcebergTaskReader::CreateInstance;
	function.late_materialization = false;
	std::vector<Value> arguments {Value(info->file.path)};
	named_argument_map_t parameters;
	std::vector<LogicalType> input_types;
	std::vector<Identifier> input_names;
	TableFunctionRef ref;
	BoundTableFunction bound_table_function(function);
	TableFunctionBindInput bind_input(arguments, parameters, input_types, input_names, nullptr, nullptr,
	                                  bound_table_function, ref);
	std::vector<LogicalType> types;
	std::vector<Identifier> names;
	bind = function.bind(context, bind_input, types, names);
	irs::containers::ReserveMore(output_columns, column_indexes.size());
	for (idx_t i = 0; i < column_indexes.size(); i++) {
		output_columns.push_back(i);
	}
	if (row_filter) {
		std::vector<ColumnIndex> schema_columns;
		schema_columns.reserve(types.size());
		for (idx_t i = 0; i < types.size(); i++) {
			schema_columns.emplace_back(i);
		}
		bool always_false;
		//! Extract scan filters while column bindings still index the full table schema.
		auto schema_filters = IcebergRowFilter::TableFilters(context, *row_filter, schema_columns, always_false);
		//! Resolve bindings like ColumnBindingResolver: column_indexes maps scan-chunk positions to schema columns.
		//! Append missing predicate columns, then replace schema bindings with references into
		//! IcebergTaskLocalState::chunk. The residual ExpressionExecutor uses these positions; output_columns excludes
		//! the appended columns.
		ExpressionIterator::VisitExpressionClassMutable(
		    row_filter, ExpressionClass::BOUND_COLUMN_REF, [&](std::unique_ptr<Expression> &expr) {
			    auto column = expr->Cast<BoundColumnRefExpression>().Binding().column_index.GetIndex();
			    idx_t index = 0;
			    for (; index < column_indexes.size(); index++) {
				    if (column_indexes[index] == ColumnIndex(column)) {
					    break;
				    }
			    }
			    if (index == column_indexes.size()) {
				    column_indexes.emplace_back(column);
			    }
			    expr = std::make_unique<BoundReferenceExpression>(expr->GetReturnType(), index);
		    });
		//! Remap the extracted filters' target columns to the same scan order for Parquet initialization.
		for (auto &entry : schema_filters) {
			for (idx_t i = 0; i < column_indexes.size(); i++) {
				if (column_indexes[i] == ColumnIndex(entry.GetIndex().GetIndex())) {
					filters.PushFilter(ProjectionIndex(i), entry.TakeFilter());
					break;
				}
			}
		}
	}
	irs::containers::ReserveMore(scan_types, column_indexes.size());
	for (auto &column : column_indexes) {
		scan_types.push_back(types[column.GetPrimaryIndex()]);
	}
	TableFunctionInitInput init(bind.get(), column_indexes, {}, &filters);
	global = function.init_global(context, init);
}

IcebergTaskExecutor::~IcebergTaskExecutor() = default;

std::unique_ptr<LocalTableFunctionState> IcebergTaskExecutor::InitializeLocal(ExecutionContext &context) {
	auto result = std::make_unique<IcebergTaskLocalState>();
	TableFunctionInitInput init(bind.get(), column_indexes, {}, &filters);
	result->scanner = function.init_local(context, init, global.get());
	result->chunk.Initialize(context.client, scan_types);
	if (row_filter) {
		result->filter = std::make_unique<ExpressionExecutor>(context.client, *row_filter);
	}
	return std::move(result);
}

bool IcebergTaskExecutor::Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) {
	auto &state = local.Cast<IcebergTaskLocalState>();
	output.Reset();
	TableFunctionInput input(bind.get(), state.scanner.get(), global.get());
	while (true) {
		context.InterruptCheck();
		state.chunk.Reset();
		function.function(context, input, state.chunk);
		if (state.chunk.size() == 0) {
			return false;
		}
		if (state.filter) {
			auto count = state.filter->SelectExpression(state.chunk, state.selection);
			if (!count) {
				continue;
			}
			state.chunk.Slice(state.selection, count);
		}
		output.ReferenceColumns(state.chunk, output_columns);
		return true;
	}
}

} // namespace duckdb

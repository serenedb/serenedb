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

#pragma once

#include <absl/synchronization/mutex.h>

#include <list>
#include <span>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/remote/iceberg/planning/equality_delete_fast_filter.hpp"
#include "server/remote/iceberg/planning/metadata_io/manifest_reader.hpp"
#include "server/remote/iceberg/planning/multi_file_list.hpp"
#include "server/session/result/batched_data_collection.hpp"

namespace duckdb {

struct IcebergEqualityDeleteReadColumn {
  int32_t field_id;
  idx_t expression_index;
  LogicalType type;
};

struct IcebergEqualityDeleteReadState {
  explicit IcebergEqualityDeleteReadState(
    std::vector<IcebergEqualityDeleteReadColumn> columns_p)
    : columns(std::move(columns_p)) {
    irs::containers::ReserveMore(types, columns.size());
    for (idx_t i = 0; i < columns.size(); i++) {
      field_indexes.emplace(columns[i].field_id, i);
      types.push_back(columns[i].type);
    }
  }

  std::vector<IcebergEqualityDeleteReadColumn> columns;
  std::vector<LogicalType> types;
  irs::containers::FlatHashMap<int32_t, idx_t> field_indexes;
  std::unique_ptr<Expression> expression;
  std::shared_ptr<const IcebergEqualityDeleteFastFilter> fast_filter;
};

struct IcebergMultiFileReaderGlobalState : public MultiFileReaderGlobalState {
 public:
  explicit IcebergMultiFileReaderGlobalState(const MultiFileList& file_list_p);
  ~IcebergMultiFileReaderGlobalState() override;

  void CacheEqualityDeleteReadState(
    idx_t file_list_idx, IcebergEqualityDeleteReadState&& read_state) {
    absl::MutexLock guard(equality_delete_read_state_lock);
    if (!equality_delete_read_states
           .try_emplace(file_list_idx, std::move(read_state))
           .second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Equality-delete state was initialized twice for file-list index ",
          file_list_idx));
    }
  }

  const IcebergEqualityDeleteReadState& GetEqualityDeleteReadState(
    idx_t file_list_idx) const {
    absl::MutexLock guard(equality_delete_read_state_lock);
    auto entry = equality_delete_read_states.find(file_list_idx);
    if (entry == equality_delete_read_states.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Equality-delete state was not initialized for file-list index ",
          file_list_idx));
    }
    return entry->second;
  }

  IcebergEqualityDeleteFastFilter::BuildResult
  GetOrCreateEqualityDeleteFastFilter(
    std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
      delete_files,
    const IcebergEqualityDeleteReadState& read_state,
    const std::set<int32_t>& local_field_ids, ClientContext& context,
    Allocator& allocator);

 private:
  mutable absl::Mutex equality_delete_read_state_lock;
  //! References to the values remain stable while other files are initialized
  //! in parallel.
  irs::TrackedNodeHashMap<idx_t, IcebergEqualityDeleteReadState>
    equality_delete_read_states;
  IcebergEqualityDeleteFastFilterCache equality_delete_fast_filter_cache;
};

struct IcebergMultiFileReader : public MultiFileReader {
 public:
  static constexpr column_t COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER =
    UINT64_C(10000000000000000000);

 public:
  IcebergMultiFileReader(std::shared_ptr<TableFunctionInfo> function_info);

 public:
  static std::unique_ptr<MultiFileReader> CreateInstance(
    const BoundTableFunction& table) {
    return std::make_unique<IcebergMultiFileReader>(table.function_info);
  }
  static OpenFileInfo FileInfo(const std::string& path,
                               const std::string& format, int64_t size,
                               std::optional<int64_t> first_row_id,
                               std::optional<int64_t> sequence_number);
  static std::vector<PartitionStatistics> IcebergGetPartitionStats(
    ClientContext& context, GetPartitionStatsInput& input);

 public:
  std::shared_ptr<MultiFileList> CreateFileList(
    ClientContext& context, const std::vector<std::string>& paths,
    const FileGlobInput& glob_input) override;
  std::unique_ptr<MultiFileList> ComplexFilterPushdown(
    ClientContext& context, MultiFileList& files,
    const MultiFileOptions& options, MultiFilePushdownInfo& info,
    std::vector<std::unique_ptr<Expression>>& filters) final;
  std::unique_ptr<MultiFileList> DynamicFilterPushdown(
    const MultiFileList& files,
    MultiFileDynamicPushdownInfo& pushdown_info) final;
  std::unique_ptr<NodeStatistics> GetCardinality(
    const MultiFileList& files) final;
  bool Bind(MultiFileOptions& options, MultiFileList& files,
            std::vector<LogicalType>& return_types,
            std::vector<Identifier>& names,
            MultiFileReaderBindData& bind_data) override;
  void BindOptions(MultiFileOptions& options, MultiFileList& files,
                   std::vector<LogicalType>& return_types,
                   std::vector<Identifier>& names,
                   MultiFileReaderBindData& bind_data) override;
  std::unique_ptr<MultiFileReaderGlobalState> InitializeGlobalState(
    ClientContext& context, const MultiFileOptions& file_options,
    const MultiFileReaderBindData& bind_data, const MultiFileList& file_list,
    std::span<const MultiFileColumnDefinition> global_columns,
    const std::vector<ColumnIndex>& global_column_ids) override {
    return std::make_unique<IcebergMultiFileReaderGlobalState>(file_list);
  }
  ReaderInitializeType InitializeReader(
    MultiFileReaderData& reader_data, const MultiFileBindData& bind_data,
    const std::vector<MultiFileColumnDefinition>& global_columns,
    const std::vector<ColumnIndex>& global_column_ids,
    optional_ptr<TableFilterSet> table_filters, ClientContext& context,
    MultiFileGlobalState& gstate) override;
  void FinalizeBind(
    MultiFileReaderData& reader_data, const MultiFileOptions& file_options,
    const MultiFileReaderBindData& options,
    std::span<const MultiFileColumnDefinition> global_columns,
    std::span<const ColumnIndex> global_column_ids, ClientContext& context,
    optional_ptr<MultiFileReaderGlobalState> global_state) override;
  void FinalizeChunk(
    ClientContext& context, const MultiFileBindData& bind_data,
    BaseFileReader& reader, const MultiFileReaderData& reader_data,
    DataChunk& input_chunk, DataChunk& output_chunk,
    ExpressionExecutor& executor,
    optional_ptr<MultiFileReaderGlobalState> global_state) override;
  bool ParseOption(const Identifier& key, const Value& val,
                   MultiFileOptions& options, ClientContext& context) override;

  MultiFileReaderVirtualColumnBinding GetVirtualColumnExpression(
    ClientContext& context, MultiFileReaderData& reader_data,
    std::span<const MultiFileColumnDefinition> local_columns,
    const idx_t column_id, const LogicalType& type,
    MultiFileLocalIndex local_idx) override;

 protected:
  ReaderInitializeType InitializeTaskReader(
    MultiFileReaderData& reader_data, const MultiFileBindData& bind_data,
    const std::vector<MultiFileColumnDefinition>& global_columns,
    const std::vector<ColumnIndex>& global_column_ids,
    optional_ptr<TableFilterSet> table_filters, ClientContext& context,
    MultiFileGlobalState& gstate, const IcebergTableMetadataSchemas& schemas,
    std::span<const IcebergFieldMapping> mappings,
    IcebergDeletePlan delete_plan,
    const irs::containers::FlatHashMap<int32_t, Value>& partition_constants);

 private:
  static std::unique_ptr<Expression> CreateEqualityDeleteExpression(
    std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
      delete_files,
    std::span<const MultiFileColumnDefinition> local_columns,
    const IcebergEqualityDeleteReadState& read_state,
    const std::vector<bool>& accelerated_files);
  static std::vector<IcebergEqualityDeleteReadColumn> AddEqualityDeleteColumns(
    const IcebergTableMetadataSchemas& schemas,
    std::span<const std::reference_wrapper<const IcebergEqualityDeleteFile>>
      delete_files,
    std::vector<MultiFileColumnDefinition>& scan_columns,
    std::vector<ColumnIndex>& scan_column_ids, MultiFileReaderData& reader_data,
    ClientContext& context);
  static IcebergEqualityDeleteReadColumn AddEqualityDeleteColumn(
    const IcebergTableMetadataSchemas& schemas, int32_t field_id,
    std::vector<MultiFileColumnDefinition>& scan_columns,
    std::vector<ColumnIndex>& scan_column_ids, MultiFileReaderData& reader_data,
    ClientContext& context);
  static void ApplyPartitionConstants(
    const irs::containers::FlatHashMap<int32_t, Value>& constants,
    MultiFileReaderData& reader_data,
    std::span<const MultiFileColumnDefinition> global_columns,
    std::span<const ColumnIndex> global_column_ids);

 public:
  std::shared_ptr<TableFunctionInfo> function_info;

 private:
  std::unique_ptr<MultiFileColumnDefinition> row_id_column;
  std::unique_ptr<MultiFileColumnDefinition>
    last_updated_sequence_number_column;
};

}  // namespace duckdb

////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <iresearch/planner/table_filter_set.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "connector/file_manifest.hpp"
#include "connector/index_source_view.hpp"

namespace duckdb {

struct MultiFileOptions;

}  // namespace duckdb
namespace sdb::connector {

class NativeIndexSource final : public ViewIndexSourceBase {
 public:
  NativeIndexSource(duckdb::ClientContext& context, ViewFastPath fast_path,
                    const search::FileManifest* file_manifest,
                    std::string index_name, const LookupColumns& columns,
                    duckdb::TableFilterSet* pushed_filters);

  duckdb::idx_t Materialize(duckdb::ClientContext& context, duckdb::Vector& pk,
                            duckdb::idx_t count,
                            duckdb::DataChunk& output) final;

 private:
  struct AskedColumn {
    std::string_view name;
    const duckdb::MultiFileColumnDefinition* field = nullptr;
  };

  struct ReadColumn {
    duckdb::idx_t column;
    AskedColumn source;
    std::unique_ptr<duckdb::ExpressionFilter> filter;
  };

  struct FileConstant {
    duckdb::idx_t column;
    std::optional<std::string> partition;
    std::optional<int32_t> partition_field;
    std::unique_ptr<duckdb::ExpressionFilter> filter;
  };

  struct RowNumber {
    duckdb::idx_t column;
    std::unique_ptr<duckdb::ExpressionFilter> filter;
    std::unique_ptr<duckdb::TableFilterState> filter_state;
  };

  struct FileConstants {
    std::vector<duckdb::Value> values;
    bool match = true;
  };

  void ListFiles(duckdb::ClientContext& context,
                 const search::FileManifest& manifest);
  duckdb::MultiFileOptions FindFileOptions(
    duckdb::ClientContext& context, std::span<const AskedColumn> columns) const;
  void ListColumns(duckdb::ClientContext& context, const LookupColumns& columns,
                   const duckdb::TableFilterSet* filters);
  // Drops the filters of non-lookup slots (e.g. the score) that have no source
  // column -- forwarding those to the reader mismatches column types.
  std::unique_ptr<duckdb::ExpressionFilter> FilterOf(
    duckdb::ClientContext& context, const duckdb::TableFilterSet* filters,
    duckdb::idx_t column) const;
  void BindFiles(duckdb::ClientContext& context, duckdb::idx_t hit);
  std::shared_ptr<IcebergFilesInfo> FieldsToRead() const;
  bool HasDerivedColumns() const noexcept {
    return !_file_constants.empty() || _row_number;
  }
  const FileConstants& ConstantsOf(duckdb::ClientContext& context,
                                   duckdb::idx_t file);
  void SelectFileKeys(duckdb::ClientContext& context, duckdb::Vector& pk,
                      duckdb::idx_t count);
  void FillDerivedColumns(duckdb::ClientContext& context, duckdb::idx_t rows);

  duckdb::idx_t Lookup(duckdb::ClientContext& context);

  std::string _index_name;
  std::unique_ptr<duckdb::LogicalGet> _source;
  duckdb::TableFunction _lookup;
  std::unique_ptr<duckdb::GlobalTableFunctionState> _global;
  std::unique_ptr<duckdb::LocalTableFunctionState> _local;
  // Lookup-column filters forwarded to the underlying reader (parquet row-group
  // pruning + native FilterSelection); the lookup scan compacts to survivors.
  // Null when none.
  std::unique_ptr<duckdb::TableFilterSet> _pushed_filters;
  std::vector<ReadColumn> _lookup_columns;
  std::vector<FileConstant> _file_constants;
  std::optional<RowNumber> _row_number;
  const search::IcebergTableColumns* _table = nullptr;
  std::vector<const search::FileManifestEntry*> _files;
  irs::containers::FlatHashMap<uint64_t, duckdb::idx_t> _file_positions;
  irs::containers::FlatHashMap<duckdb::idx_t, FileConstants> _constants;
  duckdb::DataChunk _keys;
  duckdb::DataChunk _lookup_target;
  std::vector<duckdb::idx_t> _selected;
  std::vector<duckdb::idx_t> _key_files;
  std::vector<int64_t> _key_rows;
};

}  // namespace sdb::connector

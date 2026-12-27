////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>

#include "iresearch/common/multi_file/multi_file_reader.hpp"

namespace duckdb {

struct ResultColumnMapping;
struct ColumnMapper;

//! Evaluates a TableFilter against a concrete constant Value. Returns true iff
//! the filter matches.
bool EvaluateTableFilterAgainstConstant(ClientContext& context,
                                        const TableFilter& filter,
                                        const Value& constant);

class MultiFileColumnMapper {
 public:
  MultiFileColumnMapper(
    ClientContext& context, MultiFileReader& multi_file_reader,
    MultiFileReaderData& reader_data,
    std::span<const MultiFileColumnDefinition> global_columns,
    std::span<const ColumnIndex> global_column_ids,
    optional_ptr<TableFilterSet> filters, MultiFileList& multi_file_list,
    const virtual_column_map_t& virtual_columns);

 public:
  ReaderInitializeType CreateMapping(MultiFileColumnMappingMode mapping_mode);

  void ThrowColumnNotFoundError(const std::string& global_column_name) const;

 private:
  ResultColumnMapping CreateColumnMapping(
    MultiFileColumnMappingMode mapping_mode);
  ResultColumnMapping CreateColumnMappingByMapper(const ColumnMapper& mapper);

  std::unique_ptr<TableFilterSet> CreateFilters(
    std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>>&
      filters,
    ResultColumnMapping& mapping);
  ReaderInitializeType EvaluateConstantFilters(
    ResultColumnMapping& mapping,
    std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>>&
      remaining_filters);
  Value GetConstantValue(MultiFileGlobalIndex global_index);
  bool EvaluateFilterAgainstConstant(const TableFilter& filter,
                                     const Value& constant);

 private:
  ClientContext& context;
  MultiFileReader& multi_file_reader;
  MultiFileList& multi_file_list;
  MultiFileReaderData& reader_data;
  std::span<const MultiFileColumnDefinition> global_columns;
  std::span<const ColumnIndex> global_column_ids;
  optional_ptr<TableFilterSet> global_filters;
  const virtual_column_map_t& virtual_columns;
};

}  // namespace duckdb

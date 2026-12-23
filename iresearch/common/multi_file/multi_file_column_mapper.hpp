//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/multi_file_column_mapper.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/multi_file/multi_file_reader.hpp"

namespace duckdb {
struct ResultColumnMapping;
struct ColumnMapper;

//! Evaluates a TableFilter against a concrete constant Value. Returns true iff the filter matches.
bool EvaluateTableFilterAgainstConstant(ClientContext &context, const TableFilter &filter, const Value &constant);

class FileColumnNames {
public:
	explicit FileColumnNames(const std::vector<MultiFileColumnDefinition> &file_columns,
	                         optional_ptr<const std::vector<MultiFileColumnDefinition>> read_columns = nullptr);

	MultiFileLocalIndex Find(const auto &name) {
		const auto column = _file_columns.Find(name, NameCase::Any);
		if (!column) {
			return MultiFileLocalIndex();
		}
		return column->first == name || !IsRead(column->first) ? column->second : MultiFileLocalIndex();
	}

private:
	bool IsRead(const Identifier &name);

	QueryNames<MultiFileLocalIndex> _file_columns;
	optional_ptr<const std::vector<MultiFileColumnDefinition>> _read_columns;
	identifier_set_t _read_names;
};

class MultiFileColumnMapper {
public:
	MultiFileColumnMapper(ClientContext &context, MultiFileReader &multi_file_reader, MultiFileReaderData &reader_data,
	                      const std::vector<MultiFileColumnDefinition> &global_columns,
	                      const std::vector<ColumnIndex> &global_column_ids, optional_ptr<TableFilterSet> filters,
	                      MultiFileList &multi_file_list, const virtual_column_map_t &virtual_columns);

public:
	ReaderInitializeType CreateMapping(MultiFileColumnMappingMode mapping_mode);

	void ThrowColumnNotFoundError(const std::string &global_column_name) const;

private:
	ResultColumnMapping CreateColumnMapping(MultiFileColumnMappingMode mapping_mode);
	ResultColumnMapping CreateColumnMappingByMapper(const ColumnMapper &mapper);

	std::unique_ptr<TableFilterSet> CreateFilters(std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>> &filters,
	                                         ResultColumnMapping &mapping);
	ReaderInitializeType EvaluateConstantFilters(ResultColumnMapping &mapping,
	                                             std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>> &remaining_filters);
	Value GetConstantValue(MultiFileGlobalIndex global_index);
	bool EvaluateFilterAgainstConstant(const TableFilter &filter, const Value &constant);

private:
	ClientContext &context;
	MultiFileReader &multi_file_reader;
	MultiFileList &multi_file_list;
	MultiFileReaderData &reader_data;
	const std::vector<MultiFileColumnDefinition> &global_columns;
	const std::vector<ColumnIndex> &global_column_ids;
	optional_ptr<TableFilterSet> global_filters;
	const virtual_column_map_t &virtual_columns;
};

} // namespace duckdb

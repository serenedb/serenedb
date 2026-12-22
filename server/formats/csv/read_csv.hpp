//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/read_csv.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_handle.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_scanner.hpp"

namespace duckdb {

class ReadCSV {
public:
	static std::unique_ptr<CSVFileHandle> OpenCSV(const OpenFileInfo &file, const CSVReaderOptions &options,
	                                         ClientContext &context);
};

struct BaseCSVData : public TableFunctionData {
	//! The CSV reader options
	CSVReaderOptions options;
	//! Offsets for generated columns
	idx_t filename_col_idx {};
	idx_t hive_partition_col_idx {};

	void Finalize() {
		Validate(options);
	}
	static void Validate(CSVReaderOptions &options);
};

struct ColumnInfo {
	ColumnInfo() {
	}
	ColumnInfo(std::vector<std::string> names_p, std::vector<LogicalType> types_p) {
		names = std::move(names_p);
		types = std::move(types_p);
	}
	void Serialize(Serializer &serializer) const;
	static ColumnInfo Deserialize(Deserializer &deserializer);

	std::vector<std::string> names;
	std::vector<LogicalType> types;
};

struct ReadCSVData : public BaseCSVData {
	ReadCSVData();
	//! If the sql types from the file were manually set
	std::vector<bool> manually_set;
	//! The buffer manager (if any): this is used when automatic detection is used during binding.
	//! In this case, some CSV buffers have already been read and can be reused.
	std::shared_ptr<CSVBufferManager> buffer_manager;
	//! The CSV schema, in case there is a unified schema that all files must read
	CSVSchema csv_schema;
};

struct SerializedCSVReaderOptions {
	SerializedCSVReaderOptions() = default;
	SerializedCSVReaderOptions(CSVOption<char> single_byte_delimiter, const CSVOption<std::string> &multi_byte_delimiter);

	CSVReaderOptions options;
	MultiFileOptions file_options;

	void Serialize(Serializer &serializer) const;
	static SerializedCSVReaderOptions Deserialize(Deserializer &deserializer);
};

struct SerializedReadCSVData {
	std::vector<std::string> files;
	std::vector<LogicalType> csv_types;
	std::vector<std::string> csv_names;
	std::vector<LogicalType> return_types;
	std::vector<std::string> return_names;
	idx_t filename_col_idx;
	SerializedCSVReaderOptions options;
	MultiFileReaderBindData reader_bind;
	std::vector<ColumnInfo> column_info;

	void Serialize(Serializer &serializer) const;
	static SerializedReadCSVData Deserialize(Deserializer &deserializer);
};

struct CSVCopyFunction {
	static void RegisterFunction(BuiltinFunctions &set);
};

struct ReadCSVTableFunction {
	static TableFunction GetFunction();
	static TableFunction GetAutoFunction();
	//! The CSV reader that reads a single file - this is what the multi-file CSV reader wraps
	static TableFunction GetSingleFileFunction();
	//! The single-file CSV reader wrapped into a multi-file function
	static TableFunction GetMultiFileFunction(Identifier name);
	static void ReadCSVAddNamedParameters(TableFunction &table_function);
	static void RegisterFunction(BuiltinFunctions &set);
};

} // namespace duckdb

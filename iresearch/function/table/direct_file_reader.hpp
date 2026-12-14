
//===----------------------------------------------------------------------===//
//                         DuckDB
//
// direct_file_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/multi_file/base_file_reader.hpp"

namespace duckdb {

class DirectFileReader : public BaseFileReader {
public:
	explicit DirectFileReader(OpenFileInfo file_p, const LogicalType &type);
	~DirectFileReader() override;

public:
	std::unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, const Identifier &name) override;

	bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
	                       LocalTableFunctionState &lstate) override;
	AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &global_state,
	                 LocalTableFunctionState &local_state, DataChunk &chunk,
	                 optional_ptr<const InterruptState> interrupt_state) override;
	void Lookup(ClientContext &context, GlobalTableFunctionState &global_state, LocalTableFunctionState &local_state,
	            std::span<const int64_t> rows, std::span<idx_t> survivors, DataChunk &chunk) override;
	void FinishFile(ClientContext &context, GlobalTableFunctionState &gstate) override;
	double GetProgressInFile(ClientContext &context) override;

	void AddVirtualColumn(column_t virtual_column_id) override;

	std::string GetReaderType() const override {
		return "File";
	};

private:
	std::atomic<bool> done;
	LogicalType type;
};

} // namespace duckdb

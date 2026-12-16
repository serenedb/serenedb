//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_text_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/postgres_result_reader.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_result.hpp"

namespace duckdb {

struct PostgresTextReader : public PostgresResultReader {
	explicit PostgresTextReader(ClientContext &context, PostgresConnection &con, const std::vector<column_t> &column_ids,
	                            const PostgresBindData &bind_data);
	~PostgresTextReader() override;

public:
	void BeginCopy(ClientContext &context, const std::string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	void Reset();
	void ConvertVector(Vector &source, Vector &target, const PostgresType &postgres_type, idx_t count);
	void ConvertList(Vector &source, Vector &target, const PostgresType &postgres_type, idx_t count);
	void ConvertStruct(Vector &source, Vector &target, const PostgresType &postgres_type, idx_t count);
	void ConvertCTID(Vector &source, Vector &target, idx_t count);
	void ConvertBlob(Vector &source, Vector &target, idx_t count);

private:
	ClientContext &context;
	DataChunk scan_chunk;
	std::unique_ptr<PostgresResult> result;
	idx_t row_offset = 0;
};

} // namespace duckdb

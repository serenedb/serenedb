//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_binary_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/postgres_binary_parser.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/postgres_result_reader.hpp"
#include "iresearch/postgres/postgres_connection.hpp"

namespace duckdb {

struct PostgresBinaryReader : public PostgresResultReader {
	explicit PostgresBinaryReader(PostgresConnection &con, const std::vector<column_t> &column_ids,
	                              const PostgresBindData &bind_data);
	~PostgresBinaryReader() override;

public:
	void BeginCopy(ClientContext &context, const std::string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	bool FetchNextBuffer();
	void FreeBuffer();

private:
	PostgresBinaryParser parser;
	data_ptr_t buffer = nullptr;
};

//! Parameterized SELECTs cannot ride COPY (postgres forbids $n there); this
//! reader executes them via PQexecParams with BINARY results and feeds the
//! cells to the shared binary parser by repackaging them into COPY tuple
//! framing.
struct PostgresParamBinaryReader : public PostgresResultReader {
	explicit PostgresParamBinaryReader(PostgresConnection &con, const std::vector<column_t> &column_ids,
	                                   const PostgresBindData &bind_data);

public:
	void BeginCopy(ClientContext &context, const std::string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	PostgresBinaryParser parser;
	std::vector<char> buffer;
};

} // namespace duckdb

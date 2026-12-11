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
	explicit PostgresBinaryReader(PostgresConnection &con, const vector<column_t> &column_ids,
	                              const PostgresBindData &bind_data);
	~PostgresBinaryReader() override;

public:
	void BeginCopy(ClientContext &context, const string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	bool FetchNextBuffer();

private:
	PostgresBinaryParser parser;
};

//! Parameterized SELECTs cannot ride COPY (postgres forbids $n there); this
//! reader executes them with BINARY results and feeds the rows to the shared
//! binary parser: a DataRow carries the same framing as a COPY tuple.
struct PostgresParamBinaryReader : public PostgresResultReader {
	explicit PostgresParamBinaryReader(PostgresConnection &con, const vector<column_t> &column_ids,
	                                   const PostgresBindData &bind_data);

public:
	void BeginCopy(ClientContext &context, const string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	PostgresBinaryParser parser;
	unique_ptr<PostgresResult> result;
};

} // namespace duckdb

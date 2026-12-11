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

struct PostgresQueryBinaryReader : public PostgresResultReader {
	explicit PostgresQueryBinaryReader(PostgresConnection &con, const vector<column_t> &column_ids,
	                                   const PostgresBindData &bind_data);

public:
	void BeginCopy(ClientContext &context, const string &sql) override;
	PostgresReadResult Read(DataChunk &result) override;

private:
	PostgresBinaryParser parser;
	unique_ptr<PostgresResult> result;
};

} // namespace duckdb

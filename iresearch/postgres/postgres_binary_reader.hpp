//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_binary_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/message_buffer.hpp"
#include "iresearch/pg/binary_copy_decoder.hpp"
#include "iresearch/pg/copy_batch_builder.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_result_reader.hpp"

namespace duckdb {

struct PostgresBinaryReader : public PostgresResultReader {
	PostgresBinaryReader(ClientContext &context, PostgresConnection &con, const std::vector<column_t> &column_ids,
	                     const PostgresBindData &bind_data, const std::vector<LogicalType> &output_types);
	~PostgresBinaryReader() override;

public:
	void BeginCopy(ClientContext &context, const std::string &sql) override;
	PostgresReadResult Read(DataChunk &output) override;

private:
	bool NextBatch(idx_t rows_left);
	std::string_view SkipHeader(std::string_view piece);
	void Detach();

	irs::pg::BinaryCopyDecoder decoder;
	PostgresPadding padding;
	std::optional<irs::pg::CopyBatchBuilder> builder;
	std::unique_ptr<irs::pg::CopyBatch> batch;
	message::ChunkPool chunks;
	message::Chain retained;
	std::string header;
	size_t extension = 0;
	bool types_checked = false;
	bool attached = false;
	bool ended = false;
};

struct PostgresRowsReader : public PostgresResultReader {
	PostgresRowsReader(ClientContext &context, PostgresConnection &con, const std::vector<column_t> &column_ids,
	                   const PostgresBindData &bind_data, const std::vector<LogicalType> &output_types,
	                   irs::pg::VarFormat format);

public:
	void BeginCopy(ClientContext &context, const std::string &sql) override;
	PostgresReadResult Read(DataChunk &output) override;

private:
	PostgresRowDecoder decoder;
	PostgresPadding padding;
	irs::pg::VarFormat format;
	std::unique_ptr<PostgresResult> result;
	idx_t row = 0;
};

} // namespace duckdb

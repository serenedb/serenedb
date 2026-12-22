//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_result_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/database/engine.hpp"
#include "server/session/client_context.hpp"
#include "server/network/pg/client.hpp"
#include "server/formats/values/deserialize.hpp"
#include "server/remote/postgres/utils.hpp"

namespace duckdb {
class PostgresConnection;
struct PostgresBindData;

enum class PostgresReadResult { FINISHED, HAVE_MORE_TUPLES };

class PostgresPadding {
public:
	explicit PostgresPadding(std::vector<const PostgresType *> types);

	void Trim(DataChunk &output, idx_t begin, idx_t end) const;

private:
	std::vector<const PostgresType *> types;
};

class PostgresRowDecoder {
public:
	PostgresRowDecoder(ClientContext &context, const std::vector<LogicalType> &types, irs::pg::VarFormat format,
	                   const PostgresTypeConfig &config);

	template <class ROW_OF>
	void Decode(const irs::pg::Result &result, idx_t first, idx_t count, ROW_OF &&row_of, DataChunk &output,
	            idx_t at) {
		for (idx_t column = 0; column < decoders.size(); column++) {
			for (idx_t i = 0; i < count; i++) {
				const auto row = row_of(i);
				fields[i] = result.IsNull(row, first + column) ? std::string_view() : result.Value(row, first + column);
			}
			DecodeColumn(column, count, output.data[column], at);
		}
	}

private:
	void DecodeColumn(idx_t column, idx_t count, Vector &output, idx_t at);

	std::vector<irs::pg::DeserializationFunction<irs::pg::ColumnSink>> decoders;
	irs::pg::DeserializeContext context;
	std::vector<std::string_view> fields;
	std::vector<uint64_t> failed;
	irs::pg::VarFormat format;
};

struct PostgresResultReader {
	explicit PostgresResultReader(PostgresConnection &con_p, const std::vector<column_t> &column_ids,
	                              const PostgresBindData &bind_data)
	    : con(con_p), column_ids(column_ids), bind_data(bind_data) {
	}
	virtual ~PostgresResultReader() = default;

	PostgresConnection &GetConn() {
		return con;
	}

public:
	virtual void BeginCopy(ClientContext &context, const std::string &sql) = 0;
	virtual PostgresReadResult Read(DataChunk &result) = 0;

protected:
	PostgresConnection &con;
	const std::vector<column_t> &column_ids;
	const PostgresBindData &bind_data;
};

} // namespace duckdb

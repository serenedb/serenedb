#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/postgres/postgres_binary_reader.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"

namespace duckdb {

PostgresBinaryReader::PostgresBinaryReader(PostgresConnection &con_p, const vector<column_t> &column_ids,
                                           const PostgresBindData &bind_data)
    : PostgresResultReader(con_p, column_ids, bind_data),
      parser(bind_data.types, bind_data.postgres_types, bind_data.type_config) {
}

PostgresBinaryReader::~PostgresBinaryReader() = default;

void PostgresBinaryReader::BeginCopy(ClientContext &context, const string &sql) {
	con.BeginCopyFrom(context, sql);
	if (!FetchNextBuffer()) {
		throw IOException("Failed to fetch header for COPY \"%s\"", sql);
	}
	parser.CheckHeader();
}

PostgresReadResult PostgresBinaryReader::Read(DataChunk &output) {
	while (output.size() < STANDARD_VECTOR_SIZE) {
		if (parser.ReadChunk(output, column_ids)) {
			return PostgresReadResult::HAVE_MORE_TUPLES;
		}
		if (!FetchNextBuffer()) {
			return PostgresReadResult::FINISHED;
		}
	}
	return PostgresReadResult::HAVE_MORE_TUPLES;
}

bool PostgresBinaryReader::FetchNextBuffer() {
	auto &conn = con.GetConn();
	std::string_view data;
	auto status = conn.NextCopyData(data, irs::pg::kNoWait);
	if (status == irs::pg::CopyStatus::Pending) {
		TaskScheduler::BlockingScope blocking;
		status = conn.NextCopyData(data, irs::pg::kForever);
	}
	if (status == irs::pg::CopyStatus::Done) {
		return false;
	}
	if (status != irs::pg::CopyStatus::Data) {
		throw IOException("Failed to read binary COPY data from Postgres: %s", conn.ErrorText());
	}
	if (data.size() < sizeof(int16_t)) {
		throw IOException("Unable to read binary COPY data from Postgres: message too short");
	}
	parser.SetBuffer(data_ptr_cast(const_cast<char *>(data.data())), data.size());
	return true;
}

PostgresQueryBinaryReader::PostgresQueryBinaryReader(PostgresConnection &con_p, const vector<column_t> &column_ids,
                                                     const PostgresBindData &bind_data)
    : PostgresResultReader(con_p, column_ids, bind_data),
      parser(bind_data.types, bind_data.postgres_types, bind_data.type_config) {
}

void PostgresQueryBinaryReader::BeginCopy(ClientContext &context, const string &sql) {
	result = con.Query(context, sql, bind_data.params, /*result_format=*/1);
	const auto rows = result->result.RowData();
	parser.SetBuffer(data_ptr_cast(const_cast<char *>(rows.data())), rows.size());
}

PostgresReadResult PostgresQueryBinaryReader::Read(DataChunk &output) {
	if (parser.ReadChunk(output, column_ids)) {
		return PostgresReadResult::HAVE_MORE_TUPLES;
	}
	return PostgresReadResult::FINISHED;
}

} // namespace duckdb

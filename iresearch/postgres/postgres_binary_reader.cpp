#include "iresearch/postgres/postgres_binary_reader.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/pg/copy_binary.hpp"
#include "iresearch/pg/input_error.hpp"
#include "iresearch/pg/types/logical.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/utils/pg/errcodes.hpp"

namespace duckdb {

namespace {

constexpr size_t BINARY_BATCH_BYTES = 256 << 10;
constexpr size_t POOLED_CHUNKS = 4;

std::vector<LogicalType> CopyTypes(const std::vector<column_t> &column_ids, const PostgresBindData &bind_data,
                              const std::vector<LogicalType> &output_types) {
	std::vector<LogicalType> types;
	types.reserve(column_ids.size());
	for (idx_t i = 0; i < column_ids.size(); i++) {
		if (column_ids[i] != COLUMN_IDENTIFIER_ROW_ID) {
			types.push_back(bind_data.types[column_ids[i]]);
		} else if (bind_data.table_name.empty()) {
			types.push_back(output_types[i]);
		} else {
			types.push_back(irs::pg::TID());
		}
	}
	return types;
}

bool HasPadding(const PostgresType &type) {
	if (type.info == PostgresTypeAnnotation::FIXED_LENGTH_CHAR) {
		return true;
	}
	for (auto &child : type.children) {
		if (HasPadding(child)) {
			return true;
		}
	}
	return false;
}

void TrimPadding(Vector &vector, const PostgresType &type, idx_t begin, idx_t end) {
	switch (vector.GetType().id()) {
	case LogicalTypeId::VARCHAR: {
		if (type.info != PostgresTypeAnnotation::FIXED_LENGTH_CHAR) {
			return;
		}
		auto strings = FlatVector::GetDataMutable<string_t>(vector);
		auto &validity = FlatVector::Validity(vector);
		for (idx_t i = begin; i < end; i++) {
			if (!validity.RowIsValid(i)) {
				continue;
			}
			const auto *data = strings[i].GetData();
			auto size = strings[i].GetSize();
			const auto full = size;
			while (size > 0 && data[size - 1] == ' ') {
				size--;
			}
			if (size != full) {
				strings[i] = string_t(data, UnsafeNumericCast<uint32_t>(size));
			}
		}
		return;
	}
	case LogicalTypeId::LIST:
		if (!type.children.empty()) {
			TrimPadding(ListVector::GetChildMutable(vector), type.children[0], 0, ListVector::GetListSize(vector));
		}
		return;
	case LogicalTypeId::STRUCT: {
		auto &entries = StructVector::GetEntries(vector);
		for (idx_t i = 0; i < std::min<idx_t>(entries.size(), type.children.size()); i++) {
			TrimPadding(entries[i], type.children[i], begin, end);
		}
		return;
	}
	default:
		return;
	}
}

std::vector<const PostgresType *> PaddedColumns(const std::vector<column_t> &column_ids, const PostgresBindData &bind_data) {
	std::vector<const PostgresType *> types;
	types.reserve(column_ids.size());
	for (auto column_id : column_ids) {
		types.push_back(column_id < bind_data.postgres_types.size() ? &bind_data.postgres_types[column_id] : nullptr);
	}
	return types;
}

void ForgetDefinition(ClientContext &context, const LogicalType &type) {
	if (TypeVisitor::Contains(type, LogicalTypeId::ENUM) || TypeVisitor::Contains(type, LogicalTypeId::STRUCT)) {
		PostgresClearCacheFunction::ClearPostgresCaches(context);
	}
}

std::vector<column_t> Positions(idx_t count) {
	std::vector<column_t> positions(count);
	for (idx_t i = 0; i < count; i++) {
		positions[i] = i;
	}
	return positions;
}

} // namespace

PostgresPadding::PostgresPadding(std::vector<const PostgresType *> types_p) : types(std::move(types_p)) {
	for (auto &type : types) {
		if (type && !HasPadding(*type)) {
			type = nullptr;
		}
	}
	if (std::all_of(types.begin(), types.end(), [](const PostgresType *type) { return !type; })) {
		types.clear();
	}
}

void PostgresPadding::Trim(DataChunk &output, idx_t begin, idx_t end) const {
	for (idx_t column = 0; column < types.size(); column++) {
		if (types[column]) {
			TrimPadding(output.data[column], *types[column], begin, end);
		}
	}
}

PostgresRowDecoder::PostgresRowDecoder(ClientContext &context, const std::vector<LogicalType> &types,
                                       irs::pg::VarFormat format_p, const PostgresTypeConfig &config)
    : fields(STANDARD_VECTOR_SIZE), failed(STANDARD_VECTOR_SIZE / 64), format(format_p) {
	decoders.reserve(types.size());
	for (auto &type : types) {
		decoders.push_back(irs::pg::GetDeserialization<irs::pg::ColumnSink>(type, format));
	}
	irs::pg::FillDeserializeContext(context, this->context);
	this->context.numeric_nan_as_null = config.numeric_nan_as_null;
}

void PostgresRowDecoder::DecodeColumn(idx_t column, idx_t count, Vector &output, idx_t at) {
	const auto failed_row =
	    irs::pg::DecodeFields(decoders[column], context, {fields.data(), count}, output, at, failed);
	if (failed_row == count) {
		return;
	}
	ForgetDefinition(*context.client, output.GetType());
	if (context.column_error) {
		std::rethrow_exception(context.column_error);
	}
	if (format == irs::pg::VarFormat::Text) {
		std::rethrow_exception(
		    irs::pg::InputError(*context.client, output.GetType(), fields[failed_row], context.column_failure));
	}
	std::rethrow_exception(irs::pg::SqlError(ERRCODE_INVALID_BINARY_REPRESENTATION, "incorrect binary data format"));
}

PostgresBinaryReader::PostgresBinaryReader(ClientContext &context, PostgresConnection &con_p,
                                           const std::vector<column_t> &column_ids, const PostgresBindData &bind_data,
                                           const std::vector<LogicalType> &output_types)
    : PostgresResultReader(con_p, column_ids, bind_data),
      decoder(context, CopyTypes(column_ids, bind_data, output_types), Positions(column_ids.size())),
      padding(PaddedColumns(column_ids, bind_data)), chunks(POOLED_CHUNKS) {
	decoder.Context().numeric_nan_as_null = bind_data.type_config.numeric_nan_as_null;
	auto &conn = con_p.GetConn();
	if (conn.Parameter("client_encoding") == "UTF8" && conn.Parameter("server_encoding") != "SQL_ASCII") {
		decoder.TrustText();
	}
}

PostgresBinaryReader::~PostgresBinaryReader() {
	Detach();
}

void PostgresBinaryReader::Detach() {
	if (!attached) {
		return;
	}
	attached = false;
	auto &conn = con.GetConn();
	conn.RetainConsumed(nullptr);
	conn.UsePool(nullptr);
}

void PostgresBinaryReader::BeginCopy(ClientContext &context, const std::string &sql) {
	Detach();
	decoder.Stop();
	batch.reset();
	retained = {};
	header.clear();
	extension = 0;
	ended = false;
	builder.emplace(irs::pg::CopyBatchFormat::Binary, BINARY_BATCH_BYTES);
	builder->ExpectFields(column_ids.size());
	const auto copy = absl::StrCat("COPY (", sql, R"() TO STDOUT (FORMAT "binary");)");
	auto &conn = con.GetConn();
	irs::pg::Result described;
	const auto start = std::chrono::steady_clock::now();
	const bool ok = types_checked ? conn.StartCopyOut(copy) : conn.StartCopyOut(sql, copy, described);
	PostgresConnection::LogQuery(context, copy, start);
	if (!ok) {
		PostgresConnection::ThrowRefused(
		    context, conn.Error().errcode, absl::StrCat("Failed to prepare COPY \"", copy, "\": ", conn.ErrorText()));
	}
	if (!types_checked) {
		bind_data.CheckTypes(context, con, column_ids, described.Fields());
		types_checked = true;
	}
	conn.UsePool(&chunks);
	conn.RetainConsumed(&retained);
	attached = true;
}

std::string_view PostgresBinaryReader::SkipHeader(std::string_view piece) {
	const auto size = irs::pg::kPgCopyHeader.size();
	if (header.size() < size) {
		const auto take = std::min(piece.size(), size - header.size());
		header.append(piece.data(), take);
		piece.remove_prefix(take);
		if (header.size() < size) {
			return {};
		}
		extension = irs::pg::BinaryCopyHeaderExtension(header);
	}
	const auto skip = std::min(piece.size(), extension);
	extension -= skip;
	piece.remove_prefix(skip);
	return piece;
}

bool PostgresBinaryReader::NextBatch(idx_t rows_left) {
	auto &conn = con.GetConn();
	while (!ended && !builder->Ready()) {
		if (header.size() == irs::pg::kPgCopyHeader.size() && extension == 0 &&
		    conn.TakeCopyRows([&](std::string_view row) {
			    builder->Feed(row, true);
			    return !builder->Ready();
		    }) != 0) {
			continue;
		}
		std::string_view piece;
		auto status = conn.NextCopyPiece(piece, irs::pg::kNoWait);
		if (status == irs::pg::CopyStatus::Pending) {
			if (builder->HasRows()) {
				break;
			}
			status = conn.NextCopyPiece(piece, irs::pg::kForever, rows_left);
		}
		if (status == irs::pg::CopyStatus::Data) {
			builder->Feed(SkipHeader(piece), true);
			continue;
		}
		if (status != irs::pg::CopyStatus::Done) {
			throw IOException("Failed to read binary COPY data from Postgres: %s", conn.ErrorText());
		}
		if (header.size() < irs::pg::kPgCopyHeader.size() || extension != 0) {
			throw IOException("Unable to read binary COPY data from Postgres: invalid header");
		}
		builder->Finish();
		ended = true;
		Detach();
	}
	batch = builder->Take();
	return batch != nullptr;
}

PostgresReadResult PostgresBinaryReader::Read(DataChunk &output) {
	idx_t row = output.size();
	for (;;) {
		if (decoder.Active() && !decoder.Exhausted()) {
			const auto begin = row;
			row = decoder.Parse(output, row);
			output.SetChildCardinality(row);
			if (decoder.Failed()) {
				const auto &failure = decoder.Error();
				if (failure.column != irs::pg::kNoColumn) {
					ForgetDefinition(*decoder.Context().client, output.data[failure.column].GetType());
				}
				std::rethrow_exception(failure.error);
			}
			padding.Trim(output, begin, row);
			if (row == STANDARD_VECTOR_SIZE) {
				return PostgresReadResult::HAVE_MORE_TUPLES;
			}
			continue;
		}
		if (decoder.Active()) {
			decoder.Stop();
			batch.reset();
			chunks.Give(std::move(retained));
		}
		if (!NextBatch(STANDARD_VECTOR_SIZE - row)) {
			return PostgresReadResult::FINISHED;
		}
		decoder.Start(*batch);
	}
}

PostgresRowsReader::PostgresRowsReader(ClientContext &context, PostgresConnection &con_p,
                                       const std::vector<column_t> &column_ids, const PostgresBindData &bind_data,
                                       const std::vector<LogicalType> &output_types, irs::pg::VarFormat format_p)
    : PostgresResultReader(con_p, column_ids, bind_data),
      decoder(context, CopyTypes(column_ids, bind_data, output_types), format_p, bind_data.type_config),
      padding(PaddedColumns(column_ids, bind_data)), format(format_p) {
}

void PostgresRowsReader::BeginCopy(ClientContext &context, const std::string &sql) {
	std::string error;
	result = con.TryQuery(context, absl::StrCat(sql, ";"), &error, bind_data.params,
	                      format == irs::pg::VarFormat::Binary ? 1 : 0);
	if (!result) {
		PostgresConnection::ThrowRefused(context, con.GetConn().Error().errcode, error);
	}
	bind_data.CheckTypes(context, con, column_ids, result->result.Fields());
	row = 0;
}

PostgresReadResult PostgresRowsReader::Read(DataChunk &output) {
	const auto &rows = result->result;
	const auto at = output.size();
	const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE - at, rows.Rows() - row);
	decoder.Decode(rows, 0, count, [&](idx_t i) { return row + i; }, output, at);
	padding.Trim(output, at, at + count);
	row += count;
	output.SetChildCardinality(at + count);
	return row == rows.Rows() ? PostgresReadResult::FINISHED : PostgresReadResult::HAVE_MORE_TUPLES;
}

} // namespace duckdb

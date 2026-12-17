#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cstring>

#include "iresearch/common/types/geometry_crs.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/pg/copy_binary.hpp"
#include "iresearch/pg/protocol.hpp"
#include "iresearch/pg/serialize.hpp"
#include "iresearch/postgres/postgres_connection.hpp"

namespace duckdb {

PostgresCopyState::PostgresCopyState() = default;

PostgresCopyState::~PostgresCopyState() = default;

void PostgresCopyState::Initialize(ClientContext &context) {
	Value replacement_value;
	if (!context.TryGetCurrentSetting("pg_null_byte_replacement", replacement_value)) {
		return;
	}
	if (replacement_value.IsNull()) {
		return;
	}
	auto replacement_str = StringValue::Get(replacement_value);
	for (const auto c : replacement_str) {
		if (c == '\0') {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("NULL byte replacement string cannot contain NULL values"));
		}
	}
	has_null_byte_replacement = true;
	null_byte_replacement = std::move(replacement_str);
}

void PostgresConnection::BeginCopyTo(ClientContext &context, PostgresCopyState &state, PostgresCopyFormat format,
                                     const std::string &schema_name, const std::string &table_name,
                                     const std::vector<std::string> &column_names) {
	state.Initialize(context);
	state.format = format;
	const auto format_options = [&]() -> std::string_view {
		switch (state.format) {
		case PostgresCopyFormat::BINARY:
			return "BINARY)";
		case PostgresCopyFormat::TEXT:
			return "TEXT)";
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported type for postgres copy format"));
		}
	}();
	const auto query = absl::StrCat(
	    "COPY ", schema_name.empty() ? std::string() : PostgresUtils::WriteIdentifier(schema_name),
	    schema_name.empty() ? "" : ".", PostgresUtils::WriteIdentifier(table_name), " ", column_names.empty() ? "" : "(",
	    absl::StrJoin(column_names, ", ",
	                  [](std::string *out, const std::string &column_name) {
		                  absl::StrAppend(out, PostgresUtils::WriteIdentifier(column_name));
	                  }),
	    column_names.empty() ? "" : ") ", "FROM STDIN (FORMAT ", format_options);
	state.serializer.reset();
	state.srids.clear();
	state.wire.Destroy();
	state.context = std::make_unique<irs::pg::SerializationContext>();
	irs::pg::FillContext(context, *state.context);
	if (state.format == PostgresCopyFormat::TEXT) {
		irs::pg::SetCopyText(*state.context, '\t', "\\N");
	}
	state.header = state.format == PostgresCopyFormat::BINARY;
	auto start = std::chrono::steady_clock::now();
	const bool ok = GetConn().StartCopyIn(query);
	LogQuery(context, query, start);
	if (!ok) {
		THROW_SQL_ERROR(ERR_CODE(GetConn().Error().errcode),
		                ERR_MSG("Failed to prepare COPY \"", query, "\": ", GetConn().ErrorText()));
	}
}

namespace {

void ReplaceNullBytes(const PostgresCopyState &state, Vector &vector, idx_t count) {
	switch (vector.GetType().id()) {
	case LogicalTypeId::VARCHAR: {
		auto strings = FlatVector::GetDataMutable<string_t>(vector);
		auto &validity = FlatVector::Validity(vector);
		for (idx_t i = 0; i < count; i++) {
			if (!validity.RowIsValid(i)) {
				continue;
			}
			const auto value = strings[i];
			const std::string_view text {value.GetData(), value.GetSize()};
			if (text.find('\0') == std::string_view::npos) {
				continue;
			}
			if (!state.has_null_byte_replacement) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
				                ERR_MSG("Attempting to write a VARCHAR value with a NULL-byte. Postgres does not "
				                        "support NULL-bytes in VARCHAR values.\n* SET pg_null_byte_replacement='' "
				                        "to remove NULL bytes or replace them with another character"));
			}
			std::string replaced;
			for (const auto c : text) {
				if (c == '\0') {
					replaced += state.null_byte_replacement;
				} else {
					replaced += c;
				}
			}
			strings[i] = StringVector::AddString(vector, replaced);
		}
		break;
	}
	case LogicalTypeId::LIST:
		ReplaceNullBytes(state, ListVector::GetChildMutable(vector), ListVector::GetListSize(vector));
		break;
	case LogicalTypeId::STRUCT:
		for (auto &child : StructVector::GetEntries(vector)) {
			ReplaceNullBytes(state, child, count);
		}
		break;
	default:
		break;
	}
}

int32_t GeometrySrid(const LogicalType &type) {
	if (type.id() != LogicalTypeId::GEOMETRY || !GeoType::HasCRS(type)) {
		return 0;
	}
	auto &id = GeoType::GetCRS(type).GetIdentifier();
	const auto colon = id.find(':');
	int32_t srid = 0;
	if (colon == std::string::npos || !absl::SimpleAtoi(std::string_view(id).substr(colon + 1), &srid)) {
		return 0;
	}
	return srid;
}

void GeometryToEwkb(Vector &input, Vector &result, idx_t count, int32_t srid) {
	constexpr uint32_t SRID_FLAG = 0x20000000;
	UnaryExecutor::Execute<string_t, string_t>(input, result, count, [&](string_t wkb) {
		const auto size = wkb.GetSize();
		if (size < 5) {
			return StringVector::AddStringOrBlob(result, wkb);
		}
		const auto *data = wkb.GetData();
		auto ewkb = StringVector::EmptyString(result, size + sizeof(int32_t));
		auto *out = ewkb.GetDataWriteable();
		out[0] = data[0];
		uint32_t type;
		std::memcpy(&type, data + 1, sizeof(type));
		type |= SRID_FLAG;
		std::memcpy(out + 1, &type, sizeof(type));
		std::memcpy(out + 5, &srid, sizeof(srid));
		std::memcpy(out + 9, data + 5, size - 5);
		ewkb.Finalize();
		return ewkb;
	});
}

} // namespace

void PostgresConnection::CopyChunk(ClientContext &context, PostgresCopyState &state, DataChunk &chunk) {
	chunk.Flatten();
	for (auto &column : chunk.data) {
		ReplaceNullBytes(state, column, chunk.size());
	}
	auto &conn = GetConn();
	if (!state.serializer) {
		const bool binary = state.format == PostgresCopyFormat::BINARY;
		auto types = chunk.GetTypes();
		bool ewkb = false;
		for (auto &type : types) {
			state.srids.push_back(binary ? GeometrySrid(type) : 0);
			if (state.srids.back() != 0) {
				type = LogicalType::BLOB;
				ewkb = true;
			}
		}
		if (ewkb) {
			state.wire.Initialize(Allocator::DefaultAllocator(), types);
		} else {
			state.srids.clear();
		}
		const std::vector<irs::pg::VarFormat> formats(
		    types.size(), binary ? irs::pg::VarFormat::Binary : irs::pg::VarFormat::CopyText);
		const auto remote = binary ? std::span<const irs::pg::RemoteType>(state.remote_types)
		                           : std::span<const irs::pg::RemoteType>();
		state.serializer = std::make_unique<irs::pg::ChunkSerializer>(types, formats, *state.context, remote);
	}
	DataChunk *rows = &chunk;
	if (!state.srids.empty()) {
		state.wire.Reset();
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			if (state.srids[c] != 0) {
				GeometryToEwkb(chunk.data[c], state.wire.data[c], chunk.size(), state.srids[c]);
			} else {
				state.wire.data[c].Reference(chunk.data[c]);
			}
		}
		state.wire.SetCardinalityUnsafe(chunk.size());
		rows = &state.wire;
	}
	irs::pg::RowShape shape {.group_tag = PQ_MSG_COPY_DATA};
	if (state.format == PostgresCopyFormat::BINARY) {
		shape.field_count = true;
		shape.first = std::exchange(state.header, false) ? irs::pg::kPgCopyHeader : std::string_view();
	} else {
		shape.delimited = true;
		shape.after = state.context->copy_newline;
	}
	state.serializer->Write(conn.SendBuffer(), *state.context, *rows, 0, rows->size(), shape);
	if (!conn.FlushBacklog()) {
		THROW_SQL_ERROR(ERR_CODE(conn.Error().errcode), ERR_MSG("Error during COPY data: ", conn.ErrorText()));
	}
}

void PostgresConnection::FinishCopyTo(PostgresCopyState &state) {
	auto &conn = GetConn();
	if (state.format == PostgresCopyFormat::BINARY) {
		std::string trailer;
		if (state.header) {
			trailer = std::string(irs::pg::kPgCopyHeader);
		}
		char end[sizeof(int16_t)];
		absl::big_endian::Store16(end, static_cast<uint16_t>(irs::pg::kPgCopyTrailer));
		trailer.append(end, sizeof(end));
		if (!conn.PutCopyData(trailer)) {
			THROW_SQL_ERROR(ERR_CODE(conn.Error().errcode), ERR_MSG("Error during COPY data: ", conn.ErrorText()));
		}
	}
	state.serializer.reset();
	state.context.reset();
	if (!conn.EndCopyIn(nullptr)) {
		THROW_SQL_ERROR(ERR_CODE(conn.Error().errcode), ERR_MSG("Failed to copy data: ", conn.ErrorText()));
	}
}

} // namespace duckdb

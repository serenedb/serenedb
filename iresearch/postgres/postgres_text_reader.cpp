#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/postgres/postgres_text_reader.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"

namespace duckdb {

PostgresTextReader::PostgresTextReader(ClientContext &context, PostgresConnection &con_p,
                                       const std::vector<column_t> &column_ids, const PostgresBindData &bind_data)
    : PostgresResultReader(con_p, column_ids, bind_data), context(context) {
}

PostgresTextReader::~PostgresTextReader() {
	Reset();
}

void PostgresTextReader::BeginCopy(ClientContext &context, const std::string &sql) {
	result = con.Query(context, sql, bind_data.params);
	row_offset = 0;
}

struct PostgresListParser {
	PostgresListParser() : capacity(STANDARD_VECTOR_SIZE), size(0), vector(LogicalType::VARCHAR, capacity) {
	}

	void Initialize() {
	}

	void AddString(const std::string &str, bool &quoted) {
		if (size >= capacity) {
			vector.Reserve(capacity * 2);
			capacity *= 2;
		}
		if (!quoted && str == "NULL") {
			FlatVector::SetNull(vector, size, true);
		} else {
			FlatVector::GetDataMutable<string_t>(vector)[size] = StringVector::AddStringOrBlob(vector, str);
		}
		size++;
		quoted = false;
	}

	void Finish() {
	}

	idx_t capacity;
	idx_t size;
	Vector vector;
};

struct PostgresStructParser {
	PostgresStructParser(ClientContext &context, idx_t child_count, idx_t row_count) {
		std::vector<LogicalType> child_varchar_types;
		for (idx_t c = 0; c < child_count; c++) {
			child_varchar_types.push_back(LogicalType::VARCHAR);
		}

		data.Initialize(context, child_varchar_types, row_count);
	}

	void Initialize() {
		column_offset = 0;
	}

	void AddString(const std::string &str, bool &quoted) {
		if (column_offset >= data.ColumnCount()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
			                ERR_MSG("Too many columns in data for parsing struct - string ", str, " - expected ",
			                        data.ColumnCount()));
		}
		auto &col = data.data[column_offset];
		if (!quoted && str == "NULL") {
			FlatVector::SetNull(col, row_offset, true);
		} else {
			FlatVector::GetDataMutable<string_t>(col)[row_offset] = StringVector::AddStringOrBlob(col, str);
		}
		column_offset++;
	}

	void Finish() {
		if (column_offset != data.ColumnCount()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
			                ERR_MSG("Missing columns in data for parsing struct - expected ", data.ColumnCount(),
			                        " but got ", column_offset));
		}
		row_offset++;
	}

	DataChunk data;
	idx_t column_offset = 0;
	idx_t row_offset = 0;
};

struct PostgresCTIDParser {
	PostgresCTIDParser() {
	}

	void Initialize() {
	}

	void AddString(const std::string &str, bool &quoted) {
		values.push_back(StringUtil::ToUnsigned(str));
	}

	void Finish() {
		if (values.size() != 2) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
			                ERR_MSG("CTID mismatch - expected (page_index, row_in_page)"));
		}
	}

	std::vector<idx_t> values;
};

template <class T>
void ParsePostgresNested(T &parser, string_t list, char start, char end) {
	auto str = list.GetData();
	auto size = list.GetSize();
	if (size == 0 || str[0] != start || str[size - 1] != end) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
		                ERR_MSG("Invalid Postgres list - expected ", std::string_view(&start, 1), "...",
		                        std::string_view(&end, 1), " - got ", list.AsView()));
	}
	parser.Initialize();
	bool quoted = false;
	bool was_quoted = false;
	std::vector<char> delims;
	std::string current_string;
	for (idx_t i = 1; i < size - 1; i++) {
		auto c = str[i];
		if (quoted) {
			switch (c) {
			case '"':
				quoted = false;
				break;
			case '\\':
				// escape - directly add the next character to the string
				if (i + 1 < size) {
					current_string += str[i + 1];
				}
				// skip the next character
				i++;
				break;
			default:
				current_string += c;
				break;
			}
			continue;
		}
		switch (c) {
		case '{':
			delims.push_back('}');
			current_string += c;
			break;
		case '(':
			delims.push_back(')');
			current_string += c;
			break;
		case '}':
		case ')':
			if (delims.empty() || delims.back() != c) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
				                ERR_MSG("Failed to convert list ", list.AsView(), " - mismatch in brackets"));
			}
			delims.pop_back();
			current_string += c;
			break;
		case '"':
			quoted = true;
			was_quoted = true;
			break;
		case ',':
			if (!delims.empty()) {
				// in a nested struct
				current_string += c;
				break;
			}
			// next element
			if (!current_string.empty() || was_quoted) {
				parser.AddString(current_string, was_quoted);
			}
			current_string.clear();
			break;
		default:
			current_string += c;
		}
	}
	if (!current_string.empty() || was_quoted) {
		parser.AddString(current_string, was_quoted);
	}
	parser.Finish();
}

void ParsePostgresList(PostgresListParser &list_parser, string_t list) {
	ParsePostgresNested(list_parser, list, '{', '}');
}

void ParsePostgresStruct(PostgresStructParser &struct_parser, string_t list) {
	ParsePostgresNested(struct_parser, list, '(', ')');
}

void ParsePostgresCTID(PostgresCTIDParser &ctid_parser, string_t list) {
	ParsePostgresNested(ctid_parser, list, '(', ')');
}

void PostgresTextReader::ConvertList(Vector &source, Vector &target, const PostgresType &postgres_type, idx_t count) {
	// lists have the format {1, 2, 3}
	UnifiedVectorFormat vdata;
	source.ToUnifiedFormat(vdata);

	auto strings = UnifiedVectorFormat::GetData<string_t>(vdata);
	auto list_data = FlatVector::GetDataMutable<list_entry_t>(target);

	PostgresListParser list_parser;
	for (idx_t i = 0; i < count; i++) {
		if (!vdata.validity.RowIsValid(i)) {
			// NULL value - skip
			FlatVector::SetNull(target, i, true);
			continue;
		}
		list_data[i].offset = list_parser.size;
		ParsePostgresList(list_parser, strings[i]);
		list_data[i].length = list_parser.size - list_data[i].offset;
	}
	if (list_parser.size > 0) {
		auto &target_child = ListVector::GetChildMutable(target);
		ListVector::Reserve(target, list_parser.size);
		ConvertVector(list_parser.vector, target_child,
		              postgres_type.children.empty() ? PostgresType() : postgres_type.children[0], list_parser.size);
	}
	ListVector::SetListSize(target, list_parser.size);
}

void PostgresTextReader::ConvertStruct(Vector &source, Vector &target, const PostgresType &postgres_type, idx_t count) {
	// structs have the format (1, 2, 3)
	UnifiedVectorFormat vdata;
	source.ToUnifiedFormat(vdata);
	auto strings = UnifiedVectorFormat::GetData<string_t>(vdata);
	auto &children = StructVector::GetEntries(target);

	PostgresStructParser struct_parser(context, children.size(), count);
	for (idx_t i = 0; i < count; i++) {
		if (!vdata.validity.RowIsValid(i)) {
			// NULL value - skip
			FlatVector::SetNull(target, i, true);
			for (idx_t c = 0; c < children.size(); c++) {
				FlatVector::SetNull(struct_parser.data.data[c], i, true);
			}
			continue;
		}
		ParsePostgresStruct(struct_parser, strings[i]);
	}
	for (idx_t c = 0; c < children.size(); c++) {
		ConvertVector(struct_parser.data.data[c], children[c],
		              c >= postgres_type.children.size() ? PostgresType() : postgres_type.children[c], count);
	}
}

void PostgresTextReader::ConvertCTID(Vector &source, Vector &target, idx_t count) {
	// ctids have the format (page_index, row_in_page)
	UnifiedVectorFormat vdata;
	source.ToUnifiedFormat(vdata);
	auto strings = UnifiedVectorFormat::GetData<string_t>(vdata);
	if (target.GetType().id() == LogicalTypeId::STRUCT) {
		// ctid projected as STRUCT{block_number, tuple_offset}
		auto &entries = StructVector::GetEntries(target);
		auto blocks = FlatVector::GetDataMutable<uint32_t>(entries[0]);
		auto offsets = FlatVector::GetDataMutable<uint16_t>(entries[1]);
		for (idx_t i = 0; i < count; i++) {
			if (!vdata.validity.RowIsValid(i)) {
				FlatVector::SetNull(target, i, true);
				continue;
			}
			PostgresCTIDParser ctid_parser;
			ParsePostgresCTID(ctid_parser, strings[i]);
			blocks[i] = NumericCast<uint32_t>(ctid_parser.values[0]);
			offsets[i] = NumericCast<uint16_t>(ctid_parser.values[1]);
		}
		return;
	}
	auto result = FlatVector::GetDataMutable<int64_t>(target);

	for (idx_t i = 0; i < count; i++) {
		if (!vdata.validity.RowIsValid(i)) {
			// NULL value - skip
			FlatVector::SetNull(target, i, true);
			continue;
		}
		PostgresCTIDParser ctid_parser;
		ParsePostgresCTID(ctid_parser, strings[i]);
		auto page_index = ctid_parser.values[0];
		auto row_in_page = ctid_parser.values[1];
		result[i] = NumericCast<int64_t>((page_index << 16LL) + row_in_page);
	}
}

void PostgresTextReader::ConvertBlob(Vector &source, Vector &target, idx_t count) {
	// ctids have the format (page_index, row_in_page)
	UnifiedVectorFormat vdata;
	source.ToUnifiedFormat(vdata);
	auto strings = UnifiedVectorFormat::GetData<string_t>(vdata);
	auto result = FlatVector::GetDataMutable<string_t>(target);

	for (idx_t i = 0; i < count; i++) {
		if (!vdata.validity.RowIsValid(i)) {
			// NULL value - skip
			FlatVector::SetNull(target, i, true);
			continue;
		}
		auto blob_str = strings[i];
		auto str = blob_str.GetData();
		auto size = blob_str.GetSize();
		if (size < 2 || str[0] != '\\' || str[1] != 'x') {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
			                ERR_MSG("Incorrect blob format - expected \\x... for blob"));
		}
		if (size % 2 != 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Blob size must be modulo 2 (\\xAA)"));
		}
		std::string result_blob;
		for (idx_t i = 2; i < size; i += 2) {
			int byte_a = Blob::HEX_MAP[static_cast<uint8_t>(str[i])];
			int byte_b = Blob::HEX_MAP[static_cast<uint8_t>(str[i + 1])];
			result_blob += UnsafeNumericCast<data_t>((byte_a << 4) + byte_b);
		}
		result[i] = StringVector::AddStringOrBlob(target, result_blob);
	}
}

static void ConvertGeometry(Vector &source, Vector &target, idx_t count) {
	// Geometry is encoded in HEXWKB format

	UnifiedVectorFormat vdata;
	source.ToUnifiedFormat(vdata);
	const auto strings = UnifiedVectorFormat::GetData<string_t>(vdata);
	const auto result = FlatVector::GetDataMutable<string_t>(target);

	std::string result_blob;

	for (idx_t out_idx = 0; out_idx < count; out_idx++) {
		const auto row_idx = vdata.sel->get_index(out_idx);

		if (!vdata.validity.RowIsValid(row_idx)) {
			// NULL value - skip
			FlatVector::SetNull(target, row_idx, true);
			continue;
		}
		auto blob_str = strings[row_idx];
		const auto data = blob_str.GetData();
		const auto size = blob_str.GetSize();
		if (size % 2 != 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION), ERR_MSG("Blob size must be modulo 2 (\\xAA)"));
		}

		// Reset buffer
		result_blob.clear();

		// Decode the HEX string into binary data
		for (idx_t i = 0; i < size; i += 2) {
			int byte_a = Blob::HEX_MAP[static_cast<uint8_t>(data[i])];
			int byte_b = Blob::HEX_MAP[static_cast<uint8_t>(data[i + 1])];
			if (byte_a == -1 || byte_b == -1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
				                ERR_MSG("Invalid character in HEX WKB string: '", std::string_view(data + i, 2), "'"));
			}

			result_blob += UnsafeNumericCast<data_t>((byte_a << 4) + byte_b);
		}

		// Finally convert from WKB (which will handle big-endian format too)
		if (!Geometry::FromBinary(result_blob, result[out_idx], StringVector::GetStringHeap(target), true)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
			                ERR_MSG("Failed to parse geometry from WKB - invalid format"));
		}
	}
}

void PostgresTextReader::ConvertVector(Vector &source, Vector &target, const PostgresType &postgres_type, idx_t count) {
	if (source.GetType().id() != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Source needs to be VARCHAR"));
	}
	if (postgres_type.info == PostgresTypeAnnotation::CTID) {
		ConvertCTID(source, target, count);
		return;
	}
	switch (target.GetType().id()) {
	case LogicalTypeId::LIST:
		ConvertList(source, target, postgres_type, count);
		break;
	case LogicalTypeId::STRUCT:
		ConvertStruct(source, target, postgres_type, count);
		break;
	case LogicalTypeId::BLOB:
		ConvertBlob(source, target, count);
		break;
	case LogicalTypeId::GEOMETRY:
		ConvertGeometry(source, target, count);
		break;
	default:
		VectorOperations::Cast(context, source, target, count);
	}
}

PostgresReadResult PostgresTextReader::Read(DataChunk &output) {
	if (!result) {
		return PostgresReadResult::FINISHED;
	}
	if (scan_chunk.data.empty()) {
		// initialize the scan chunk
		std::vector<LogicalType> types;
		for (idx_t i = 0; i < output.ColumnCount(); i++) {
			types.push_back(LogicalType::VARCHAR);
		}
		scan_chunk.Initialize(context, types);
	}
	scan_chunk.Reset();
	for (; scan_chunk.size() < STANDARD_VECTOR_SIZE && row_offset < result->Count(); row_offset++) {
		idx_t output_offset = scan_chunk.size();
		for (idx_t output_idx = 0; output_idx < output.ColumnCount(); output_idx++) {
			auto col_idx = column_ids[output_idx];
			auto &out_vec = scan_chunk.data[output_idx];
			if (result->IsNull(row_offset, output_idx)) {
				FlatVector::SetNull(out_vec, output_offset, true);
				continue;
			}
			auto col_data = FlatVector::GetDataMutable<string_t>(out_vec);
			col_data[output_offset] =
			    StringVector::AddStringOrBlob(out_vec, result->GetStringRef(row_offset, output_idx));
		}
		scan_chunk.SetChildCardinality(scan_chunk.size() + 1);
	}
	for (idx_t c = 0; c < output.ColumnCount(); c++) {
		auto col_idx = column_ids[c];
		if (col_idx == COLUMN_IDENTIFIER_ROW_ID) {
			PostgresType ctid_type;
			ctid_type.info = PostgresTypeAnnotation::CTID;
			ConvertVector(scan_chunk.data[c], output.data[c], ctid_type, scan_chunk.size());
		} else {
			ConvertVector(scan_chunk.data[c], output.data[c], bind_data.postgres_types[c], scan_chunk.size());
		}
	}
	output.SetChildCardinality(scan_chunk.size());

	bool finished = row_offset >= result->Count();
	if (finished) {
		// The result set is fully consumed. Reset immediately to free the PGresult.
		Reset();
		return PostgresReadResult::FINISHED;
	}
	return PostgresReadResult::HAVE_MORE_TUPLES;
}

void PostgresTextReader::Reset() {
	result.reset();
	row_offset = 0;
}

} // namespace duckdb

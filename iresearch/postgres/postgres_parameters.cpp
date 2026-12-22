#include "iresearch/postgres/postgres_parameters.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <span>
#include <utility>

#include "iresearch/pg/catalog/builtin_types.hpp"
#include "iresearch/pg/types/logical.hpp"
#include "iresearch/pg/types/mapping.hpp"

namespace duckdb {

namespace {

constexpr size_t MIN_GROWTH = 1 << 10;
constexpr size_t MAX_GROWTH = 1 << 20;

const LogicalType &ArrayElement(const LogicalType &type) {
	return type.id() == LogicalTypeId::LIST ? ArrayElement(ListType::GetChildType(type)) : type;
}

bool IsServerType(const LogicalType &type, Oid oid) {
	return oid < PostgresUtils::FIRST_GENBKI_OBJECT_ID && irs::pg::Type2Oid(type) == oid &&
	       !irs::pg::IsRegLike(ArrayElement(type));
}

bool IsPlain(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::VARCHAR:
		return !type.HasAlias();
	default:
		return false;
	}
}

bool CastsTo(const LogicalType &type, const LogicalType &target) {
	if (target.id() != LogicalTypeId::LIST) {
		return IsPlain(target);
	}
	return type.id() == LogicalTypeId::LIST && ListType::GetChildType(type).id() != LogicalTypeId::LIST &&
	       IsPlain(ListType::GetChildType(target));
}

Value ParameterValue(Value value, Oid oid) {
	if (value.IsNull()) {
		return Value(LogicalType::VARCHAR);
	}
	if (value.type().id() == LogicalTypeId::VARCHAR || IsServerType(value.type(), oid)) {
		return value;
	}
	if (const auto *builtin = irs::pg::FindBaseType(oid)) {
		const auto target = irs::pg::BuiltinLogicalType(*builtin);
		if (CastsTo(value.type(), target)) {
			return value.DefaultCastAs(target);
		}
	}
	return value.type().id() == LogicalTypeId::BOOLEAN ? value.DefaultCastAs(LogicalType::VARCHAR) : value;
}

std::string_view WriteRow(std::span<const Value> values, std::span<const irs::pg::VarFormat> formats,
                          irs::pg::SerializationContext &serialization, std::string &bytes) {
	std::vector<LogicalType> types;
	types.reserve(values.size());
	for (const auto &value : values) {
		types.push_back(value.type());
	}
	DataChunk row;
	row.InitializeEmpty(types);
	for (idx_t i = 0; i < values.size(); i++) {
		row.data[i].Reference(values[i], count_t(1));
	}
	row.SetCardinalityUnsafe(1);
	message::Buffer out {MIN_GROWTH, MAX_GROWTH};
	irs::pg::ChunkSerializer serializer {types, formats, serialization};
	serializer.Write(out, serialization, row, 0, 1, {});
	return out.Written().Copy(bytes);
}

std::string_view TakeField(std::string_view &row) {
	const auto length = absl::big_endian::Load<int32_t>(row.data());
	row.remove_prefix(sizeof(length));
	if (length < 0) {
		return {};
	}
	const auto field = row.substr(0, static_cast<size_t>(length));
	row.remove_prefix(field.size());
	return field;
}

void WriteArrayHeader(message::Buffer &out, Oid element, const Vector &keys, idx_t count) {
	UnifiedVectorFormat format;
	keys.ToUnifiedFormat(format);
	const std::array<uint32_t, 5> header {1, format.validity.CanHaveNull() ? 1U : 0U, element,
	                                      UnsafeNumericCast<uint32_t>(count), 1};
	message::Writer writer {out};
	auto *to = writer.Alloc(sizeof(header));
	for (const auto field : header) {
		absl::big_endian::Store32(to, field);
		to += sizeof(field);
	}
	writer.Commit(false);
}

bool IsBareConstant(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return true;
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
		return false;
	default:
		return type.IsNumeric() && (!type.HasAlias() || irs::pg::IsRegLike(type));
	}
}

} // namespace

std::string WritePostgresConstant(const Value &value) {
	const auto &type = value.type();
	if (value.IsNull() || IsBareConstant(type)) {
		return value.ToSQLString();
	}
	if (type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::DATE) {
		return PostgresUtils::WriteLiteral(value.ToString());
	}
	irs::pg::SerializationContext serialization;
	serialization.extra_float_digits = 1;
	serialization.bytea_output = irs::pg::ByteaOutput::Hex;
	const auto format = irs::pg::VarFormat::Text;
	std::string bytes;
	auto row = WriteRow({&value, 1}, {&format, 1}, serialization, bytes);
	return absl::StrCat(PostgresUtils::WriteLiteral(TakeField(row)), "::",
	                    PostgresUtils::BuiltinTypeName(*irs::pg::FindBaseType(irs::pg::Type2Oid(type))));
}

PostgresParameters::PostgresParameters(ClientContext &context, std::vector<Oid> types, std::vector<Value> values) {
	const auto count = types.size();
	if (values.size() != count) {
		throw BinderException("Parameters count mismatch, types count: %zu, values count: %zu", count, values.size());
	}
	if (count == 0) {
		return;
	}
	auto result = std::make_shared<Encoded>();
	std::vector<irs::pg::VarFormat> formats;
	formats.reserve(count);
	result->formats.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		values[i] = ParameterValue(std::move(values[i]), types[i]);
		const auto &type = values[i].type();
		const bool binary = type.id() != LogicalTypeId::VARCHAR && IsServerType(type, types[i]);
		formats.push_back(binary ? irs::pg::VarFormat::Binary : irs::pg::VarFormat::Text);
		result->formats.push_back(binary ? 1 : 0);
	}
	irs::pg::SerializationContext serialization;
	PostgresUtils::FillContext(context, serialization);
	auto row = WriteRow(values, formats, serialization, result->bytes);
	result->values.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		result->values.push_back(TakeField(row));
	}
	result->types = std::move(types);
	encoded = std::move(result);
}

PostgresKeyArrays::PostgresKeyArrays(ClientContext &context, const std::vector<LogicalType> &types,
                                     const std::vector<Oid> &elements)
    : out(MIN_GROWTH, MAX_GROWTH) {
	PostgresUtils::FillContext(context, serialization);
	columns.reserve(types.size());
	for (idx_t i = 0; i < types.size(); i++) {
		const bool row_id = elements[i] == irs::pg::kTid && types[i].id() == LogicalTypeId::BIGINT;
		auto type = row_id ? irs::pg::TID() : types[i];
		const bool binary = IsServerType(type, elements[i]) && !irs::pg::IsArrayDimension(type);
		const auto format = binary ? irs::pg::VarFormat::Binary : irs::pg::VarFormat::Text;
		auto serializer = std::make_unique<irs::pg::ChunkSerializer>(std::span {&type, 1}, std::span {&format, 1},
		                                                             serialization);
		columns.push_back({std::move(type), binary ? elements[i] : static_cast<Oid>(irs::pg::kText),
		                   std::move(serializer)});
	}
}

PostgresParameters PostgresKeyArrays::Encode(const DataChunk &keys) {
	D_ASSERT(keys.ColumnCount() == columns.size());
	const auto count = keys.size();
	auto result = std::make_shared<PostgresParameters::Encoded>();
	std::vector<size_t> ends;
	ends.reserve(columns.size());
	out.Clear();
	for (idx_t k = 0; k < columns.size(); k++) {
		auto &column = columns[k];
		column_keys.data.clear();
		auto &vector = column_keys.data.emplace_back(column.type, nullptr);
		vector.Reinterpret(keys.data[k]);
		WriteArrayHeader(out, column.element, vector, count);
		column.serializer->Write(out, serialization, column_keys, 0, count, {});
		ends.push_back(out.Written().Size());
		result->types.push_back(static_cast<Oid>(irs::pg::FindBaseType(column.element)->array));
	}
	result->formats.assign(columns.size(), 1);
	const auto bytes = out.Written().Copy(result->bytes);
	size_t begin = 0;
	for (const auto end : ends) {
		result->values.push_back(bytes.substr(begin, end - begin));
		begin = end;
	}
	return PostgresParameters(std::move(result));
}

} // namespace duckdb

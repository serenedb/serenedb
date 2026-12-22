#include "iresearch/function/cast/variant/variant_json_writer.hpp"

#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/exception.hpp"
#include "iresearch/common/number_text.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/bignum.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/json_decimal.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/common/types/variant_visitor.hpp"

#include <absl/algorithm/container.h>

#include "simdutf.h"

namespace duckdb {

//! ------------ Variant -> JSON ------------

namespace {

template <class MEMBER, class KEY, class EMIT>
void WriteOrderedMembers(std::vector<MEMBER> &members, KEY &&key, EMIT &&emit) {
	const auto by_key = [&](const MEMBER &lhs, const MEMBER &rhs) {
		return key(lhs) < key(rhs);
	};
	if (!absl::c_is_sorted(members, by_key)) {
		absl::c_stable_sort(members, by_key);
	}
	for (idx_t i = 0; i < members.size();) {
		auto last = i;
		while (last + 1 < members.size() && key(members[last + 1]) == key(members[i])) {
			last++;
		}
		emit(members[last]);
		i = last + 1;
	}
}

template <bool TEXT>
struct JSONConverterBase {
	using result_type = void;

	static void WriteString(std::string_view text, VariantJSONWriter &json) {
		if constexpr (TEXT) {
			if (!simdutf::validate_utf8(text.data(), text.size())) {
				throw SerializationException("Failed to write JSON: a string is not valid UTF-8");
			}
			json.Writer().Raw(text);
		} else {
			json.Writer().String(text);
		}
	}

	template <class WRITE>
	static void WriteQuoted(idx_t max_size, VariantJSONWriter &json, WRITE &&write) {
		auto &writer = json.Writer();
		char *cursor = writer.RawSpace(max_size + 2);
		if constexpr (!TEXT) {
			*cursor++ = '"';
		}
		cursor = write(cursor);
		if constexpr (!TEXT) {
			*cursor++ = '"';
		}
		writer.RawEnd(cursor);
	}

	template <class WRITE>
	static void WriteNumber(VariantJSONWriter &json, WRITE &&write) {
		auto &writer = json.Writer();
		writer.RawEnd(write(writer.RawSpace(NumberText::SLACK)));
	}

	template <class T>
	static void WriteTime(T value, VariantJSONWriter &json) {
		WriteQuoted(TimeToStringCast::MAX_LENGTH, json,
		            [&](char *out) { return out + TimeToStringCast::Write(value, out); });
	}

	template <class T>
	static void WriteTimestamp(T value, VariantJSONWriter &json) {
		WriteQuoted(TimestampToStringCast::MAX_LENGTH, json,
		            [&](char *out) { return out + TimestampToStringCast::Write(value, out); });
	}

	template <class T>
	static void WriteTimestampTz(T value, VariantJSONWriter &json) {
		WriteQuoted(TIMESTAMP_TZ_TEXT_MAX, json,
		            [&](char *out) { return WriteDuckDBTimestampTz(value, json.Zone(), out); });
	}

	static void VisitNull(VariantJSONWriter &json) {
		json.Writer().Null();
	}

	static void VisitBoolean(bool val, VariantJSONWriter &json) {
		json.Writer().Boolean(val);
	}

	template <typename T>
	static void VisitInteger(T val, VariantJSONWriter &json) {
		if constexpr (std::is_same_v<T, int8_t> || std::is_same_v<T, int16_t> || std::is_same_v<T, int32_t> ||
		              std::is_same_v<T, int64_t> || std::is_same_v<T, uint8_t> || std::is_same_v<T, uint16_t> ||
		              std::is_same_v<T, uint32_t>) {
			json.Writer().SignedInteger(val);
		} else if constexpr (std::is_same_v<T, uint64_t>) {
			json.Writer().UnsignedInteger(val);
		} else if constexpr (std::is_same_v<T, hugeint_t>) {
			WriteNumber(json, [&](char *out) { return NumberText::WriteSigned(val, out); });
		} else {
			WriteNumber(json, [&](char *out) { return NumberText::WriteUnsigned(val, out); });
		}
	}

	static void VisitTime(dtime_t val, VariantJSONWriter &json) {
		WriteTime(val, json);
	}

	static void VisitTimeNanos(dtime_ns_t val, VariantJSONWriter &json) {
		WriteTime(val, json);
	}

	static void VisitTimeTZ(dtime_tz_t val, VariantJSONWriter &json) {
		WriteQuoted(TimeTzToStringCast::MAX_LENGTH, json,
		            [&](char *out) { return out + TimeTzToStringCast::Write(val, out); });
	}

	static void VisitTimestampSec(timestamp_sec_t val, VariantJSONWriter &json) {
		WriteTimestamp(Cast::Operation<timestamp_sec_t, timestamp_t>(val), json);
	}

	static void VisitTimestampMs(timestamp_ms_t val, VariantJSONWriter &json) {
		WriteTimestamp(Cast::Operation<timestamp_ms_t, timestamp_t>(val), json);
	}

	static void VisitTimestamp(timestamp_t val, VariantJSONWriter &json) {
		WriteTimestamp(val, json);
	}

	static void VisitTimestampNanos(timestamp_ns_t val, VariantJSONWriter &json) {
		WriteTimestamp(val, json);
	}

	static void VisitTimestampTZ(timestamp_tz_t val, VariantJSONWriter &json) {
		WriteTimestampTz(val, json);
	}

	static void VisitTimestampTZNanos(timestamp_tz_ns_t val, VariantJSONWriter &json) {
		WriteTimestampTz(val, json);
	}

	static void VisitFloat(float val, VariantJSONWriter &json) {
		json.Writer().Double(val);
	}

	static void VisitDouble(double val, VariantJSONWriter &json) {
		json.Writer().Double(val);
	}

	static void VisitUUID(hugeint_t val, VariantJSONWriter &json) {
		WriteQuoted(UUID::STRING_SIZE, json, [&](char *out) {
			BaseUUID::ToString(val, out);
			return out + UUID::STRING_SIZE;
		});
	}

	static void VisitDate(date_t val, VariantJSONWriter &json) {
		WriteQuoted(DateToStringCast::MAX_LENGTH, json,
		            [&](char *out) { return out + DateToStringCast::Write(val, out); });
	}

	static void VisitInterval(interval_t val, VariantJSONWriter &json) {
		WriteQuoted(IntervalToStringCast::MAX_LENGTH, json,
		            [&](char *out) { return out + IntervalToStringCast::Format(val, out); });
	}

	static void VisitString(const string_t &str, VariantJSONWriter &json) {
		WriteString(std::string_view(str.GetData(), str.GetSize()), json);
	}

	static void VisitBlob(const string_t &str, VariantJSONWriter &json) {
		const auto size = Blob::GetStringSize(str);
		const auto buffer = json.ScalarBuffer(size);
		Blob::ToString(str, buffer);
		WriteString(std::string_view(buffer, size), json);
	}

	static void VisitBignum(const string_t &str, VariantJSONWriter &json) {
		json.Writer().Raw(Bignum::BignumToVarchar(bignum_t(str)));
	}

	static void VisitGeometry(const string_t &str, VariantJSONWriter &json) {
		auto &writer = json.Writer();
		char *cursor = writer.RawSpace(Geometry::TextBound(str) + 2);
		if constexpr (!TEXT) {
			*cursor++ = '"';
		}
		cursor = Geometry::WriteText(str, cursor);
		if constexpr (!TEXT) {
			*cursor++ = '"';
		}
		writer.RawEnd(cursor);
	}

	static void VisitBitstring(const string_t &str, VariantJSONWriter &json) {
		const auto size = Bit::BitLength(str);
		const auto buffer = json.ScalarBuffer(size);
		Bit::ToString(str, buffer);
		WriteString(std::string_view(buffer, size), json);
	}

	template <typename T>
	static void VisitDecimal(T val, uint32_t width_p, uint32_t scale_p, VariantJSONWriter &json) {
		const auto width = static_cast<uint8_t>(width_p);
		const auto scale = static_cast<uint8_t>(scale_p);
		WriteNumber(json, [&](char *out) {
			if constexpr (!std::is_same_v<T, hugeint_t>) {
				if (width <= JSON_DECIMAL_MAX_WIDTH) {
					return WriteJsonDecimal(val, width, scale, out);
				}
			}
			return NumberText::WriteDecimal(val, width, scale, out);
		});
	}

	static void VisitDefault(VariantLogicalType type_id, const_data_ptr_t, VariantJSONWriter &) {
		throw InternalException("VariantLogicalType(%s) not handled", magic_enum::enum_name(type_id));
	}
};

struct JSONConverter : JSONConverterBase<false> {
	static void VisitArray(const UnifiedVariantVectorData &variant, idx_t row, const VariantNestedData &nested_data,
	                       idx_t depth, VariantJSONWriter &json) {
		json.Writer().StartArray();
		VariantVisitor<JSONConverter>::VisitArrayItems(variant, row, nested_data, depth, json);
		json.Writer().EndArray();
	}

	static void VisitObject(const UnifiedVariantVectorData &variant, idx_t row, const VariantNestedData &nested_data,
	                        idx_t depth, VariantJSONWriter &json) {
		auto &members = json.UnifiedMembers(depth);
		members.clear();
		for (idx_t i = 0; i < nested_data.child_count; i++) {
			const auto child = nested_data.children_idx + i;
			const auto &key = variant.GetKey(row, variant.GetKeysIndex(row, child));
			members.emplace_back(std::string_view(key.GetData(), key.GetSize()), variant.GetValuesIndex(row, child));
		}
		json.Writer().StartObject();
		WriteOrderedMembers(
		    members, [](const std::pair<std::string_view, uint32_t> &member) { return member.first; },
		    [&](const std::pair<std::string_view, uint32_t> &member) {
			    json.Writer().Key(member.first);
			    VariantVisitor<JSONConverter>::Visit(variant, row, member.second, depth + 1, json);
		    });
		json.Writer().EndObject();
	}
};

template <bool TEXT>
struct NodeJSONConverter : JSONConverterBase<TEXT> {
	static void VisitArray(const VariantNode &variant, idx_t depth, VariantJSONWriter &json) {
		json.Writer().StartArray();
		VariantVisitor<NodeJSONConverter<false>>::VisitArrayItems(variant, depth, json);
		json.Writer().EndArray();
	}

	static void VisitObject(const VariantNode &variant, idx_t depth, VariantJSONWriter &json) {
		auto &members = json.NodeMembers(depth);
		members.clear();
		for (const auto &entry : variant.GetObjectChildren(VariantIterationOrder::INTERNAL)) {
			members.push_back(entry);
		}
		json.Writer().StartObject();
		WriteOrderedMembers(
		    members,
		    [](const VariantObjectEntry &member) {
			    return std::string_view(member.key.GetData(), member.key.GetSize());
		    },
		    [&](const VariantObjectEntry &member) {
			    json.Writer().Key(std::string_view(member.key.GetData(), member.key.GetSize()));
			    VariantVisitor<NodeJSONConverter<false>>::Visit(member.value, depth + 1, json);
		    });
		json.Writer().EndObject();
	}
};

} // namespace

VariantJSONWriter::VariantJSONWriter(optional_ptr<ClientContext> context_p)
    : writer(JSONWriteFlags::ALLOW_INF_AND_NAN), context(context_p) {
}

const TimestampTzZone *VariantJSONWriter::Zone() {
	if (context) {
		zone = TimestampTzZone::for_context(*context);
		context = nullptr;
	}
	return zone.get();
}

char *VariantJSONWriter::ScalarBuffer(idx_t size) {
	if (scalar_buffer.size() < size) {
		scalar_buffer.resize(size);
	}
	return scalar_buffer.data();
}

std::vector<std::pair<std::string_view, uint32_t>> &VariantJSONWriter::UnifiedMembers(idx_t depth) {
	while (unified_members.size() <= depth) {
		unified_members.push_back(std::make_unique<std::vector<std::pair<std::string_view, uint32_t>>>());
	}
	return *unified_members[depth];
}

std::vector<VariantObjectEntry> &VariantJSONWriter::NodeMembers(idx_t depth) {
	while (node_members.size() <= depth) {
		node_members.push_back(std::make_unique<std::vector<VariantObjectEntry>>());
	}
	return *node_members[depth];
}

template <class VISIT>
std::optional<string_t> VariantJSONWriter::Into(StringHeap &target, idx_t blob_size, std::string &error, VISIT &&visit) {
	string_t result;
	const bool written = JSONWriteToHeap(target, 2 * blob_size, writer, result, [&]() {
		try {
			visit();
		} catch (SerializationException &) {
			return false;
		}
		return true;
	});
	if (!written) {
		error = "Failed to serialize JSON: invalid utf-8 encoding in string";
		return {};
	}
	return result;
}

std::optional<string_t> VariantJSONWriter::Write(const UnifiedVariantVectorData &variant, idx_t row, uint32_t values_idx,
                                            StringHeap &target, std::string &error) {
	return Into(target, variant.GetData(row).GetSize(), error,
	            [&]() { VariantVisitor<JSONConverter>::Visit(variant, row, values_idx, 0, *this); });
}

std::optional<string_t> VariantJSONWriter::WriteText(const VariantNode &variant, StringHeap &target, std::string &error) {
	return Into(target, variant.BlobSize(), error,
	            [&]() { VariantVisitor<NodeJSONConverter<true>>::Visit(variant, 0, *this); });
}

} // namespace duckdb

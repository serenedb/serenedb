//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_direct.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/base/optimization.h>

#include "iresearch/common/error_data.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/json_parser_buffers.hpp"
#include "iresearch/common/json_raw_reader.hpp"
#include "iresearch/formats/json_ranges.hpp"
#include "iresearch/formats/value_parsers.hpp"
#include "iresearch/json/json_scalar.hpp"
#include "iresearch/json/json_transform.hpp"
#include "simdjson.h"

#include <cmath>

namespace duckdb {

enum class JsonDirectKind : uint8_t {
	VALUE,
	STRING,
	TEXT,
	JSON,
	NULL_VALUE,
	GEOMETRY,
	NAMED,
	STRUCT,
	TUPLE,
	LIST,
	ARRAY,
	MAP,
	UNION,
	UNSUPPORTED
};

enum class JsonDirectFast : uint8_t { NONE, BIGINT, DOUBLE, STRING, INTEGER };

enum class JsonDecodeStatus : uint8_t { DECODED, SYNTAX, CONVERSION };

enum class JsonShape : uint8_t { NULL_VALUE, OBJECT, ARRAY, STRING, SCALAR };

enum class JsonObjectError : uint8_t { NONE, UNKNOWN, DUPLICATE, MISSING };

std::string JsonObjectErrorMessage(JsonObjectError error, std::string_view object, std::string_view key);

struct JsonKeyHint {
	uint64_t words[2] = {};
	idx_t size = 0;
	idx_t column = DConstants::INVALID_INDEX;
	uint8_t strength = 0;
	std::string key;
};

enum class JsonKeyUse : uint8_t { TAKE, REPLACE, SKIP, UNKNOWN, DUPLICATE };

enum class JsonFieldsEnd : uint8_t { DONE, STOPPED, SYNTAX, CONVERSION, RETRY };

enum class JsonFieldIntercept : uint8_t { NONE, NEXT, STOP };

class JsonKeyMap {
public:
	static constexpr uint8_t FOLDED = 1;
	static constexpr uint8_t EXACT = 2;
	static constexpr uint8_t OTHER = 3;

	void Add(const std::string &name, idx_t column);
	[[gnu::always_inline]] optional_ptr<const JsonKeyHint> Match(std::vector<JsonKeyHint> &hints, idx_t position,
	                                                             std::string_view key) const;
	const JsonKeyHint &Find(std::string_view key, JsonKeyHint &hint) const;
	static JsonKeyUse Use(const JsonKeyHint &hint, uint8_t *found) {
		if (hint.column == DConstants::INVALID_INDEX) {
			return JsonKeyUse::UNKNOWN;
		}
		auto &strength = found[hint.column];
		if (strength == hint.strength) {
			return JsonKeyUse::DUPLICATE;
		}
		if (strength > hint.strength) {
			return JsonKeyUse::SKIP;
		}
		return std::exchange(strength, hint.strength) == FOLDED ? JsonKeyUse::REPLACE : JsonKeyUse::TAKE;
	}

private:
	optional_ptr<const JsonKeyHint> Learn(std::vector<JsonKeyHint> &hints, idx_t position, std::string_view key) const;
	void Classify(std::string_view key, JsonKeyHint &hint) const;

	irs::containers::NodeHashMap<std::string, idx_t> keys;
	case_insensitive_map_t<idx_t> folded_keys;
};

struct JsonDirectNode {
	JsonDirectKind kind = JsonDirectKind::VALUE;
	JsonDirectFast fast = JsonDirectFast::NONE;
	std::vector<idx_t> children;
	std::vector<idx_t> slots;
	std::vector<idx_t> unprojected;
	std::vector<std::string> names;
	JsonKeyMap keys;
	bool unknown_key_error = false;
	idx_t child = DConstants::INVALID_INDEX;
	idx_t key = DConstants::INVALID_INDEX;
	idx_t size = 0;
};

class JsonFlags {
public:
	void Resize(idx_t count) {
		storage.assign(count + 2 * ABSL_CACHELINE_SIZE, 0);
		size = count;
	}
	uint8_t *Data() {
		return storage.data() + ABSL_CACHELINE_SIZE;
	}
	idx_t Size() const {
		return size;
	}

private:
	std::vector<uint8_t> storage;
	idx_t size = 0;
};

struct JsonDirectNodeState {
	Vector *target = nullptr;
	data_ptr_t data = nullptr;
	ValidityMask *validity = nullptr;
	ValidityMask *tags = nullptr;
	string_t *keys = nullptr;
	std::unique_ptr<Vector> strings;
	std::unique_ptr<Vector> storage;
	idx_t list_size = 0;
	idx_t list_capacity = 0;
	idx_t string_rows = 0;
	idx_t other_rows = 0;
	bool any_object = false;
	JsonFlags found;
	std::vector<JsonKeyHint> hints;
};

struct JsonPlanOptions {
	bool rendering = false;
	optional_ptr<const DateFormatMap> date_format_map;
};

[[gnu::always_inline]] inline void ThrowAllocation(simdjson::error_code code, optional_ptr<JSONParserBuffers> memory) {
	if (memory) {
		memory->ThrowIfFailed(code);
	}
}
[[gnu::always_inline]] inline void KeyWords(std::string_view key, uint64_t words[2]) {
	memcpy(words, key.data(), 2 * sizeof(uint64_t));
	const idx_t size = key.size();
	words[0] &= size >= 8 ? ~uint64_t(0) : (uint64_t(1) << (8 * size)) - 1;
	words[1] &= size >= 16 ? ~uint64_t(0) : size <= 8 ? 0 : (uint64_t(1) << (8 * (size - 8))) - 1;
}

[[gnu::always_inline]] inline bool SameKey(const JsonKeyHint &hint, std::string_view key) {
	if (hint.size != key.size()) {
		return false;
	}
	if (key.size() > 16) {
		return memcmp(hint.key.data(), key.data(), key.size()) == 0;
	}
	uint64_t words[2];
	KeyWords(key, words);
	return words[0] == hint.words[0] && words[1] == hint.words[1];
}

[[gnu::always_inline]] inline optional_ptr<const JsonKeyHint>
JsonKeyMap::Match(std::vector<JsonKeyHint> &hints, idx_t position, std::string_view key) const {
	if (position < hints.size()) {
		auto &hint = hints[position];
		if (hint.strength != 0 && SameKey(hint, key)) {
			return hint;
		}
	}
	return Learn(hints, position, key);
}

idx_t PlanJsonNode(std::vector<JsonDirectNode> &nodes, const LogicalType &type, optional_ptr<const ColumnIndex> index,
                   const JsonPlanOptions &plan);

[[gnu::always_inline]] inline bool DecodeFastJson(JsonDirectFast fast, simdjson::ondemand::value &value,
                                                  data_ptr_t data, idx_t row, const char *readable_end) {
	switch (fast) {
	case JsonDirectFast::BIGINT:
		return !value.get_int64().get(reinterpret_cast<int64_t *>(data)[row]);
	case JsonDirectFast::INTEGER: {
		int64_t integer;
		if (!value.get_int64().get(integer) && integer >= std::numeric_limits<int32_t>::min() &&
		    integer <= std::numeric_limits<int32_t>::max()) {
			reinterpret_cast<int32_t *>(data)[row] = static_cast<int32_t>(integer);
			return true;
		}
		return false;
	}
	case JsonDirectFast::DOUBLE: {
		const auto token = value.raw_json_token();
		auto &result = reinterpret_cast<double *>(data)[row];
		if (value.get_double().get(result)) {
			return false;
		}
		if (result == 0 && std::signbit(result) &&
		    TrimJSONToken(token).find_first_of(".eE") == std::string_view::npos) {
			result = 0;
		}
		return true;
	}
	case JsonDirectFast::STRING: {
		std::string_view content;
		if (!JSONPlainString(value, content)) {
			return false;
		}
		MakeString(content.data(), content.size(), readable_end, reinterpret_cast<string_t *>(data)[row]);
		return true;
	}
	default:
		return false;
	}
}

using JsonFieldFailures = std::vector<std::pair<idx_t, std::string>>;

class JsonDirectDecoder {
public:
	JsonDirectDecoder(const std::vector<JsonDirectNode> &nodes, JSONTransformOptions &options, JSONTreeParser &parser,
	                  JSONStringWriter &writer);
	~JsonDirectDecoder();

	void Bind(idx_t id, Vector &vector, idx_t capacity);
	[[gnu::always_inline]] bool Decode(idx_t id, simdjson::ondemand::value &value, idx_t row) {
		const auto kind = nodes[id].kind;
		if (ABSL_PREDICT_TRUE(kind == JsonDirectKind::VALUE || kind == JsonDirectKind::STRING)) {
			return Leaf(id, value, row);
		}
		switch (kind) {
		case JsonDirectKind::STRUCT:
			return Struct(id, value, row);
		case JsonDirectKind::LIST:
			return List(id, value, row);
		case JsonDirectKind::MAP:
			return Map(id, value, row);
		case JsonDirectKind::VALUE:
		case JsonDirectKind::STRING:
			return Leaf(id, value, row);
		default:
			return Other(id, value, row);
		}
	}
	JsonDecodeStatus DecodeDocument(idx_t id, simdjson::ondemand::parser &document_parser,
	                                optional_ptr<JSONParserBuffers> memory, const char *json, idx_t len, idx_t readable,
	                                idx_t row);
	[[gnu::always_inline]] JsonDecodeStatus DecodeContainer(idx_t id, simdjson::ondemand::parser &document_parser,
	                                                        optional_ptr<JSONParserBuffers> memory, const char *json,
	                                                        idx_t len, idx_t readable, idx_t row) {
		simdjson::ondemand::document document;
		auto code = ReserveJSONParser(document_parser, len);
		if (!code) {
			code = document_parser.iterate(json, len, readable).get(document);
		}
		ThrowAllocation(code, memory);
		if (code) {
			return JsonDecodeStatus::SYNTAX;
		}
		return DecodeIterated(id, document, document_parser, memory, json, len, readable, row);
	}
	[[gnu::always_inline]] JsonDecodeStatus DecodeIterated(idx_t id, simdjson::ondemand::document &document,
	                                                       simdjson::ondemand::parser &document_parser,
	                                                       optional_ptr<JSONParserBuffers> memory, const char *json,
	                                                       idx_t len, idx_t readable, idx_t row) {
		const auto saved_end = document_end;
		const auto saved_readable = readable_end;
		document_end = json + len;
		readable_end = json + readable;
		bool retry = false;
		auto status = JsonDecodeStatus::DECODED;
		simdjson::ondemand::value value;
		if (document.get_value().get(value)) {
			status = JsonDecodeStatus::SYNTAX;
		} else if (!Decode(id, value, row)) {
			status = Failure();
		} else if (!document.at_end()) {
			retry = true;
		}
		document_end = saved_end;
		readable_end = saved_readable;
		if (ABSL_PREDICT_TRUE(!retry)) {
			return status;
		}
		Null(id, row);
		return DecodeScalarDocument(id, document_parser, memory, json, len, row);
	}
	[[gnu::noinline]] JsonDecodeStatus DecodeScalarDocument(idx_t id, simdjson::ondemand::parser &document_parser,
	                                                        optional_ptr<JSONParserBuffers> memory, const char *json,
	                                                        idx_t len, idx_t row);
	JsonDecodeStatus DecodeWrapped(idx_t id, simdjson::ondemand::parser &document_parser,
	                               optional_ptr<JSONParserBuffers> memory, const char *json, idx_t len, idx_t readable,
	                               idx_t row);
	JsonDecodeStatus Failure();
	[[gnu::noinline]] optional_ptr<const JsonKeyHint> UnescapedHint(const JsonKeyMap &keys,
	                                                                simdjson::ondemand::field &field);
	[[gnu::always_inline]] JsonKeyUse NoteKey(const JsonKeyHint &hint, uint8_t *found, std::string_view escaped,
	                                          bool unknown_error, bool duplicate_error, JsonObjectError &pending,
	                                          std::string_view &pending_key) {
		const auto use = JsonKeyMap::Use(hint, found);
		if (pending == JsonObjectError::NONE &&
		    ((use == JsonKeyUse::UNKNOWN && unknown_error) || (use == JsonKeyUse::DUPLICATE && duplicate_error))) {
			pending = use == JsonKeyUse::UNKNOWN ? JsonObjectError::UNKNOWN : JsonObjectError::DUPLICATE;
			pending_key = &hint == &key_scratch ? std::string_view(hint.key) : escaped;
		}
		return use;
	}
	template <bool UNESCAPE, bool RETRY_ON_PENDING, class INTERCEPT, class SKIP, class TAKE>
	[[gnu::always_inline]] JsonFieldsEnd
	Fields(simdjson::ondemand::object &object, const JsonKeyMap &keys, std::vector<JsonKeyHint> &hints, uint8_t *found,
	       bool unknown_error, bool duplicate_error, JsonObjectError &pending, std::string_view &pending_key,
	       INTERCEPT &&intercept, SKIP &&skip, TAKE &&take) {
		idx_t position = 0;
		JsonFieldFailures folded_failures;
		for (auto field_result : object) {
			simdjson::ondemand::field field;
			if (std::move(field_result).get(field)) {
				return JsonFieldsEnd::SYNTAX;
			}
			const auto escaped = field.escaped_key();
			switch (intercept(field, escaped)) {
			case JsonFieldIntercept::NEXT:
				continue;
			case JsonFieldIntercept::STOP:
				return JsonFieldsEnd::STOPPED;
			default:
				break;
			}
			auto hint = keys.Match(hints, position++, escaped);
			if (ABSL_PREDICT_FALSE(!hint)) {
				if constexpr (!UNESCAPE) {
					return JsonFieldsEnd::RETRY;
				} else {
					hint = UnescapedHint(keys, field);
					if (!hint) {
						return JsonFieldsEnd::SYNTAX;
					}
				}
			}
			const auto use = NoteKey(*hint, found, escaped, unknown_error, duplicate_error, pending, pending_key);
			if (use != JsonKeyUse::TAKE && use != JsonKeyUse::REPLACE) {
				if constexpr (RETRY_ON_PENDING) {
					if (pending != JsonObjectError::NONE) {
						return JsonFieldsEnd::RETRY;
					}
				}
				if (!skip(field)) {
					return JsonFieldsEnd::STOPPED;
				}
				continue;
			}
			const auto column = hint->column;
			const bool folded = found[column] == JsonKeyMap::FOLDED;
			const auto status = ABSL_PREDICT_FALSE(folded && keep_going)
			                        ? TakeFolded(column, field, take, folded_failures)
			                        : take(column, field, use == JsonKeyUse::REPLACE);
			if (ABSL_PREDICT_FALSE(status != JsonFieldsEnd::DONE)) {
				if (!folded || status != JsonFieldsEnd::CONVERSION) {
					return status;
				}
				folded_failures.emplace_back(column, std::move(options.error_message));
			}
		}
		for (auto &[column, message] : folded_failures) {
			if (found[column] == JsonKeyMap::FOLDED && !Fail(std::move(message))) {
				return EndOf(Failure());
			}
		}
		return JsonFieldsEnd::DONE;
	}
	template <class TAKE>
	[[gnu::noinline]] JsonFieldsEnd TakeFolded(idx_t column, simdjson::ondemand::field &field, TAKE &take,
	                                           JsonFieldFailures &failures) {
		const bool earlier_failed = std::exchange(failed, false);
		auto earlier_error = std::exchange(first_error, {});
		const auto earlier_row = first_error_row;
		const auto status = take(column, field, false);
		if (failed) {
			failures.emplace_back(column, std::move(first_error));
		}
		failed = earlier_failed;
		first_error = std::move(earlier_error);
		first_error_row = earlier_row;
		return status;
	}
	static JsonFieldsEnd EndOf(JsonDecodeStatus status) {
		switch (status) {
		case JsonDecodeStatus::DECODED:
			return JsonFieldsEnd::DONE;
		case JsonDecodeStatus::CONVERSION:
			return JsonFieldsEnd::CONVERSION;
		default:
			return JsonFieldsEnd::SYNTAX;
		}
	}
	[[gnu::always_inline]] JsonFieldsEnd DecodeField(idx_t id, simdjson::ondemand::field &field, idx_t row,
	                                                 bool replaces) {
		if (ABSL_PREDICT_FALSE(replaces)) {
			Null(id, row);
		}
		auto value = std::move(field).value();
		return ABSL_PREDICT_TRUE(Decode(id, value, row)) ? JsonFieldsEnd::DONE : EndOf(Failure());
	}
	void Null(idx_t id, idx_t row);
	bool Finish(idx_t id, idx_t count);
	Vector &Target(idx_t id) {
		return *states[id].target;
	}
	[[gnu::always_inline]] bool Shape(simdjson::ondemand::value &value, JsonShape &shape) {
		simdjson::ondemand::json_type type;
		if (value.type().get(type)) {
			return false;
		}
		switch (type) {
		case simdjson::ondemand::json_type::object:
			shape = JsonShape::OBJECT;
			return true;
		case simdjson::ondemand::json_type::array:
			shape = JsonShape::ARRAY;
			return true;
		case simdjson::ondemand::json_type::string:
			shape = JsonShape::STRING;
			return true;
		case simdjson::ondemand::json_type::number:
		case simdjson::ondemand::json_type::boolean:
			shape = JsonShape::SCALAR;
			return true;
		default:
			return OtherShape(value, type, shape);
		}
	}
	[[gnu::noinline]] bool OtherShape(simdjson::ondemand::value &value, simdjson::ondemand::json_type type,
	                                  JsonShape &shape);
	[[gnu::always_inline]] bool Accepts(simdjson::ondemand::value &value) {
		JSONCheckVisitor checker;
		return ABSL_PREDICT_TRUE(!value.visit(checker)) ||
		       parser.ParseValue(value, value.raw_json_token().data(), document_end);
	}
	bool Fail(std::string message);
	bool FailExpected(const char *expected, simdjson::ondemand::value &value);
	const JSONNode *ErrorNode(std::string_view text);
	const JSONNode *ErrorNode(simdjson::ondemand::value &value);
	std::string ErrorValue(simdjson::ondemand::value &value);
	std::string ErrorText(std::string_view text);
	void KeepGoing() {
		keep_going = true;
	}
	void Reset(bool keep_going_p) {
		conversion = false;
		keep_going = keep_going_p;
		failed = false;
		first_error.clear();
		first_error_row = 0;
		current_row = 0;
	}
	bool Failed() const {
		return failed;
	}
	const std::string &FirstError() const {
		return first_error;
	}
	idx_t FirstErrorRow() const {
		return first_error_row;
	}

public:
	const char *readable_end = nullptr;
	const char *document_end = nullptr;
	idx_t current_row = 0;
	JsonKeyHint key_scratch;

private:
	void Refresh(idx_t id, idx_t from, idx_t capacity);
	bool Struct(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool List(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Map(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Other(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Mismatch(idx_t id, const char *expected, simdjson::ondemand::value &value, idx_t row);
	bool FinishGeometry(idx_t id, idx_t count);
	bool FinishAlias(idx_t id, idx_t count);
	void Own(idx_t id, idx_t from, idx_t capacity);
	bool Tuple(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Array(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Union(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool GeometryValue(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Alias(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool Json(idx_t id, simdjson::ondemand::value &value, idx_t row);
	bool ValueText(simdjson::ondemand::value &value, Vector &target, string_t &result);
	[[gnu::always_inline]] bool Leaf(idx_t id, simdjson::ondemand::value &value, idx_t row) {
		auto &node = nodes[id];
		auto &state = states[id];
		state.validity->SetValid(row);
		if (DecodeFastJson(node.fast, value, state.data, row, readable_end)) {
			return true;
		}
		auto &strings = state.strings ? *state.strings : *state.target;
		return Value(node.kind, state.data, *state.validity, strings, *state.target, value, row);
	}
	bool Value(JsonDirectKind kind, data_ptr_t data, ValidityMask &validity, Vector &strings, Vector &vector,
	           simdjson::ondemand::value &value, idx_t row);
	template <class ERROR_TEXT>
	bool StringValue(JsonDirectKind kind, data_ptr_t data, ValidityMask &validity, Vector &strings, Vector &vector,
	                 std::string_view text, idx_t row, const ERROR_TEXT &error_text);
	bool CastScalar(const LogicalType &column_type, data_ptr_t data, idx_t row, const JsonScalar &scalar);
	bool Scalar(simdjson::ondemand::value &value, JsonShape shape, bool raw_numbers, JsonScalar &scalar);
	bool Text(simdjson::ondemand::value &value, JsonShape shape, bool raw_numbers, Vector &target, string_t &result);
	[[gnu::always_inline]] static bool StringText(simdjson::ondemand::value &value, Vector &target, string_t &result) {
		std::string_view text;
		if (value.get_string().get(text)) {
			return false;
		}
		result = StringVector::AddStringOrBlob(target, text.data(), text.size());
		return true;
	}
	bool Skip(simdjson::ondemand::value &value, ValidityMask &validity, idx_t row);
	bool Special(simdjson::ondemand::value &value);
	JsonDecodeStatus DecodeKey(idx_t id, simdjson::ondemand::field &field, std::string_view token, idx_t row);
	JsonDecodeStatus IterateWrapped(idx_t id, simdjson::ondemand::parser &document_parser,
	                                optional_ptr<JSONParserBuffers> memory, const char *json, idx_t len, idx_t readable,
	                                idx_t row);
	void Grow(idx_t id);

private:
	const std::vector<JsonDirectNode> &nodes;
	JSONTransformOptions &options;
	JSONTreeParser &parser;
	JSONStringWriter &writer;
	std::vector<JsonDirectNodeState> states;
	std::unique_ptr<JSONTreeParser> error_parser;
	std::unique_ptr<simdjson::ondemand::parser> key_parser;
	std::vector<char> wrap;
	std::vector<char> key_wrap;
	bool conversion = false;
	bool keep_going = false;
	bool failed = false;
	std::string first_error;
	idx_t first_error_row = 0;
};

} // namespace duckdb

////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/optimization.h>

#include <cmath>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/key_image.hpp"
#include "iresearch/utils/json/parser_buffers.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/json/raw_reader.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/function/scalar/json/scalar.hpp"
#include "server/function/scalar/json/structure.hpp"
#include "server/function/scalar/json/transform.hpp"
#include "simdjson.h"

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
  UNSUPPORTED,
  RECORD,
  RECORD_LIST,
  RECORD_DOMAIN,
  RECORD_TEXT,
  RECORD_JSON,
  RECORD_CAST,
};

enum class JsonDirectFast : uint8_t {
  NONE,
  BIGINT,
  DOUBLE,
  STRING,
  INTEGER,
};

enum class JsonDecodeStatus : uint8_t {
  DECODED,
  SYNTAX,
  CONVERSION,
};

enum class JsonShape : uint8_t {
  NULL_VALUE,
  OBJECT,
  ARRAY,
  STRING,
  SCALAR,
};

enum class JsonObjectError : uint8_t {
  NONE,
  UNKNOWN,
  DUPLICATE,
  MISSING,
};

std::string JsonObjectErrorMessage(JsonObjectError error,
                                   std::string_view object,
                                   std::string_view key);

struct JsonKeyHint {
  JSONKeyImage image;
  idx_t column = DConstants::INVALID_INDEX;
  uint8_t strength = 0;
  std::string key;
};

enum class JsonFieldsEnd : uint8_t {
  DONE,
  STOPPED,
  SYNTAX,
  RETRY,
  TWO_SPELLINGS,
};

enum class JsonFieldIntercept : uint8_t {
  NONE,
  NEXT,
  STOP,
};

class JsonKeyMap {
 public:
  static constexpr uint8_t FOLDED = 1;
  static constexpr uint8_t EXACT_EXPECTED = 2;
  static constexpr uint8_t EXACT = 4;
  static constexpr uint8_t UNKNOWN = 8;

  void Add(const std::string& name, idx_t position, idx_t column);
  void AddExact(const std::string& name, idx_t column) {
    keys.emplace(name, column);
  }
  void AddUnread(const std::string& name, idx_t position);
  [[gnu::always_inline]] optional_ptr<const JsonKeyHint> Match(
    irs::TrackedVector<JsonKeyHint>& hints, idx_t position,
    std::string_view key) const;
  const JsonKeyHint& Find(std::string_view key, JsonKeyHint& hint) const;

 private:
  optional_ptr<const JsonKeyHint> Learn(irs::TrackedVector<JsonKeyHint>& hints,
                                        idx_t position, std::string_view key,
                                        const JSONKeyImage& image) const;
  void Classify(std::string_view key, JsonKeyHint& hint) const;

  struct Folded {
    idx_t position;
    idx_t column;
  };

  irs::containers::FlatHashMap<std::string, idx_t> keys;
  case_insensitive_map_t<Folded> folded_keys;
};

struct JsonDirectNode {
  JsonDirectKind kind = JsonDirectKind::VALUE;
  JsonDirectFast fast = JsonDirectFast::NONE;
  bool unknown_key_error = false;
  std::vector<idx_t> children;
  std::vector<idx_t> slots;
  std::vector<idx_t> unprojected;
  std::vector<std::string> names;
  JsonKeyMap keys;
  idx_t child = DConstants::INVALID_INDEX;
  idx_t key = DConstants::INVALID_INDEX;
  idx_t size = 0;
  uint32_t fitting_formats = JSONStructureDescription::EVERY_FORMAT;
};

class JsonFlags {
 public:
  void Resize(idx_t count) {
    storage.assign(count + 2 * ABSL_CACHELINE_SIZE, 0);
    size = count;
  }
  uint8_t* Data() { return storage.data() + ABSL_CACHELINE_SIZE; }
  idx_t Size() const { return size; }

 private:
  std::vector<uint8_t> storage;
  idx_t size = 0;
};

struct JsonRecordState {
  struct Member {
    std::vector<sel_t> rows;
    std::vector<sel_t> base_rows;
  };

  void Reset(idx_t member_count) {
    literals.clear();
    members.resize(member_count);
    for (auto& member : members) {
      member.rows.clear();
      member.base_rows.clear();
    }
  }
  void DropFrom(idx_t row) {
    while (!literals.empty() && literals.back() >= row) {
      literals.pop_back();
    }
    for (auto& member : members) {
      while (!member.rows.empty() && member.rows.back() >= row) {
        member.rows.pop_back();
        member.base_rows.pop_back();
      }
    }
  }

  std::vector<sel_t> literals;
  std::vector<Member> members;
  optional_ptr<const Vector> base;
};

struct JsonDirectNodeState {
  Vector* target = nullptr;
  data_ptr_t data = nullptr;
  ValidityMask* validity = nullptr;
  ValidityMask* tags = nullptr;
  string_t* keys = nullptr;
  std::unique_ptr<Vector> strings;
  std::unique_ptr<Vector> storage;
  std::unique_ptr<JsonRecordState> record;
  idx_t list_size = 0;
  idx_t list_capacity = 0;
  idx_t string_rows = 0;
  idx_t other_rows = 0;
  bool any_object = false;
  JsonFlags found;
  irs::TrackedVector<JsonKeyHint> hints;
};

struct JsonPlanOptions {
  bool rendering = false;
  bool names_differ_only_in_case = false;
  bool postgres_blobs = false;
  optional_ptr<const DateFormatMap> date_format_map;
};

[[gnu::always_inline]] inline void ThrowAllocation(
  simdjson::error_code code, optional_ptr<JSONParserBuffers> memory) {
  if (memory) {
    memory->ThrowIfFailed(code);
  }
}

[[gnu::always_inline]] inline optional_ptr<const JsonKeyHint> JsonKeyMap::Match(
  irs::TrackedVector<JsonKeyHint>& hints, idx_t position,
  std::string_view key) const {
  const JSONKeyImage image(key);
  if (position < hints.size()) {
    auto& hint = hints[position];
    if (hint.strength != 0 && hint.image == image &&
        (image.ShowsWholeKey() || hint.key == key)) {
      return hint;
    }
  }
  return Learn(hints, position, key, image);
}

idx_t PlanJsonNode(std::vector<JsonDirectNode>& nodes, const LogicalType& type,
                   optional_ptr<const ColumnIndex> index,
                   const JsonPlanOptions& plan,
                   optional_ptr<const JSONStructureNode> sampled = nullptr);

idx_t PlanJsonRecord(std::vector<JsonDirectNode>& nodes,
                     const LogicalType& type);

[[gnu::always_inline]] inline bool DecodeFastJson(
  JsonDirectFast fast, simdjson::ondemand::value& value, data_ptr_t data,
  idx_t row, const char* readable_end) {
  switch (fast) {
    case JsonDirectFast::BIGINT:
      return !value.get_int64().get(reinterpret_cast<int64_t*>(data)[row]);
    case JsonDirectFast::INTEGER: {
      int64_t integer;
      if (!value.get_int64().get(integer) &&
          integer >= std::numeric_limits<int32_t>::min() &&
          integer <= std::numeric_limits<int32_t>::max()) {
        reinterpret_cast<int32_t*>(data)[row] = static_cast<int32_t>(integer);
        return true;
      }
      return false;
    }
    case JsonDirectFast::DOUBLE: {
      const auto token = value.raw_json_token();
      auto& result = reinterpret_cast<double*>(data)[row];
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
      MakeString(content.data(), content.size(), readable_end,
                 reinterpret_cast<string_t*>(data)[row]);
      return true;
    }
    default:
      return false;
  }
}

class JsonDirectDecoder {
 public:
  JsonDirectDecoder(const std::vector<JsonDirectNode>& nodes,
                    JSONTransformOptions& options, JSONTreeParser& parser,
                    JSONStringWriter& writer);

  void Bind(idx_t id, Vector& vector, idx_t capacity);
  void Reserve(idx_t id, idx_t from, idx_t capacity);
  void BindBase(idx_t id, optional_ptr<const Vector> base);
  bool DecodeRecord(idx_t id, simdjson::ondemand::value& value, idx_t row,
                    idx_t from);
  void DefaultRecord(idx_t id, idx_t row, idx_t from);
  [[gnu::always_inline]] bool Decode(idx_t id, simdjson::ondemand::value& value,
                                     idx_t row) {
    const auto kind = nodes[id].kind;
    if (ABSL_PREDICT_TRUE(kind == JsonDirectKind::VALUE ||
                          kind == JsonDirectKind::STRING)) {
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
  JsonDecodeStatus DecodeDocument(idx_t id,
                                  simdjson::ondemand::parser& document_parser,
                                  optional_ptr<JSONParserBuffers> memory,
                                  const char* json, idx_t len, idx_t readable,
                                  idx_t row);
  [[gnu::always_inline]] JsonDecodeStatus DecodeContainer(
    idx_t id, simdjson::ondemand::parser& document_parser,
    optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
    idx_t readable, idx_t row) {
    simdjson::ondemand::document document;
    auto code = ReserveJSONParser(document_parser, len);
    if (!code) {
      code = document_parser.iterate(json, len, readable).get(document);
    }
    ThrowAllocation(code, memory);
    if (code) {
      return JsonDecodeStatus::SYNTAX;
    }
    return DecodeIterated(id, document, document_parser, memory, json, len,
                          readable, row);
  }
  [[gnu::always_inline]] JsonDecodeStatus DecodeIterated(
    idx_t id, simdjson::ondemand::document& document,
    simdjson::ondemand::parser& document_parser,
    optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
    idx_t readable, idx_t row) {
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
  [[gnu::noinline]] JsonDecodeStatus DecodeScalarDocument(
    idx_t id, simdjson::ondemand::parser& document_parser,
    optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
    idx_t row);
  JsonDecodeStatus DecodeWrapped(idx_t id,
                                 simdjson::ondemand::parser& document_parser,
                                 optional_ptr<JSONParserBuffers> memory,
                                 const char* json, idx_t len, idx_t readable,
                                 idx_t row);
  JsonDecodeStatus Failure();
  [[gnu::noinline]] optional_ptr<const JsonKeyHint> UnescapedHint(
    const JsonKeyMap& keys, simdjson::ondemand::field& field);
  [[gnu::noinline]] void NoteError(JsonObjectError error,
                                   const JsonKeyHint& hint,
                                   std::string_view escaped,
                                   JsonObjectError& pending,
                                   std::string_view& pending_key) {
    if (pending == JsonObjectError::NONE) {
      pending = error;
      pending_key =
        &hint == &key_scratch ? std::string_view(hint.key) : escaped;
    }
  }
  template<bool UNESCAPE, bool RETRY_ON_PENDING, typename INTERCEPT,
           typename SKIP, typename FORGET, typename TAKE>
  [[gnu::always_inline]] JsonFieldsEnd Fields(
    simdjson::ondemand::object& object, const JsonKeyMap& keys,
    irs::TrackedVector<JsonKeyHint>& hints, uint8_t* found, bool unknown_error,
    bool duplicate_error, JsonObjectError& pending,
    std::string_view& pending_key, INTERCEPT&& intercept, SKIP&& skip,
    FORGET&& forget, TAKE&& take) {
    idx_t position = 0;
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
      const auto column = hint->column;
      const bool known = column != DConstants::INVALID_INDEX;
      if (!known || ABSL_PREDICT_FALSE(found[column] != 0)) {
        if (ABSL_PREDICT_FALSE(known ? duplicate_error &&
                                         found[column] == hint->strength
                                     : unknown_error)) {
          if constexpr (RETRY_ON_PENDING) {
            return JsonFieldsEnd::RETRY;
          } else {
            NoteError(
              known ? JsonObjectError::DUPLICATE : JsonObjectError::UNKNOWN,
              *hint, escaped, pending, pending_key);
          }
        }
        if (!known || found[column] >= hint->strength) {
          if (!skip(field)) {
            return JsonFieldsEnd::STOPPED;
          }
          continue;
        }
        if (found[column] == JsonKeyMap::FOLDED && !forget(column)) {
          return JsonFieldsEnd::TWO_SPELLINGS;
        }
      }
      found[column] = hint->strength;
      if (!take(column, field)) {
        return JsonFieldsEnd::STOPPED;
      }
    }
    return JsonFieldsEnd::DONE;
  }
  template<typename INTERCEPT>
  bool FindTwoSpellings(simdjson::ondemand::object& object,
                        const JsonKeyMap& keys, uint8_t* found, idx_t count,
                        INTERCEPT&& intercept) {
    memset(found, 0, count);
    NoteSpellings(object, keys, found, intercept);
    bool two = false;
    for (idx_t column = 0; column < count; column++) {
      const bool both =
        found[column] == (JsonKeyMap::FOLDED | JsonKeyMap::EXACT);
      found[column] = both ? JsonKeyMap::EXACT_EXPECTED : 0;
      two = two || both;
    }
    return two;
  }
  template<typename INTERCEPT>
  void NoteSpellings(simdjson::ondemand::object& object, const JsonKeyMap& keys,
                     uint8_t* found, INTERCEPT&& intercept) {
    for (auto field_result : object) {
      simdjson::ondemand::field field;
      if (std::move(field_result).get(field)) {
        return;
      }
      if (intercept(field)) {
        continue;
      }
      const auto hint = UnescapedHint(keys, field);
      if (hint && hint->column != DConstants::INVALID_INDEX) {
        found[hint->column] |= hint->strength;
      }
    }
  }
  void Null(idx_t id, idx_t row);
  bool Forget(idx_t id, idx_t row) {
    if (failed && first_error_row == current_row) {
      return false;
    }
    Null(id, row);
    return true;
  }
  bool Finish(idx_t id, idx_t count);
  Vector& Target(idx_t id) { return *states[id].target; }
  [[gnu::always_inline]] bool Shape(simdjson::ondemand::value& value,
                                    JsonShape& shape) {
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
  [[gnu::noinline]] bool OtherShape(simdjson::ondemand::value& value,
                                    simdjson::ondemand::json_type type,
                                    JsonShape& shape);
  [[gnu::always_inline]] bool Accepts(simdjson::ondemand::value& value) {
    JSONCheckVisitor checker;
    return ABSL_PREDICT_TRUE(!value.visit(checker)) ||
           parser.ParseValue(value, value.raw_json_token().data(),
                             document_end);
  }
  bool Fail(std::string message);
  bool FailExpected(const char* expected, simdjson::ondemand::value& value);
  const JSONNode* ErrorNode(std::string_view text);
  const JSONNode* ErrorNode(simdjson::ondemand::value& value);
  std::string ErrorValue(simdjson::ondemand::value& value);
  std::string ErrorText(std::string_view text);
  void Reset(bool keep_going_p) {
    conversion = false;
    keep_going = keep_going_p;
    failed = false;
    first_error.clear();
    first_error_row = 0;
    current_row = 0;
  }
  bool Failed() const { return failed; }
  const std::string& FirstError() const { return first_error; }
  idx_t FirstErrorRow() const { return first_error_row; }

 public:
  const char* readable_end = nullptr;
  const char* document_end = nullptr;
  optional_ptr<const JSONSource> source;
  idx_t current_row = 0;
  JsonKeyHint key_scratch;

 private:
  void Refresh(idx_t id, idx_t from, idx_t capacity);
  template<bool SPELLINGS_KNOWN = false>
  bool Struct(idx_t id, simdjson::ondemand::value& value, idx_t row);
  [[gnu::noinline]] bool StructOfTwoSpellings(idx_t id, const char* json,
                                              idx_t row, bool failed_before);
  bool List(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Map(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Other(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Mismatch(idx_t id, const char* expected,
                simdjson::ondemand::value& value, idx_t row);
  bool FinishGeometry(idx_t id, idx_t count);
  bool FinishAlias(idx_t id, idx_t count);
  void Own(idx_t id, idx_t from, idx_t capacity);
  bool Tuple(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Array(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Union(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool GeometryValue(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Alias(idx_t id, simdjson::ondemand::value& value, idx_t row);
  bool Json(idx_t id, simdjson::ondemand::value& value, idx_t row);
  [[gnu::noinline]] bool Record(idx_t id, simdjson::ondemand::value& value,
                                idx_t row);
  [[gnu::noinline]] bool RecordValue(idx_t id, simdjson::ondemand::value& value,
                                     idx_t row);
  [[gnu::noinline]] bool RecordLiteral(idx_t id,
                                       simdjson::ondemand::value& value,
                                       JsonShape shape, idx_t row);
  void TakeFromBase(idx_t id, idx_t row);
  void ThrowMismatch(idx_t id, const JSONNode& value, std::string_view key,
                     std::string_view element) const;
  void FinishRecord(idx_t id, idx_t count);
  void FinishDomain(idx_t id, std::vector<sel_t>& rows, idx_t count);
  void FinishLiterals(idx_t id);
  bool ValueText(simdjson::ondemand::value& value, Vector& target,
                 string_t& result);
  [[gnu::always_inline]] bool Leaf(idx_t id, simdjson::ondemand::value& value,
                                   idx_t row) {
    auto& node = nodes[id];
    auto& state = states[id];
    state.validity->SetValid(row);
    if (DecodeFastJson(node.fast, value, state.data, row, readable_end)) {
      return true;
    }
    auto& strings = state.strings ? *state.strings : *state.target;
    return Value(node.kind, state.data, *state.validity, strings, *state.target,
                 value, row);
  }
  bool Value(JsonDirectKind kind, data_ptr_t data, ValidityMask& validity,
             Vector& strings, Vector& vector, simdjson::ondemand::value& value,
             idx_t row);
  template<typename ERROR_TEXT>
  bool StringValue(JsonDirectKind kind, data_ptr_t data, ValidityMask& validity,
                   Vector& strings, Vector& vector, std::string_view text,
                   idx_t row, const ERROR_TEXT& error_text);
  bool CastScalar(const LogicalType& column_type, data_ptr_t data, idx_t row,
                  const JsonScalar& scalar);
  bool Scalar(simdjson::ondemand::value& value, JsonShape shape,
              bool raw_numbers, JsonScalar& scalar);
  bool Text(simdjson::ondemand::value& value, JsonShape shape, bool raw_numbers,
            Vector& target, string_t& result);
  [[gnu::always_inline]] static bool StringText(
    simdjson::ondemand::value& value, Vector& target, string_t& result) {
    std::string_view text;
    if (value.get_string().get(text)) {
      return false;
    }
    result = StringVector::AddStringOrBlob(target, text.data(), text.size());
    return true;
  }
  bool Skip(simdjson::ondemand::value& value, ValidityMask& validity,
            idx_t row);
  bool Special(simdjson::ondemand::value& value);
  JsonDecodeStatus DecodeKey(idx_t id, simdjson::ondemand::field& field,
                             std::string_view token, idx_t row);
  JsonDecodeStatus IterateWrapped(idx_t id,
                                  simdjson::ondemand::parser& document_parser,
                                  optional_ptr<JSONParserBuffers> memory,
                                  const char* json, idx_t len, idx_t readable,
                                  idx_t row);
  void Grow(idx_t id);

 private:
  const std::vector<JsonDirectNode>& nodes;
  JSONTransformOptions& options;
  CastParameters decimal_parameters;
  JSONTreeParser& parser;
  JSONStringWriter& writer;
  std::vector<JsonDirectNodeState> states;
  std::unique_ptr<JSONTreeParser> error_parser;
  std::unique_ptr<simdjson::ondemand::parser> key_parser;
  irs::TrackedVector<char> wrap;
  irs::TrackedVector<char> key_wrap;
  bool conversion = false;
  bool keep_going = false;
  bool failed = false;
  bool mismatched = false;
  std::string first_error;
  idx_t first_error_row = 0;
  idx_t base_row = 0;
};

}  // namespace duckdb

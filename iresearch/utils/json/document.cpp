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

#include "iresearch/utils/json/document.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>

#include <bit>

#include "iresearch/types/blob.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/json/parser_buffers.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/json/raw_reader.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "simdutf.h"
#ifdef __BMI2__
#include <immintrin.h>
#endif
#include <simdjson.h>
#include <simdjson/internal/json_escape.h>

#include <charconv>
#include <cmath>
#include <cstring>

namespace duckdb {

namespace ondemand = simdjson::ondemand;

double JSONNode::GetNumber() const {
  switch (type) {
    case JSONValueType::UNSIGNED_INTEGER:
      return static_cast<double>(unsigned_integer);
    case JSONValueType::SIGNED_INTEGER:
      return static_cast<double>(signed_integer);
    case JSONValueType::DOUBLE:
      return real;
    case JSONValueType::RAW: {
      double result;
      [[maybe_unused]] const auto parsed =
        TextParse::Float<TextForm::Json>(str, size, str + size, '.', result);
      SDB_ASSERT(parsed.Ok());
      return result;
    }
    default:
      return 0;
  }
}

const JSONNode* JSONNode::Get(std::string_view key) const {
  if (type != JSONValueType::OBJECT) {
    return nullptr;
  }
  auto member = First();
  for (uint32_t i = 0; i < size; i++) {
    if (member->GetString() == key) {
      return member + 1;
    }
    member = (member + 1)->Next();
  }
  return nullptr;
}

const JSONNode* JSONNode::Get(idx_t index) const {
  if (type != JSONValueType::ARRAY || index >= size) {
    return nullptr;
  }
  auto element = First();
  for (idx_t i = 0; i < index; i++) {
    element = element->Next();
  }
  return element;
}

static bool NodesEqual(const JSONNode& left, const JSONNode& right,
                       JSONNodePair& unequal) {
  if (left.type != right.type) {
    const bool left_int = left.IsInteger();
    if (!left_int || !right.IsInteger()) {
      return false;
    }
    const auto& signed_node =
      left.type == JSONValueType::SIGNED_INTEGER ? left : right;
    const auto& unsigned_node =
      left.type == JSONValueType::SIGNED_INTEGER ? right : left;
    return signed_node.signed_integer >= 0 &&
           signed_node.unsigned_integer == unsigned_node.unsigned_integer;
  }
  switch (left.type) {
    case JSONValueType::OBJECT: {
      if (left.size != right.size) {
        return false;
      }
      StackDepth::Check();
      auto cursor = right.First();
      uint32_t cursor_index = 0;
      auto member = left.First();
      for (uint32_t i = 0; i < left.size; i++) {
        const auto key = member->GetString();
        const JSONNode* other = nullptr;
        for (uint32_t step = 0; step < right.size; step++) {
          if (cursor_index == right.size) {
            cursor = right.First();
            cursor_index = 0;
          }
          auto candidate = cursor;
          cursor = (cursor + 1)->Next();
          cursor_index++;
          if (candidate->GetString() == key) {
            other = candidate + 1;
            break;
          }
        }
        if (!other || !JSONEquals(*(member + 1), *other, unequal)) {
          return false;
        }
        member = (member + 1)->Next();
      }
      return true;
    }
    case JSONValueType::ARRAY: {
      if (left.size != right.size) {
        return false;
      }
      StackDepth::Check();
      auto l = left.First();
      auto r = right.First();
      for (uint32_t i = 0; i < left.size; i++) {
        if (!JSONEquals(*l, *r, unequal)) {
          return false;
        }
        l = l->Next();
        r = r->Next();
      }
      return true;
    }
    case JSONValueType::STRING:
    case JSONValueType::RAW:
      return left.GetString() == right.GetString();
    case JSONValueType::BOOLEAN:
      return left.boolean == right.boolean;
    case JSONValueType::UNSIGNED_INTEGER:
    case JSONValueType::SIGNED_INTEGER:
    case JSONValueType::DOUBLE:
      return left.unsigned_integer == right.unsigned_integer;
    default:
      return true;
  }
}

bool JSONEquals(const JSONNode& left, const JSONNode& right,
                JSONNodePair& unequal) {
  if (NodesEqual(left, right, unequal)) {
    return true;
  }
  if (!unequal.left) {
    unequal = {&left, &right};
  }
  return false;
}

bool JSONEquals(const JSONNode& left, const JSONNode& right) {
  JSONNodePair unequal;
  return JSONEquals(left, right, unequal);
}

const char* JSONTypeDescription(const JSONNode& node) {
  switch (node.type) {
    case JSONValueType::RAW:
      return "raw";
    case JSONValueType::JSON_NULL:
      return "null";
    case JSONValueType::STRING:
      return "string";
    case JSONValueType::ARRAY:
      return "array";
    case JSONValueType::OBJECT:
      return "object";
    case JSONValueType::BOOLEAN:
      return node.boolean ? "true" : "false";
    case JSONValueType::UNSIGNED_INTEGER:
      return "uint";
    case JSONValueType::SIGNED_INTEGER:
      return "sint";
    case JSONValueType::DOUBLE:
      return "real";
    default:
      return "unknown";
  }
}

struct JSONBuildFrame {
  idx_t index;
  uint32_t count;
  bool object;
  ondemand::array_iterator element;
  ondemand::object_iterator member;
};

struct JSONWalkFrame {
  ondemand::object_iterator member;
  ondemand::array_iterator element;
  bool object;
  bool done;
  bool wild;
  idx_t begin;
  idx_t end;
  idx_t restore;
  uint64_t stamp;
  idx_t open;
  idx_t found;
  idx_t index;
  idx_t count;
};

static_assert(JSONTreeParser::PADDING >= simdjson::SIMDJSON_PADDING,
              "JSONTreeParser::PADDING covers simdjson's");

template<typename T>
struct JSONStateAllocator {
  using value_type = T;

  explicit JSONStateAllocator(Allocator& allocator_p)
    : allocator(&allocator_p) {}
  template<typename U>
  JSONStateAllocator(const JSONStateAllocator<U>& other)
    : allocator(other.allocator) {}

  T* allocate(size_t count) {
    return reinterpret_cast<T*>(allocator->AllocateData(count * sizeof(T)));
  }
  void deallocate(T* pointer, size_t count) {
    allocator->FreeData(data_ptr_cast(pointer), count * sizeof(T));
  }
  template<typename U>
  bool operator==(const JSONStateAllocator<U>& other) const {
    return allocator == other.allocator;
  }
  template<typename U>
  void construct(U* pointer) {
    ::new (static_cast<void*>(pointer)) U;
  }
  template<typename U, typename... ARGS>
  void construct(U* pointer, ARGS&&... args) {
    ::new (static_cast<void*>(pointer)) U(std::forward<ARGS>(args)...);
  }

  Allocator* allocator;
};

using JSONNodes = std::vector<JSONNode, JSONStateAllocator<JSONNode>>;

struct JSONTreeParserState {
  explicit JSONTreeParserState(Allocator& allocator)
    : buffers(allocator),
      nodes(JSONStateAllocator<JSONNode>(allocator)),
      strings(allocator) {
    parser.set_allocator(&buffers.callbacks);
  }

  JSONParserBuffers buffers;
  ondemand::parser parser;
  AllocatedData input;
  std::string_view utf8_replacement = "\xEF\xBF\xBD";
  std::string cleaned;
  std::string uncommaed;
  std::string checked;
  std::vector<idx_t> commas;
  std::vector<idx_t> words;
  bool lenient = false;
  JSONNodes nodes;
  std::vector<JSONBuildFrame> frames;
  std::vector<idx_t> open;
  ArenaAllocator strings;
  std::vector<uint32_t> active;
  std::vector<uint64_t> stamps;
  uint64_t stamp = 0;
  std::vector<JSONWalkFrame> walk;
  std::vector<idx_t> trailing;
};

bool ParseJSONInfOrNan(std::string_view token, double& result) {
  token = TrimJSONToken(token);
  const bool negative = token.starts_with('-');
  if (negative) {
    token.remove_prefix(1);
  }
  if (absl::EqualsIgnoreCase(token, "nan")) {
    result = std::numeric_limits<double>::quiet_NaN();
    return true;
  }
  if (absl::EqualsIgnoreCase(token, "inf") ||
      absl::EqualsIgnoreCase(token, "infinity")) {
    result = negative ? -std::numeric_limits<double>::infinity()
                      : std::numeric_limits<double>::infinity();
    return true;
  }
  return false;
}

static simdjson::error_code JSONRawToken(ondemand::value& value,
                                         std::string_view& token) {
  token = value.raw_json_token();
  return simdjson::SUCCESS;
}

static simdjson::error_code JSONRawToken(ondemand::document& document,
                                         std::string_view& token) {
  return document.raw_json_token().get(token);
}

static JSONNode MakeJSONNode(JSONValueType type) {
  JSONNode node;
  node.type = type;
  node.boolean = false;
  node.size = 0;
  node.unsigned_integer = 0;
  return node;
}

struct JSONBuildContext {
  JSONReadFlags flags;
  bool borrowed = false;
  JSONNodes& nodes;
  std::vector<JSONBuildFrame>& frames;
  optional_ptr<ArenaAllocator> keep;
  const char* input;
  const char* input_end;
  const char* original = nullptr;

  simdjson_inline JSONNode MakeString(JSONValueType type,
                                      std::string_view text) {
    auto node = MakeJSONNode(type);
    node.size = NumericCast<uint32_t>(text.size());
    const bool in_input = text.data() >= input && text.data() < input_end;
    node.boolean = type == JSONValueType::STRING && in_input;
    if (borrowed && in_input) {
      node.str = original ? original + (text.data() - input) : text.data();
      return node;
    }
    node.str = keep && !text.empty() ? Keep(text) : text.data();
    return node;
  }
  [[gnu::noinline]] const char* Keep(std::string_view text) {
    auto copy = keep->Allocate(text.size());
    memcpy(copy, text.data(), text.size());
    return const_char_ptr_cast(copy);
  }
};

class JSONNodeWriter {
 public:
  JSONNodeWriter(JSONBuildContext& context_p, std::vector<idx_t>& open_p,
                 idx_t reserve)
    : context(context_p),
      open(open_p),
      first(nullptr),
      out(nullptr),
      end(nullptr) {
    open.clear();
    Grow(context.nodes.size(), reserve);
  }

  simdjson_inline void Finish() { context.nodes.resize(Size()); }
  simdjson_inline idx_t Size() const { return NumericCast<idx_t>(out - first); }

  simdjson_inline void Open(JSONValueType type) {
    open.push_back(Size());
    Add() = MakeJSONNode(type);
  }
  simdjson_inline void Close(uint32_t count) {
    auto& node = first[open.back()];
    open.pop_back();
    node.size = count;
    node.nodes = NumericCast<uint64_t>(out - &node);
  }
  simdjson_inline void String(std::string_view value) {
    Add() = context.MakeString(JSONValueType::STRING, value);
  }
  simdjson_inline void SignedInteger(int64_t value) {
    auto& node = Add();
    node = MakeJSONNode(JSONValueType::SIGNED_INTEGER);
    node.signed_integer = value;
  }
  simdjson_inline void UnsignedInteger(uint64_t value) {
    auto& node = Add();
    node = MakeJSONNode(JSONValueType::UNSIGNED_INTEGER);
    node.unsigned_integer = value;
  }
  simdjson_inline void Double(double value) {
    auto& node = Add();
    node = MakeJSONNode(JSONValueType::DOUBLE);
    node.real = value;
  }
  simdjson_inline void RawNumber(const char* text) {
    auto end = text;
    while (end != context.input_end &&
           (absl::ascii_isdigit(*end) || *end == '-' || *end == '+' ||
            *end == '.' || (*end | 0x20) == 'e')) {
      end++;
    }
    Add() = context.MakeString(JSONValueType::RAW,
                               std::string_view(text, end - text));
  }
  simdjson_inline void Boolean(bool value) {
    auto& node = Add();
    node = MakeJSONNode(JSONValueType::BOOLEAN);
    node.boolean = value;
  }
  simdjson_inline void Null() {
    Add() = MakeJSONNode(JSONValueType::JSON_NULL);
  }

 private:
  simdjson_inline JSONNode& Add() {
    if (simdjson_unlikely(out == end)) {
      GrowFull();
    }
    return *out++;
  }
  [[gnu::noinline]] void GrowFull() {
    const auto used = Size();
    Grow(used, std::max<idx_t>(used, 16));
  }
  void Grow(idx_t used, idx_t extra) {
    context.nodes.resize(used + extra);
    first = context.nodes.data();
    out = first + used;
    end = first + context.nodes.size();
  }

  JSONBuildContext& context;
  std::vector<idx_t>& open;
  JSONNode* first;
  JSONNode* out;
  JSONNode* end;
};

template<bool RAW_NUMBERS>
class JSONNodeVisitor {
 public:
  JSONNodeVisitor(JSONBuildContext& context, std::vector<idx_t>& open,
                  idx_t len)
    : writer(context, open, len / 8 + 16) {}

  void Finish() { writer.Finish(); }

  simdjson_inline simdjson::error_code on_object_start() {
    writer.Open(JSONValueType::OBJECT);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_object_end(uint32_t count) {
    writer.Close(count);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_array_start() {
    writer.Open(JSONValueType::ARRAY);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_array_end(uint32_t count) {
    writer.Close(count);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_key(std::string_view key) {
    writer.String(key);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_string(std::string_view value) {
    writer.String(value);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_int64(int64_t value,
                                                const char* text) {
    if constexpr (RAW_NUMBERS) {
      writer.RawNumber(text);
    } else {
      writer.SignedInteger(value);
    }
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_uint64(uint64_t value,
                                                 const char* text) {
    if constexpr (RAW_NUMBERS) {
      writer.RawNumber(text);
    } else {
      writer.UnsignedInteger(value);
    }
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_double(double value,
                                                 const char* text) {
    if constexpr (RAW_NUMBERS) {
      writer.RawNumber(text);
    } else {
      writer.Double(value);
    }
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_bool(bool value) {
    writer.Boolean(value);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_null() {
    writer.Null();
    return simdjson::SUCCESS;
  }

 private:
  JSONNodeWriter writer;
};

template<typename VISIT>
static simdjson::error_code VisitJSONNodes(JSONBuildContext& context,
                                           std::vector<idx_t>& open, idx_t len,
                                           VISIT&& visit) {
  const auto build = [&](auto visitor) {
    const auto code = visit(visitor);
    if (!code) {
      visitor.Finish();
    }
    return code;
  };
  return HasFlag(context.flags, JSONReadFlags::NUMBER_AS_RAW)
           ? build(JSONNodeVisitor<true>(context, open, len))
           : build(JSONNodeVisitor<false>(context, open, len));
}

struct JSONRootSizeVisitor : JSONCheckVisitor {
  simdjson::error_code on_object_start() {
    depth++;
    return simdjson::SUCCESS;
  }
  simdjson::error_code on_object_end(uint32_t count) { return Close(count); }
  simdjson::error_code on_array_start() {
    depth++;
    return simdjson::SUCCESS;
  }
  simdjson::error_code on_array_end(uint32_t count) { return Close(count); }

  simdjson::error_code Close(uint32_t count) {
    if (--depth == 0) {
      root_size = count;
    }
    return simdjson::SUCCESS;
  }

  idx_t depth = 0;
  optional_idx root_size;
};

template<typename VALUE>
static simdjson::error_code ReadJSONNumberOf(VALUE& value,
                                             std::string_view token,
                                             JSONReadFlags flags,
                                             JSONNumberRaw raw,
                                             JSONNumber& result) {
  const bool special_sign =
    token.size() > 1 && token[0] == '-' && !absl::ascii_isdigit(token[1]);
  if (special_sign && HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN) &&
      ParseJSONInfOrNan(token, result.real)) {
    result.kind = HasFlag(flags, JSONReadFlags::INF_AND_NAN_AS_RAW)
                    ? JSONNumberKind::RAW
                    : JSONNumberKind::DOUBLE;
    return simdjson::SUCCESS;
  }
  if (raw == JSONNumberRaw::UNCHECKED) {
    result.kind = JSONNumberKind::RAW;
    return simdjson::SUCCESS;
  }
  ondemand::number number;
  const auto error = value.get_number().get(number);
  if (error == simdjson::BIGINT_ERROR || error == simdjson::NUMBER_ERROR) {
    double real;
    const auto parsed = TextParse::Float<TextForm::Json>(
      token.data(), token.size(), token.data() + token.size(), '.', real);
    if (!parsed.Ok()) {
      return simdjson::NUMBER_ERROR;
    }
    const bool overflow = std::isinf(real);
    const bool big = error == simdjson::BIGINT_ERROR || overflow;
    if (HasFlag(flags, JSONReadFlags::NUMBER_AS_RAW) ||
        (big && HasFlag(flags, JSONReadFlags::BIGNUM_AS_RAW))) {
      result.kind = JSONNumberKind::RAW;
      return simdjson::SUCCESS;
    }
    if (overflow && !HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN)) {
      return simdjson::NUMBER_ERROR;
    }
    result.kind = JSONNumberKind::DOUBLE;
    result.real = real;
    return simdjson::SUCCESS;
  }
  if (error) {
    return error;
  }
  if (raw == JSONNumberRaw::CHECKED) {
    result.kind = JSONNumberKind::RAW;
    return simdjson::SUCCESS;
  }
  switch (number.get_number_type()) {
    case ondemand::number_type::signed_integer:
      result.kind = JSONNumberKind::SIGNED;
      result.signed_integer = number.get_int64();
      return simdjson::SUCCESS;
    case ondemand::number_type::unsigned_integer:
      result.kind = JSONNumberKind::UNSIGNED;
      result.unsigned_integer = number.get_uint64();
      return simdjson::SUCCESS;
    default:
      result.kind = JSONNumberKind::DOUBLE;
      result.real = number.get_double();
      return simdjson::SUCCESS;
  }
}

simdjson::error_code ReadJSONNumber(ondemand::value& value,
                                    std::string_view token, JSONReadFlags flags,
                                    JSONNumberRaw raw, JSONNumber& result) {
  return ReadJSONNumberOf(value, token, flags, raw, result);
}

template<typename VALUE>
static simdjson::error_code BuildJSONNumber(VALUE& value,
                                            JSONBuildContext& context) {
  std::string_view token;
  if (auto error = JSONRawToken(value, token)) {
    return error;
  }
  token = TrimJSONToken(token);
  JSONNumber number;
  const auto raw = HasFlag(context.flags, JSONReadFlags::NUMBER_AS_RAW)
                     ? JSONNumberRaw::CHECKED
                     : JSONNumberRaw::NEVER;
  if (auto error = ReadJSONNumberOf(value, token, context.flags, raw, number)) {
    return error;
  }
  if (number.kind == JSONNumberKind::RAW) {
    context.nodes.push_back(context.MakeString(JSONValueType::RAW, token));
    return simdjson::SUCCESS;
  }
  JSONNode node;
  switch (number.kind) {
    case JSONNumberKind::SIGNED:
      node = MakeJSONNode(JSONValueType::SIGNED_INTEGER);
      node.signed_integer = number.signed_integer;
      break;
    case JSONNumberKind::UNSIGNED:
      node = MakeJSONNode(JSONValueType::UNSIGNED_INTEGER);
      node.unsigned_integer = number.unsigned_integer;
      break;
    default:
      node = MakeJSONNode(JSONValueType::DOUBLE);
      node.real = number.real;
      break;
  }
  context.nodes.push_back(node);
  return simdjson::SUCCESS;
}

template<typename VALUE>
static simdjson::error_code BuildJSONInfOrNan(VALUE& value,
                                              JSONBuildContext& context,
                                              simdjson::error_code error) {
  std::string_view token;
  double special;
  if (!HasFlag(context.flags, JSONReadFlags::ALLOW_INF_AND_NAN) ||
      JSONRawToken(value, token) || !ParseJSONInfOrNan(token, special)) {
    return error;
  }
  if (HasFlag(context.flags, JSONReadFlags::INF_AND_NAN_AS_RAW)) {
    context.nodes.push_back(
      context.MakeString(JSONValueType::RAW, TrimJSONToken(token)));
    return simdjson::SUCCESS;
  }
  auto node = MakeJSONNode(JSONValueType::DOUBLE);
  node.real = special;
  context.nodes.push_back(node);
  return simdjson::SUCCESS;
}

template<typename VALUE>
static simdjson::error_code StartJSONValue(VALUE& value,
                                           JSONBuildContext& context) {
  auto& nodes = context.nodes;
  const bool replace =
    HasFlag(context.flags, JSONReadFlags::ALLOW_INVALID_UNICODE);
  ondemand::json_type type;
  if (value.type().get(type)) {
    return simdjson::INCORRECT_TYPE;
  }
  switch (type) {
    case ondemand::json_type::object: {
      ondemand::object object;
      if (auto error = value.get_object().get(object)) {
        return error;
      }
      JSONBuildFrame frame{nodes.size(), 0, true, {}, {}};
      if (auto error = std::move(object).begin().get(frame.member)) {
        return error;
      }
      nodes.push_back(MakeJSONNode(JSONValueType::OBJECT));
      context.frames.push_back(frame);
      return simdjson::SUCCESS;
    }
    case ondemand::json_type::array: {
      ondemand::array array;
      if (auto error = value.get_array().get(array)) {
        return error;
      }
      JSONBuildFrame frame{nodes.size(), 0, false, {}, {}};
      if (auto error = std::move(array).begin().get(frame.element)) {
        return error;
      }
      nodes.push_back(MakeJSONNode(JSONValueType::ARRAY));
      context.frames.push_back(frame);
      return simdjson::SUCCESS;
    }
    case ondemand::json_type::string: {
      std::string_view text;
      if (auto error = value.get_string(replace).get(text)) {
        return error;
      }
      nodes.push_back(context.MakeString(JSONValueType::STRING, text));
      return simdjson::SUCCESS;
    }
    case ondemand::json_type::number:
      return BuildJSONNumber(value, context);
    case ondemand::json_type::boolean: {
      bool boolean;
      if (auto error = value.get_bool().get(boolean)) {
        std::string_view token;
        if (error != simdjson::INCORRECT_TYPE || JSONRawToken(value, token) ||
            token.empty()) {
          return error;
        }
        return token[0] == 't' ? simdjson::T_ATOM_ERROR
                               : simdjson::F_ATOM_ERROR;
      }
      auto node = MakeJSONNode(JSONValueType::BOOLEAN);
      node.boolean = boolean;
      nodes.push_back(node);
      return simdjson::SUCCESS;
    }
    case ondemand::json_type::null: {
      bool is_null = false;
      auto error = value.is_null().get(is_null);
      if (error && error != simdjson::INCORRECT_TYPE) {
        return error;
      }
      if (!is_null) {
        return BuildJSONInfOrNan(value, context, simdjson::N_ATOM_ERROR);
      }
      nodes.push_back(MakeJSONNode(JSONValueType::JSON_NULL));
      return simdjson::SUCCESS;
    }
    default:
      return BuildJSONInfOrNan(value, context, simdjson::TAPE_ERROR);
  }
}

static void AdvanceJSONFrame(JSONBuildFrame& frame) {
  if (frame.object) {
    ++frame.member;
  } else {
    ++frame.element;
  }
}

template<typename VALUE>
static simdjson::error_code BuildJSONValue(VALUE& root,
                                           JSONBuildContext& context) {
  auto& nodes = context.nodes;
  auto& frames = context.frames;
  const bool replace =
    HasFlag(context.flags, JSONReadFlags::ALLOW_INVALID_UNICODE);
  if (auto error = StartJSONValue(root, context)) {
    return error;
  }
  while (!frames.empty()) {
    auto& frame = frames.back();
    const bool more = frame.object
                        ? frame.member != ondemand::object_iterator{}
                        : frame.element != ondemand::array_iterator{};
    if (!more) {
      auto& node = nodes[frame.index];
      node.size = frame.count;
      node.nodes = nodes.size() - frame.index;
      frames.pop_back();
      if (!frames.empty()) {
        AdvanceJSONFrame(frames.back());
      }
      continue;
    }
    frame.count++;
    const auto depth = frames.size();
    if (frame.object) {
      ondemand::field field;
      if (auto error = (*frame.member).get(field)) {
        return error;
      }
      std::string_view key;
      if (auto error = field.unescaped_key(replace).get(key)) {
        return error;
      }
      nodes.push_back(context.MakeString(JSONValueType::STRING, key));
      if (auto error = StartJSONValue(field.value(), context)) {
        return error;
      }
    } else {
      ondemand::value child;
      if (auto error = (*frame.element).get(child)) {
        return error;
      }
      if (auto error = StartJSONValue(child, context)) {
        return error;
      }
    }
    if (frames.size() == depth) {
      AdvanceJSONFrame(frames.back());
    }
  }
  return simdjson::SUCCESS;
}

static const char* JSONErrorMessage(simdjson::error_code error) {
  switch (error) {
    case simdjson::EMPTY:
      return "input data is empty";
    case simdjson::UTF8_ERROR:
      return "invalid utf-8 encoding in string";
    case simdjson::STRING_ERROR:
      return "invalid escaped sequence in string";
    case simdjson::UNESCAPED_CHARS:
      return "unexpected control character in string";
    case simdjson::INCOMPLETE_ARRAY_OR_OBJECT:
      return "unexpected end of data";
    case simdjson::NUMBER_ERROR:
    case simdjson::BIGINT_ERROR:
      return "invalid number";
    case simdjson::T_ATOM_ERROR:
      return "invalid literal, expected 'true'";
    case simdjson::F_ATOM_ERROR:
      return "invalid literal, expected 'false'";
    case simdjson::N_ATOM_ERROR:
      return "invalid literal, expected 'null'";
    case simdjson::INCORRECT_TYPE:
      return "unexpected character, expected a JSON value";
    case simdjson::DEPTH_ERROR:
      return "the document is nested too deeply";
    case simdjson::CAPACITY:
      return "the document is too large";
    case simdjson::TRAILING_CONTENT:
      return "unexpected content after document";
    default:
      return "unexpected character";
  }
}

static optional_idx ParseInto(JSONTreeParserState& st, JSONReadFlags flags,
                              const char* data, idx_t len, idx_t readable,
                              bool append, bool borrowed, JSONParseError& error,
                              optional_ptr<idx_t> consumed = nullptr);

JSONTreeParser::JSONTreeParser(JSONReadFlags flags_p, Allocator& allocator)
  : flags(flags_p), state(std::make_unique<JSONTreeParserState>(allocator)) {
  SetFlags(flags_p);
}

JSONTreeParser::~JSONTreeParser() = default;
JSONTreeParser::JSONTreeParser(JSONTreeParser&& other) noexcept = default;

void JSONTreeParser::SetFlags(JSONReadFlags flags_p) { flags = flags_p; }

void JSONTreeParser::SetUtf8Replacement(std::string_view replacement) {
  state->utf8_replacement = replacement;
}

idx_t JSONTreeParser::NodeCount() const { return state->nodes.size(); }

void JSONTreeParser::Clear() {
  state->nodes.clear();
  state->strings.Reset();
}

const JSONNode* JSONTreeParser::Node(idx_t index) const {
  return state->nodes.data() + index;
}

const JSONNode* JSONTreeParser::Parse(const char* data, idx_t len,
                                      JSONParseError& error) {
  state->nodes.clear();
  auto root = ParseInto(*state, flags, data, len, len, false, false, error);
  return root.IsValid() ? state->nodes.data() + root.GetIndex() : nullptr;
}

const JSONNode* JSONTreeParser::ParseBorrowed(const char* data, idx_t len,
                                              JSONParseError& error) {
  state->nodes.clear();
  auto root = ParseInto(*state, flags, data, len, len, false, true, error);
  return root.IsValid() ? state->nodes.data() + root.GetIndex() : nullptr;
}

optional_idx JSONTreeParser::ParseAppend(const char* data, idx_t len,
                                         JSONParseError& error) {
  return ParseInto(*state, flags, data, len, len, true, false, error);
}

optional_idx JSONTreeParser::ParseAppendBorrowed(const char* data, idx_t len,
                                                 JSONParseError& error) {
  return ParseInto(*state, flags, data, len, len, true, true, error);
}

optional_idx JSONTreeParser::ParseAppend(const char* data, idx_t len,
                                         idx_t readable,
                                         JSONParseError& error) {
  return ParseInto(*state, flags, data, len, readable, true, false, error);
}

const JSONNode* JSONTreeParser::ParsePrefix(const char* data, idx_t len,
                                            idx_t& consumed,
                                            JSONParseError& error) {
  state->nodes.clear();
  auto root =
    ParseInto(*state, flags, data, len, len, false, false, error, &consumed);
  return root.IsValid() ? state->nodes.data() + root.GetIndex() : nullptr;
}

static simdjson::error_code DiagnoseJSONRoot(const char* data, idx_t len,
                                             JSONReadFlags flags,
                                             simdjson::error_code code,
                                             idx_t& position) {
  const idx_t start = JsonSkipSpace(data, len, 0);
  if (start == len) {
    return code;
  }
  const std::string_view rest(data + start, len - start);
  const auto literal = [&](std::string_view keyword,
                           simdjson::error_code atom_error) {
    const bool complete = rest.size() >= keyword.size() &&
                          rest.substr(0, keyword.size()) == keyword &&
                          (rest.size() == keyword.size() ||
                           !absl::ascii_isalpha(rest[keyword.size()]));
    if (complete) {
      return code;
    }
    position = start;
    return atom_error;
  };
  switch (rest[0]) {
    case 't':
      return literal("true", simdjson::T_ATOM_ERROR);
    case 'f':
      return literal("false", simdjson::F_ATOM_ERROR);
    case 'n':
      return literal("null", simdjson::N_ATOM_ERROR);
    case '{':
    case '[':
    case '"':
    case '-':
      return code;
    case 'N':
    case 'I':
    case '+':
      if (HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN)) {
        return code;
      }
      break;
    default:
      if (absl::ascii_isdigit(rest[0])) {
        return code;
      }
      break;
  }
  position = start;
  return simdjson::INCORRECT_TYPE;
}

static optional_idx JSONEscapeUnit(const char* data, idx_t len, idx_t pos) {
  if (pos + 6 > len || data[pos] != '\\' || data[pos + 1] != 'u') {
    return optional_idx();
  }
  idx_t unit = 0;
  for (idx_t i = pos + 2; i < pos + 6; i++) {
    if (!absl::IsHexDigit(data[i])) {
      return optional_idx();
    }
    unit = unit * 16 + static_cast<idx_t>(absl::HexDigitValue(data[i]));
  }
  return unit;
}

static optional_idx JSONStringFault(const char* data, idx_t len,
                                    const char*& message) {
  bool in_string = false;
  for (idx_t i = 0; i < len; i++) {
    const auto c = static_cast<uint8_t>(data[i]);
    if (!in_string || c == '"') {
      in_string = c == '"' ? !in_string : in_string;
      continue;
    }
    if (c < 0x20) {
      message = "unexpected control character in string";
      return i;
    }
    if (c != '\\' || i + 1 >= len) {
      continue;
    }
    switch (data[i + 1]) {
      case '"':
      case '\\':
      case '/':
      case 'b':
      case 'f':
      case 'n':
      case 'r':
      case 't':
        i++;
        continue;
      case 'u':
        break;
      default:
        message = "invalid escaped sequence in string";
        return i;
    }
    const auto unit = JSONEscapeUnit(data, len, i);
    if (!unit.IsValid()) {
      message = "invalid escaped sequence in string";
      return i;
    }
    if (unit.GetIndex() >= 0xDC00 && unit.GetIndex() <= 0xDFFF) {
      message = "invalid high surrogate in string";
      return i;
    }
    if (unit.GetIndex() >= 0xD800 && unit.GetIndex() <= 0xDBFF) {
      const auto low = JSONEscapeUnit(data, len, i + 6);
      if (!low.IsValid() || low.GetIndex() < 0xDC00 ||
          low.GetIndex() > 0xDFFF) {
        message = "no low surrogate in string";
        return i;
      }
      i += 6;
    }
    i += 5;
  }
  return optional_idx();
}

static optional_idx JSONParseFailure(JSONParseError& error, const char* message,
                                     idx_t position) {
  error.has_error = true;
  error.message = message;
  error.position = position;
  return optional_idx();
}

static optional_idx RootContainerEnd(const char* data, idx_t len) {
  const idx_t pos = JsonSkipSpace(data, len, 0);
  if (pos == len || (data[pos] != '[' && data[pos] != '{')) {
    return optional_idx();
  }
  const idx_t end = JsonContainerEnd(data + pos, len - pos);
  return end == DConstants::INVALID_INDEX ? optional_idx()
                                          : optional_idx(pos + end);
}

static void FindJSONLenientTokens(const char* data, idx_t len,
                                  std::vector<idx_t>& commas,
                                  std::vector<idx_t>* words,
                                  char* copy = nullptr) {
  commas.clear();
  if (words) {
    words->clear();
  }
  uint64_t escape_carry = 0;
  uint64_t in_string = 0;
  char previous = '[';
  optional_idx pending;
  ScanJsonBlocks(
    data, len, escape_carry, in_string, [&](const JsonBlock& block) {
      const idx_t offset = block.offset;
      if (copy) {
        memcpy(copy + offset, data + offset,
               std::min<idx_t>(CSV_BLOCK_BYTES, len - offset));
      }
      const uint64_t significant =
        ~block.vector.EqualAny(' ', '\n', '\r', '\t') & block.valid;
      const uint64_t outside = ~(block.strings | block.quotes);
      const uint64_t closers = block.Marks(']', '}') & outside;
      if (pending.IsValid() && significant) {
        if ((closers >> std::countr_zero(significant)) & 1) {
          commas.push_back(pending.GetIndex());
        }
        pending = optional_idx();
      }
      const uint64_t comma_bits = block.Marks(',') & outside;
#ifdef __BMI2__
      if (comma_bits) {
        const uint64_t blockers =
          (block.Marks('[', '{', ':') & outside) | comma_bits;
        const bool previous_blocks = previous == '[' || previous == '{' ||
                                     previous == ',' || previous == ':';
        const uint64_t eligible = _pext_u64(comma_bits, significant) &
                                  ~((_pext_u64(blockers, significant) << 1) |
                                    (previous_blocks ? 1 : 0));
        for (uint64_t found = _pdep_u64(
               eligible & (_pext_u64(closers, significant) >> 1), significant);
             found; found &= found - 1) {
          commas.push_back(offset + std::countr_zero(found));
        }
        const int last = std::popcount(significant) - 1;
        if ((eligible >> last) & 1) {
          pending = offset + 63 - std::countl_zero(significant);
        }
      }
#else
		    for (uint64_t bits = comma_bits; bits; bits &= bits - 1) {
			    const auto bit = std::countr_zero(bits);
			    const uint64_t before = significant & ((uint64_t(1) << bit) - 1);
			    const char prior = before ? data[offset + 63 - std::countl_zero(before)] : previous;
			    if (prior == '[' || prior == '{' || prior == ',' || prior == ':') {
				    continue;
			    }
			    const uint64_t after = bit == 63 ? 0 : significant & (~uint64_t(0) << (bit + 1));
			    if (!after) {
				    pending = offset + bit;
			    } else if ((closers >> std::countr_zero(after)) & 1) {
				    commas.push_back(offset + bit);
			    }
		    }
#endif
      if (words) {
        for (uint64_t starts = block.Marks('N', 'n', 'I', 'i') & outside;
             starts; starts &= starts - 1) {
          words->push_back(offset + std::countr_zero(starts));
        }
      }
      if (significant) {
        previous = data[offset + 63 - std::countl_zero(significant)];
      }
      return true;
    });
}

bool CopyWithoutJSONTrailingCommas(const char* data, idx_t len, char* out,
                                   std::vector<idx_t>& commas) {
  FindJSONLenientTokens(data, len, commas, nullptr, out);
  for (const auto comma : commas) {
    out[comma] = ' ';
  }
  return !commas.empty();
}

static bool HasJSONByteOrderMark(const char* data, idx_t len) {
  return StringUtil::StartsWithBOM(std::string_view(data, len));
}

static bool PadWithoutJSONTrailingCommas(std::string_view input,
                                         std::string& buffer,
                                         std::vector<idx_t>& commas) {
  bool found = false;
  buffer.resize_and_overwrite(
    input.size() + JSONTreeParser::PADDING, [&](char* out, size_t size) {
      found =
        CopyWithoutJSONTrailingCommas(input.data(), input.size(), out, commas);
      memset(out + input.size(), 0, JSONTreeParser::PADDING);
      return size;
    });
  return found;
}

static bool RemoveTrailingCommas(JSONTreeParserState& st, const char* data,
                                 idx_t len) {
  return PadWithoutJSONTrailingCommas(std::string_view(data, len), st.uncommaed,
                                      st.commas);
}

static bool JSONWordByte(char c) { return absl::ascii_isalpha(c); }

static bool StartsJSONToken(const char* data, idx_t begin) {
  if (begin > 0 && data[begin - 1] == '-') {
    begin--;
  }
  if (begin == 0) {
    return true;
  }
  const char before = data[begin - 1];
  return before == '[' || before == ',' || before == ':' || IsJsonSpace(before);
}

static const char* StrictJSONCopy(JSONTreeParserState& st, JSONReadFlags flags,
                                  const char* data, idx_t len) {
  const bool nan = HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN);
  const bool commas_allowed =
    HasFlag(flags, JSONReadFlags::ALLOW_TRAILING_COMMAS);
  if (!nan && !commas_allowed) {
    return data;
  }
  FindJSONLenientTokens(data, len, st.commas, nan ? &st.words : nullptr);
  bool copied = false;
  const auto copy = [&] {
    if (!copied) {
      st.checked.assign(data, len);
      copied = true;
    }
  };
  if (commas_allowed) {
    for (const auto comma : st.commas) {
      copy();
      st.checked[comma] = ' ';
    }
  }
  if (nan) {
    for (const auto begin : st.words) {
      if (!StartsJSONToken(data, begin)) {
        continue;
      }
      idx_t end = begin;
      while (end < len && JSONWordByte(data[end])) {
        end++;
      }
      double value;
      if (!ParseJSONInfOrNan(std::string_view(data + begin, end - begin),
                             value)) {
        continue;
      }
      copy();
      st.checked[begin] = '0';
      memset(&st.checked[begin + 1], ' ', end - begin - 1);
    }
  }
  return copied ? st.checked.data() : data;
}

static const char* LenientJSONInput(JSONTreeParserState& st,
                                    JSONReadFlags flags, const char* data,
                                    idx_t len) {
  if (!st.lenient || !HasFlag(flags, JSONReadFlags::ALLOW_TRAILING_COMMAS) ||
      !RemoveTrailingCommas(st, data, len)) {
    return data;
  }
  return st.uncommaed.data();
}

static optional_idx ParseCleanJSON(JSONTreeParserState& st, JSONReadFlags flags,
                                   const char* data, idx_t len, idx_t readable,
                                   bool append, bool borrowed,
                                   JSONParseError& error,
                                   optional_ptr<idx_t> consumed,
                                   const char* original = nullptr);

static optional_idx ParseInto(JSONTreeParserState& st, JSONReadFlags flags,
                              const char* data, idx_t len, idx_t readable,
                              bool append, bool borrowed, JSONParseError& error,
                              optional_ptr<idx_t> consumed) {
  if (HasJSONByteOrderMark(data, len)) {
    return JSONParseFailure(error, "byte order mark (BOM) is not supported", 0);
  }
  if (HasFlag(flags, JSONReadFlags::ALLOW_INVALID_UNICODE) &&
      !simdutf::validate_utf8(data, len)) {
    st.cleaned.clear();
    RepairUtf8(data, len, st.utf8_replacement, st.cleaned);
    data = st.cleaned.data();
    len = st.cleaned.size();
    readable = len;
    borrowed = false;
  }
  const idx_t padded = len + JSONTreeParser::PADDING;
  const char* original = borrowed ? data : nullptr;
  const char* lenient = LenientJSONInput(st, flags, data, len);
  if (lenient != data) {
    return ParseCleanJSON(st, flags, lenient, len, padded, append, borrowed,
                          error, consumed, original);
  }
  auto root = ParseCleanJSON(st, flags, data, len, readable, append, borrowed,
                             error, consumed);
  if (!root.IsValid() && HasFlag(flags, JSONReadFlags::ALLOW_TRAILING_COMMAS) &&
      RemoveTrailingCommas(st, data, len)) {
    JSONParseError retry;
    root = ParseCleanJSON(st, flags, st.uncommaed.data(), len, padded, append,
                          borrowed, retry, consumed, original);
    error = retry;
    st.lenient = root.IsValid();
  }
  return root;
}

static const char* PadJSONInput(JSONTreeParserState& st, const char* data,
                                idx_t len) {
  const idx_t readable = len + JSONTreeParser::PADDING;
  if (readable > st.input.GetSize()) {
    st.input = st.buffers.allocator.Allocate(
      std::max<idx_t>(readable, st.input.GetSize() * 2));
  }
  auto input = char_ptr_cast(st.input.get());
  CopyPaddedJSON(input, data, len);
  return input;
}

static optional_idx ParseCleanJSON(JSONTreeParserState& st, JSONReadFlags flags,
                                   const char* data, idx_t len, idx_t readable,
                                   bool append, bool borrowed,
                                   JSONParseError& error,
                                   optional_ptr<idx_t> consumed,
                                   const char* original) {
  if (readable < len + JSONTreeParser::PADDING) {
    const char* padded = borrowed ? JSONPaddingReadable(data, len) : nullptr;
    if (!padded) {
      if (borrowed && !original) {
        original = data;
      }
      padded = PadJSONInput(st, data, len);
    }
    data = padded;
    readable = len + JSONTreeParser::PADDING;
  }

  const idx_t root = st.nodes.size();
  st.frames.clear();
  JSONBuildContext context{
    .flags = flags,
    .borrowed = borrowed,
    .nodes = st.nodes,
    .frames = st.frames,
    .keep = append ? &st.strings : nullptr,
    .input = data,
    .input_end = data + len,
    .original = original,
  };
  st.buffers.ThrowIfFailed(ReserveJSONParser(st.parser, len));
  if (!consumed && len <= ondemand::parser::MAX_ONE_PASS_VISIT) {
    const auto code = VisitJSONNodes(context, st.open, len, [&](auto& visitor) {
      return st.parser.visit(simdjson::padded_string_view(data, len, readable),
                             visitor);
    });
    st.buffers.ThrowIfFailed(code);
    if (!code) {
      return root;
    }
    st.nodes.resize(root);
    st.frames.clear();
  }
  ondemand::document document;
  auto code = st.parser.iterate(data, len, readable).get(document);
  st.buffers.ThrowIfFailed(code);
  if (!code && !consumed && len > ondemand::parser::MAX_ONE_PASS_VISIT) {
    if (!VisitJSONNodes(context, st.open, len, [&](auto& visitor) {
          return document.visit(visitor);
        })) {
      return root;
    }
    st.nodes.resize(root);
  }
  const bool started = !code;
  std::string_view root_token;
  if (!code) {
    code = document.raw_json_token().get(root_token);
  }
  if (!code) {
    code = BuildJSONValue(document, context);
  }
  if (!code && consumed) {
    const char* end = root_token.data() + root_token.size();
    if (st.nodes[root].IsContainer()) {
      const char* location;
      end = document.at_end() || document.current_location().get(location)
              ? data + len
              : location;
    }
    *consumed = NumericCast<idx_t>(end - data);
  }
  if (!code && !consumed) {
    const bool trailing =
      st.nodes[root].IsContainer()
        ? !document.at_end()
        : root_token.data() + root_token.size() < data + len;
    if (trailing) {
      code = simdjson::TRAILING_CONTENT;
    }
  }
  if (code == simdjson::INCOMPLETE_ARRAY_OR_OBJECT && !consumed) {
    const auto root_end = RootContainerEnd(data, len);
    if (root_end.IsValid() && root_end.GetIndex() < len) {
      st.nodes.resize(root);
      const auto prefix_flags = static_cast<JSONReadFlags>(
        static_cast<uint32_t>(flags) &
        ~static_cast<uint32_t>(JSONReadFlags::ALLOW_INVALID_UNICODE));
      auto prefix = ParseInto(st, prefix_flags, data, root_end.GetIndex(),
                              readable, append, borrowed, error, nullptr);
      if (!prefix.IsValid()) {
        return prefix;
      }
      st.nodes.resize(root);
      return JSONParseFailure(error,
                              JSONErrorMessage(simdjson::TRAILING_CONTENT),
                              JsonSkipSpace(data, len, root_end.GetIndex()));
    }
  }
  if (code) {
    idx_t position = 0;
    const char* location;
    const bool scalar_root =
      !root_token.empty() && root_token[0] != '[' && root_token[0] != '{';
    if (code == simdjson::TRAILING_CONTENT && scalar_root) {
      position = JsonSkipSpace(
        data, len,
        NumericCast<idx_t>(root_token.data() + root_token.size() - data));
    } else if (started && !document.current_location().get(location)) {
      position = NumericCast<idx_t>(location - data);
    }
    code = DiagnoseJSONRoot(data, len, flags, code, position);
    if (code == simdjson::UNCLOSED_STRING ||
        code == simdjson::INCOMPLETE_ARRAY_OR_OBJECT ||
        (code != simdjson::EMPTY && position >= len)) {
      code = simdjson::INCOMPLETE_ARRAY_OR_OBJECT;
      position = len;
    }
    const char* message = code == simdjson::EMPTY && len == 0
                            ? "input length is 0"
                            : JSONErrorMessage(code);
    if (code == simdjson::STRING_ERROR || code == simdjson::UNESCAPED_CHARS) {
      const auto fault = JSONStringFault(data, len, message);
      position = fault.IsValid() ? fault.GetIndex() : position;
    } else if (code == simdjson::UTF8_ERROR) {
      position = simdutf::validate_utf8_with_errors(data, len).count;
    }
    st.nodes.resize(root);
    return JSONParseFailure(error, message, position);
  }
  return root;
}

static bool JSONVisitable(JSONReadFlags flags, const char* data, idx_t len) {
  constexpr auto rewritten = static_cast<uint32_t>(
    JSONReadFlags::ALLOW_INVALID_UNICODE | JSONReadFlags::NUMBER_AS_RAW);
  return (static_cast<uint32_t>(flags) & rewritten) == 0 &&
         !HasJSONByteOrderMark(data, len);
}

[[gnu::always_inline]] static const char* ReadableJSONInput(
  JSONTreeParserState& st, const char* data, idx_t len) {
  if (data == st.uncommaed.data()) {
    return data;
  }
  const char* readable = JSONPaddingReadable(data, len);
  return readable ? readable : PadJSONInput(st, data, len);
}

[[gnu::always_inline]] static simdjson::error_code IterateJSON(
  JSONTreeParserState& st, const char* input, idx_t len,
  ondemand::document& document) {
  auto code = ReserveJSONParser(st.parser, len);
  if (!code) {
    code = st.parser.iterate(input, len, len + JSONTreeParser::PADDING)
             .get(document);
  }
  st.buffers.ThrowIfFailed(code);
  return code;
}

template<typename V>
static simdjson::error_code VisitJSON(JSONTreeParserState& st,
                                      const char* input, idx_t len,
                                      V& visitor) {
  auto code = ReserveJSONParser(st.parser, len);
  if (!code) {
    code = st.parser.visit(
      simdjson::padded_string_view(input, len, len + JSONTreeParser::PADDING),
      visitor);
  }
  st.buffers.ThrowIfFailed(code);
  return code;
}

static simdjson::error_code ValidateJSON(
  JSONTreeParserState& st, const char* input, idx_t len,
  optional_ptr<optional_idx> root_size = nullptr) {
  if (len <= ondemand::parser::MAX_ONE_PASS_VISIT) {
    if (root_size) {
      JSONRootSizeVisitor sizer;
      const auto code = VisitJSON(st, input, len, sizer);
      *root_size = sizer.root_size;
      return code;
    }
    JSONCheckVisitor checker;
    return VisitJSON(st, input, len, checker);
  }
  ondemand::document document;
  if (auto error = IterateJSON(st, input, len, document)) {
    return error;
  }
  return document.validate();
}

template<typename VALUE>
const JSONNode* JSONTreeParser::ParseValue(VALUE& value, const char* input,
                                           const char* input_end) {
  auto& st = *state;
  st.nodes.clear();
  st.frames.clear();
  JSONBuildContext context{
    .flags = flags,
    .borrowed = true,
    .nodes = st.nodes,
    .frames = st.frames,
    .input = input,
    .input_end = input_end,
  };
  const auto error = VisitJSONNodes(
    context, st.open, 0, [&](auto& visitor) { return value.visit(visitor); });
  st.buffers.ThrowIfFailed(error);
  if (!error) {
    return st.nodes.data();
  }
  st.nodes.clear();
  st.frames.clear();
  if (BuildJSONValue(value, context)) {
    st.nodes.clear();
    return nullptr;
  }
  return st.nodes.data();
}

template const JSONNode* JSONTreeParser::ParseValue<ondemand::value>(
  ondemand::value& value, const char* input, const char* input_end);

bool JSONRewritePadded(JSONTreeParser& parser, JSONStringWriter& writer,
                       const char* json, idx_t len, bool wrap,
                       AllocatedData& out, idx_t& size, JSONParseError& error) {
  const idx_t offset = wrap ? 1 : 0;
  const idx_t capacity = JSONStringWriter::RewriteReserve(len);
  auto& allocator = Allocator::DefaultAllocator();
  out = allocator.Allocate(capacity + 2 * offset + JSONTreeParser::PADDING);
  bool in_place;
  if (!JSONWriteInto(writer, char_ptr_cast(out.get()) + offset, capacity,
                     in_place,
                     [&] { return parser.Write(json, len, writer, error); })) {
    return false;
  }
  size = writer.Size();
  if (!in_place) {
    out = allocator.Allocate(size + 2 * offset + JSONTreeParser::PADDING);
    memcpy(char_ptr_cast(out.get()) + offset, writer.View().data(), size);
  }
  if (wrap) {
    size = FinishWrappedJSON(char_ptr_cast(out.get()), size);
  } else {
    memset(char_ptr_cast(out.get()) + size, 0, JSONTreeParser::PADDING);
  }
  return true;
}

static bool JSONHasWhitespace(std::string_view text) {
  return FindSpecial(text, 0, MatchAny(' ', '\t', '\n', '\r')) != text.size();
}

static simdjson::error_code WriteMinifiedJSON(JSONStringWriter& writer,
                                              std::string_view text) {
  if (!JSONHasWhitespace(text)) {
    writer.Raw(text);
    return simdjson::SUCCESS;
  }
  auto out = writer.RawSpace(text.size());
  size_t size;
  if (auto error = simdjson::minify(text.data(), text.size(), out, size)) {
    return error;
  }
  writer.RawEnd(out + size);
  return simdjson::SUCCESS;
}

bool JSONTreeParser::Write(const char* data, idx_t len,
                           JSONStringWriter& writer, JSONParseError& error) {
  writer.Clear();
  bool written = false;
  if (!writer.Pretty() &&
      JSONReader::Read(*this, data, len, error,
                       [&](ondemand::document& document, const JSONSource&) {
                         if (auto failed = document.validate()) {
                           state->buffers.ThrowIfFailed(failed);
                           return simdjson::SUCCESS;
                         }
                         document.rewind();
                         std::string_view text;
                         if (auto failed = document.raw_json().get(text)) {
                           return failed;
                         }
                         writer.Clear();
                         written = true;
                         return WriteMinifiedJSON(writer, text);
                       }) &&
      written) {
    return true;
  }
  writer.Clear();
  auto root = Parse(data, len, error);
  if (!root) {
    return false;
  }
  writer.Value(*root);
  return true;
}

const char* JSONTypeName(JSONValueType type) {
  switch (type) {
    case JSONValueType::JSON_NULL:
      return "NULL";
    case JSONValueType::STRING:
      return "VARCHAR";
    case JSONValueType::ARRAY:
      return "ARRAY";
    case JSONValueType::OBJECT:
      return "OBJECT";
    case JSONValueType::BOOLEAN:
      return "BOOLEAN";
    case JSONValueType::UNSIGNED_INTEGER:
      return "UBIGINT";
    case JSONValueType::SIGNED_INTEGER:
      return "BIGINT";
    case JSONValueType::DOUBLE:
    case JSONValueType::RAW:
      return "DOUBLE";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unexpected JSON value type in JSONTypeName"));
  }
}

static void ResetNode(JSONPathNode& node, const JSONPathStep& step) {
  node.step = step;
  node.children.clear();
  node.keyed.clear();
  node.folded.clear();
  node.spread.clear();
  node.paths.clear();
  node.keys = 0;
  node.indexes = 0;
  node.from_end = false;
  node.wild = false;
}

void JSONPathTree::Clear() {
  if (nodes.empty()) {
    nodes.emplace_back();
  }
  ResetNode(nodes[0], JSONPathStep());
  size = 1;
  paths = 0;
  depth = 0;
  wildcard = false;
  descends = false;
}

bool JSONPathTree::Add(std::span<const JSONPathStep> steps, idx_t path) {
  idx_t id = 0;
  for (const auto& step : steps) {
    idx_t next = DConstants::INVALID_INDEX;
    for (const auto child : nodes[id].children) {
      const auto& known = nodes[child].step;
      if (known == step) {
        next = child;
      } else if ((step.fold || known.fold) && step.IsKey() && known.IsKey() &&
                 absl::EqualsIgnoreCase(known.key, step.key)) {
        return false;
      }
    }
    if (next == DConstants::INVALID_INDEX) {
      if (size == nodes.size()) {
        nodes.emplace_back();
      }
      ResetNode(nodes[size], step);
      auto& parent = nodes[id];
      const auto child = NumericCast<uint32_t>(size);
      parent.children.push_back(child);
      if (step.IsKey() && step.fold) {
        parent.folded.push_back(child);
      } else if (step.IsKey()) {
        parent.keyed.push_back({JSONKeyPrefix(step.key),
                                NumericCast<uint32_t>(step.key.size()), child});
      } else if (step.type == JSONPathStepType::MEMBERS ||
                 step.type == JSONPathStepType::DESCENT) {
        parent.spread.push_back(child);
      }
      parent.keys += step.IsKey();
      parent.indexes += step.IsIndex();
      parent.from_end = parent.from_end || step.from_end;
      const bool wild = !step.IsKey() && !step.IsIndex();
      parent.wild = parent.wild || wild;
      wildcard = wildcard || wild;
      descends = descends || step.type == JSONPathStepType::DESCENT;
      next = size++;
    }
    id = next;
  }
  nodes[id].paths.push_back(NumericCast<uint32_t>(path));
  depth = std::max<idx_t>(depth, steps.size());
  paths++;
  return true;
}

static IRS_FORCE_INLINE string_t KeepJSONText(ArenaAllocator& arena,
                                              std::string_view text,
                                              bool borrow) {
  const auto size = UnsafeNumericCast<uint32_t>(text.size());
  const string_t value{text.data(), size};
  return size <= string_t::INLINE_LENGTH || borrow
           ? value
           : arena.CopyLongString(value);
}

static simdjson::error_code KeepMinifiedJSON(ArenaAllocator& arena,
                                             std::string_view text,
                                             string_t& result, bool borrow) {
  if (!JSONHasWhitespace(text)) {
    result = KeepJSONText(arena, text, borrow);
    return simdjson::SUCCESS;
  }
  auto out = char_ptr_cast(arena.Allocate(text.size()));
  size_t size;
  if (auto error = simdjson::minify(text.data(), text.size(), out, size)) {
    return error;
  }
  result = string_t(out, UnsafeNumericCast<uint32_t>(size));
  return simdjson::SUCCESS;
}

template<typename VALUE>
static simdjson::error_code JSONNullValue(VALUE& value, bool& is_null) {
  is_null = false;
  const auto error = value.is_null().get(is_null);
  return error == simdjson::INCORRECT_TYPE ? simdjson::SUCCESS : error;
}

static constexpr bool RawJSONOutput(JSONPathOutput output) {
  return output == JSONPathOutput::JSON_RAW ||
         output == JSONPathOutput::TEXT_RAW;
}

template<JSONPathOutput OUTPUT>
struct JSONPathCapture {
  using T = typename JSONPathValue<OUTPUT>::T;

  simdjson::error_code Text(std::string_view text, string_t& result) {
    if constexpr (RawJSONOutput(OUTPUT)) {
      result = KeepJSONText(arena, source.Original(text), matches.borrowed);
      return simdjson::SUCCESS;
    }
    if (trailing && !validate) {
      FindJSONLenientTokens(text.data(), text.size(), *trailing, nullptr);
      if (!trailing->empty()) {
        return simdjson::TAPE_ERROR;
      }
    }
    return KeepMinifiedJSON(arena, text, result, matches.borrowed);
  }
  template<typename CONTAINER>
  simdjson::error_code Container(CONTAINER& container, bool object, T& result,
                                 bool& valid) {
    valid = true;
    if constexpr (std::is_same<T, string_t>::value) {
      if (OUTPUT == JSONPathOutput::SCALAR) {
        valid = false;
        return simdjson::SUCCESS;
      }
      std::string_view text;
      if (auto error = container.raw_json().get(text)) {
        return error;
      }
      return Text(text, result);
    } else if constexpr (OUTPUT == JSONPathOutput::EXISTS) {
      result = true;
    } else if constexpr (OUTPUT == JSONPathOutput::TYPE) {
      result = object ? JSONValueType::OBJECT : JSONValueType::ARRAY;
    }
    return simdjson::SUCCESS;
  }
  simdjson::error_code Object(ondemand::object& object, T& result,
                              bool& valid) {
    if constexpr (OUTPUT == JSONPathOutput::KEYS) {
      valid = true;
      return Keys(object, result);
    } else if constexpr (OUTPUT == JSONPathOutput::LENGTH) {
      valid = true;
      result = 0;
      return simdjson::SUCCESS;
    } else {
      return Container(object, true, result, valid);
    }
  }
  simdjson::error_code Array(ondemand::array& array, T& result, bool& valid) {
    if constexpr (OUTPUT == JSONPathOutput::KEYS) {
      valid = true;
      result = EmptyKeys();
      return simdjson::SUCCESS;
    } else if constexpr (OUTPUT == JSONPathOutput::LENGTH) {
      valid = true;
      size_t count;
      if (auto error = array.count_elements().get(count)) {
        return error;
      }
      result = count;
      return simdjson::SUCCESS;
    } else {
      return Container(array, false, result, valid);
    }
  }
  template<typename VALUE>
  simdjson::error_code Scalar(VALUE& value, ondemand::json_type type, T& result,
                              bool& valid) {
    valid = true;
    if constexpr (OUTPUT == JSONPathOutput::EXISTS ||
                  OUTPUT == JSONPathOutput::LENGTH ||
                  OUTPUT == JSONPathOutput::KEYS) {
      if (validate) {
        if (auto error = ValidateScalar(value, type)) {
          return error;
        }
      }
    }
    if constexpr (OUTPUT == JSONPathOutput::EXISTS) {
      result = true;
      return simdjson::SUCCESS;
    } else if constexpr (OUTPUT == JSONPathOutput::LENGTH) {
      result = 0;
      return simdjson::SUCCESS;
    } else if constexpr (OUTPUT == JSONPathOutput::KEYS) {
      result = EmptyKeys();
      return simdjson::SUCCESS;
    } else if constexpr (OUTPUT == JSONPathOutput::TYPE) {
      return Type(value, type, result);
    } else if constexpr (OUTPUT == JSONPathOutput::LEAF) {
      Leaf(value, type, result);
      return simdjson::SUCCESS;
    } else {
      std::string_view token;
      if (auto error = JSONRawToken(value, token)) {
        return error;
      }
      if constexpr (OUTPUT == JSONPathOutput::TEXT ||
                    OUTPUT == JSONPathOutput::TEXT_RAW) {
        if (type == ondemand::json_type::string) {
          return String(value, TrimJSONToken(token), result);
        }
      }
      constexpr bool JSON_TEXT =
        OUTPUT == JSONPathOutput::JSON || OUTPUT == JSONPathOutput::JSON_RAW;
      if (type == ondemand::json_type::null && (!JSON_TEXT || validate)) {
        bool is_null;
        if (auto error = JSONNullValue(value, is_null)) {
          return error;
        }
        if (!is_null) {
          if (validate) {
            return simdjson::N_ATOM_ERROR;
          }
        } else if (!JSON_TEXT) {
          valid = false;
          return simdjson::SUCCESS;
        }
      } else if (type == ondemand::json_type::unknown) {
        if (!InfOrNan(token)) {
          return simdjson::INCORRECT_TYPE;
        }
      } else if (validate) {
        if (auto error = ValidateScalar(value, type)) {
          return error;
        }
      }
      if constexpr (RawJSONOutput(OUTPUT)) {
        result = KeepJSONText(arena, TrimJSONToken(source.Token(token)),
                              matches.borrowed);
      } else {
        result = KeepJSONText(arena, TrimJSONToken(token), matches.borrowed);
      }
      return simdjson::SUCCESS;
    }
  }

  template<typename VALUE>
  simdjson::error_code String(VALUE& value, std::string_view token,
                              string_t& result) {
    auto content = token.substr(1, token.size() - 2);
    if (JSON_ESCAPED_BYTES.In(content)) {
      if (auto error = value.get_string(replace).get(content)) {
        return error;
      }
      Unescaped(content);
    }
    result = KeepJSONText(arena, content, matches.borrowed);
    return simdjson::SUCCESS;
  }
  void Unescaped(std::string_view text) {
    matches.nul = matches.nul || memchr(text.data(), 0, text.size()) != nullptr;
  }
  template<typename VALUE>
  void Leaf(VALUE& value, ondemand::json_type type, JSONPathLeaf& leaf) {
    switch (type) {
      case ondemand::json_type::null: {
        bool is_null;
        if (!JSONNullValue(value, is_null) && is_null) {
          leaf.kind = JSONPathLeafKind::MISSING;
        }
        return;
      }
      case ondemand::json_type::string:
        if (!value.get_string(replace).get(leaf.text)) {
          leaf.kind = JSONPathLeafKind::STRING;
        }
        return;
      case ondemand::json_type::boolean:
        if (!value.get_bool().get(leaf.boolean)) {
          leaf.kind = JSONPathLeafKind::BOOLEAN;
        }
        return;
      case ondemand::json_type::number: {
        ondemand::number number;
        if (value.get_number().get(number)) {
          return;
        }
        leaf.kind = JSONPathLeafKind::NUMBER;
        leaf.real = number.as_double();
        leaf.integral =
          number.get_number_type() == ondemand::number_type::signed_integer;
        if (leaf.integral) {
          leaf.integer = number.get_int64();
        }
        return;
      }
      default:
        return;
    }
  }
  bool InfOrNan(std::string_view token) const {
    double special;
    return nan && ParseJSONInfOrNan(token, special);
  }
  template<typename VALUE>
  simdjson::error_code Type(VALUE& value, ondemand::json_type type,
                            JSONValueType& result) {
    if (validate && type == ondemand::json_type::number) {
      ondemand::number number;
      const auto error = value.get_number().get(number);
      if (error == simdjson::BIGINT_ERROR) {
        result = JSONValueType::RAW;
        return simdjson::SUCCESS;
      }
      if (error) {
        return error;
      }
      switch (number.get_number_type()) {
        case ondemand::number_type::signed_integer:
          result = JSONValueType::SIGNED_INTEGER;
          break;
        case ondemand::number_type::unsigned_integer:
          result = JSONValueType::UNSIGNED_INTEGER;
          break;
        case ondemand::number_type::big_integer:
          result = JSONValueType::RAW;
          break;
        default:
          result = JSONValueType::DOUBLE;
          break;
      }
      return simdjson::SUCCESS;
    }
    if (validate && type != ondemand::json_type::unknown) {
      if (auto error = ValidateScalar(value, type)) {
        return error;
      }
      if (type == ondemand::json_type::null) {
        result = JSONValueType::JSON_NULL;
        return simdjson::SUCCESS;
      }
    }
    switch (type) {
      case ondemand::json_type::string:
        result = JSONValueType::STRING;
        return simdjson::SUCCESS;
      case ondemand::json_type::boolean:
        result = JSONValueType::BOOLEAN;
        return simdjson::SUCCESS;
      case ondemand::json_type::null: {
        bool is_null;
        if (auto error = JSONNullValue(value, is_null)) {
          return error;
        }
        if (is_null) {
          result = JSONValueType::JSON_NULL;
          return simdjson::SUCCESS;
        }
        break;
      }
      case ondemand::json_type::number: {
        ondemand::number_type number;
        if (!value.get_number_type().get(number)) {
          switch (number) {
            case ondemand::number_type::signed_integer:
              result = JSONValueType::SIGNED_INTEGER;
              break;
            case ondemand::number_type::unsigned_integer:
              result = JSONValueType::UNSIGNED_INTEGER;
              break;
            case ondemand::number_type::big_integer:
              result = JSONValueType::RAW;
              break;
            default:
              result = JSONValueType::DOUBLE;
              break;
          }
          return simdjson::SUCCESS;
        }
        break;
      }
      default:
        break;
    }
    std::string_view token;
    if (auto error = JSONRawToken(value, token)) {
      return error;
    }
    if (!InfOrNan(token)) {
      return simdjson::INCORRECT_TYPE;
    }
    result = JSONValueType::DOUBLE;
    return simdjson::SUCCESS;
  }
  list_entry_t EmptyKeys() const {
    return list_entry_t{ListVector::GetListSize(*matches.keys), 0};
  }
  simdjson::error_code Keys(ondemand::object& object, list_entry_t& result) {
    auto& list = *matches.keys;
    const idx_t first = ListVector::GetListSize(list);
    idx_t size = first;
    idx_t capacity = ListVector::GetListCapacity(list);
    auto keys =
      FlatVector::GetDataMutable<string_t>(ListVector::GetChildMutable(list));
    for (auto member : object) {
      ondemand::field field;
      if (auto error = std::move(member).get(field)) {
        return error;
      }
      auto key = field.escaped_key();
      if (memchr(key.data(), '\\', key.size())) {
        if (auto error = field.unescaped_key(replace).get(key)) {
          return error;
        }
        Unescaped(key);
      }
      if (size == capacity) {
        ListVector::SetListSize(list, size);
        ListVector::Reserve(
          list, std::max(size + 1,
                         (size + 1) * matches.key_expected / matches.key_rows));
        capacity = ListVector::GetListCapacity(list);
        keys = FlatVector::GetDataMutable<string_t>(
          ListVector::GetChildMutable(list));
      }
      keys[size++] = KeepJSONText(arena, key, matches.borrowed);
    }
    ListVector::SetListSize(list, size);
    result = list_entry_t{first, size - first};
    return simdjson::SUCCESS;
  }

  template<typename VALUE>
  simdjson::error_code ValidateScalar(VALUE& value, ondemand::json_type type) {
    switch (type) {
      case ondemand::json_type::boolean: {
        bool boolean;
        return value.get_bool().get(boolean);
      }
      case ondemand::json_type::null: {
        bool is_null;
        if (auto error = value.is_null().get(is_null)) {
          return error;
        }
        return is_null ? simdjson::SUCCESS : simdjson::N_ATOM_ERROR;
      }
      case ondemand::json_type::number: {
        ondemand::number number;
        const auto error = value.get_number().get(number);
        return error == simdjson::BIGINT_ERROR ? simdjson::SUCCESS : error;
      }
      default: {
        std::string_view token;
        if (auto error = JSONRawToken(value, token)) {
          return error;
        }
        token = TrimJSONToken(token);
        if (type != ondemand::json_type::string) {
          return InfOrNan(token) ? simdjson::SUCCESS : simdjson::INCORRECT_TYPE;
        }
        if (!JSON_ESCAPED_BYTES.In(token.substr(1, token.size() - 2))) {
          return simdjson::SUCCESS;
        }
        std::string_view text;
        return value.get_string(replace).get(text);
      }
    }
  }
  template<typename VALUE>
  simdjson::error_code ValidateContainer(VALUE& value) {
    JSONCheckVisitor checker;
    const auto code = value.visit(checker);
    validate->buffers.ThrowIfFailed(code);
    return code;
  }

  ArenaAllocator& arena;
  const JSONSource& source;
  JSONPathMatches<T>& matches;
  optional_ptr<std::vector<idx_t>> trailing;
  bool replace;
  bool nan;
  optional_ptr<JSONTreeParserState> validate;
};

static simdjson::error_code JSONMemberName(ondemand::field& field, bool replace,
                                           std::string_view& name,
                                           uint64_t& prefix,
                                           bool* unescaped = nullptr) {
  name = field.escaped_key();
  prefix = absl::little_endian::Load64(name.data());
  if (name.size() < sizeof(prefix)) {
    prefix &= (uint64_t(1) << (8 * name.size())) - 1;
  }
  constexpr uint64_t ONES = 0x0101010101010101ULL;
  const uint64_t backslashes = prefix ^ (ONES * '\\');
  bool escaped = ((backslashes - ONES) & ~backslashes & (ONES << 7)) != 0;
  if (!escaped && name.size() > sizeof(prefix)) {
    escaped = memchr(name.data() + sizeof(prefix), '\\',
                     name.size() - sizeof(prefix)) != nullptr;
  }
  if (!escaped) {
    return simdjson::SUCCESS;
  }
  if (auto error = field.unescaped_key(replace).get(name)) {
    return error;
  }
  prefix = JSONKeyPrefix(name);
  if (unescaped) {
    *unescaped = true;
  }
  return simdjson::SUCCESS;
}

template<JSONPathOutput OUTPUT>
class JSONPathWalker {
 public:
  using T = typename JSONPathValue<OUTPUT>::T;
  static constexpr bool EXHAUSTIVE = OUTPUT == JSONPathOutput::LEAF;

  JSONPathWalker(const JSONPathTree& tree_p, JSONPathCapture<OUTPUT>& capture_p,
                 JSONTreeParserState& st)
    : tree(tree_p),
      capture(capture_p),
      matches(capture_p.matches),
      active(st.active),
      stamps(st.stamps),
      stamp(st.stamp),
      frames(st.walk) {}

  static constexpr idx_t PLAIN_DEPTH = 256;

  simdjson::error_code Walk(ondemand::document& document) {
    ondemand::json_type type;
    if (auto error = document.type().get(type)) {
      return error;
    }
    matches.root = RootType(type);
    if constexpr (!EXHAUSTIVE) {
      if (tree.PathCount() == 1 && !tree.Wildcard() && !tree.Descends()) {
        return Chain(document, type);
      }
    }
    if (stamps.size() < tree.NodeCount()) {
      stamps.resize(tree.NodeCount(), 0);
    }
    if (!tree.Descends() && tree.Depth() <= PLAIN_DEPTH) {
      remaining = EXHAUSTIVE || tree.Wildcard()
                    ? std::numeric_limits<idx_t>::max()
                    : tree.PathCount();
      return Plain(document, type, 0);
    }
    if constexpr (EXHAUSTIVE) {
      return simdjson::SUCCESS;
    }
    active.clear();
    frames.clear();
    active.push_back(0);
    remaining =
      tree.Wildcard() ? std::numeric_limits<idx_t>::max() : tree.PathCount();
    if (auto error = Enter(document, type, 0, 1, 0)) {
      return error;
    }
    while (!frames.empty() && remaining != 0) {
      const idx_t id = frames.size() - 1;
      auto& frame = frames[id];
      if (frame.done ||
          (frame.object ? frame.member == ondemand::object_iterator()
                        : frame.element == ondemand::array_iterator())) {
        active.resize(frame.restore);
        frames.pop_back();
        if (!frames.empty()) {
          Advance(frames.back());
        }
        continue;
      }
      if (auto error = frame.object ? NextMember(id) : NextElement(id)) {
        return error;
      }
    }
    return simdjson::SUCCESS;
  }

 private:
  simdjson::error_code Chain(ondemand::document& document,
                             ondemand::json_type type) {
    if (!tree.Node(0).paths.empty()) {
      return Leaf(document, type, tree.Node(0).paths[0]);
    }
    idx_t id = 0;
    ondemand::value value;
    bool found;
    if (auto error = Step(document, type, id, value, found)) {
      return error;
    }
    while (found) {
      if (auto error = value.type().get(type)) {
        return error;
      }
      if (!tree.Node(id).paths.empty()) {
        return Leaf(value, type, tree.Node(id).paths[0]);
      }
      if (auto error = Step(value, type, id, value, found)) {
        return error;
      }
    }
    return simdjson::SUCCESS;
  }

  template<typename VALUE>
  simdjson::error_code Capture(VALUE& value, ondemand::json_type type,
                               T& result, bool& valid) {
    if (type != ondemand::json_type::object &&
        type != ondemand::json_type::array) {
      return capture.Scalar(value, type, result, valid);
    }
    return CaptureContainer(value, type, result, valid);
  }

  template<typename VALUE>
  simdjson::error_code CheckContainer(VALUE& value) {
    return capture.validate ? capture.ValidateContainer(value)
                            : simdjson::SUCCESS;
  }

  template<typename VALUE>
  simdjson::error_code CaptureContainer(VALUE& value, ondemand::json_type type,
                                        T& result, bool& valid) {
    if (auto error = CheckContainer(value)) {
      return error;
    }
    if (type == ondemand::json_type::object) {
      ondemand::object object;
      if (auto error = value.get_object().get(object)) {
        return error;
      }
      return capture.Object(object, result, valid);
    }
    ondemand::array array;
    if (auto error = value.get_array().get(array)) {
      return error;
    }
    return capture.Array(array, result, valid);
  }

  template<typename VALUE>
  simdjson::error_code Leaf(VALUE& value, ondemand::json_type type,
                            idx_t path) {
    T result{};
    bool valid = false;
    if (auto error = Capture(value, type, result, valid)) {
      return error;
    }
    matches.values[path] = result;
    matches.found[path] = valid;
    return simdjson::SUCCESS;
  }

  template<typename VALUE>
  simdjson::error_code Item(VALUE& value, ondemand::json_type type) {
    T result{};
    bool valid = false;
    if (auto error = Capture(value, type, result, valid)) {
      return error;
    }
    Append(result, valid);
    return simdjson::SUCCESS;
  }

  void Append(const T& result, bool valid) {
    const auto index = matches.item_count++;
    if (index == matches.items.size()) {
      GrowItems();
    }
    matches.items[index] = result;
    matches.valid[index] = valid;
    if (matches.named) {
      matches.names[index] =
        KeepJSONText(*matches.arena, member, matches.borrowed);
    }
  }

  [[gnu::noinline]] void GrowItems() {
    const auto capacity = std::max<idx_t>(16, matches.items.size() * 2);
    matches.items.resize(capacity);
    matches.valid.resize(capacity);
    if (matches.named) {
      matches.names.resize(capacity);
    }
  }

  template<typename VALUE>
  simdjson::error_code Step(VALUE& current, ondemand::json_type type, idx_t& id,
                            ondemand::value& next, bool& found) {
    found = false;
    const auto& node = tree.Node(id);
    const auto child = node.children[0];
    const auto& step = tree.Node(child).step;
    if (type == ondemand::json_type::object && step.IsKey()) {
      ondemand::object object;
      if (auto error = current.get_object().get(object)) {
        return error;
      }
      for (auto member : object) {
        ondemand::field field;
        if (auto error = std::move(member).get(field)) {
          return error;
        }
        if (step.fold || step.escaped) {
          std::string_view name;
          uint64_t prefix;
          if (auto error =
                JSONMemberName(field, capture.replace, name, prefix)) {
            return error;
          }
          if (step.fold ? !absl::EqualsIgnoreCase(step.key, name)
                        : tree.FindKey(node, name, prefix) != child) {
            continue;
          }
        } else {
          auto name = field.escaped_key();
          if (name.size() != step.key.size()) {
            if (name.size() < step.key.size() ||
                !memchr(name.data(), '\\', name.size())) {
              continue;
            }
            if (auto error = field.unescaped_key(capture.replace).get(name)) {
              return error;
            }
          }
          if (name != step.key) {
            continue;
          }
        }
        next = field.value();
        id = child;
        found = true;
        return simdjson::SUCCESS;
      }
      return simdjson::SUCCESS;
    }
    if (type != ondemand::json_type::array || !step.IsIndex()) {
      return simdjson::SUCCESS;
    }
    ondemand::array array;
    if (auto error = current.get_array().get(array)) {
      return error;
    }
    size_t count = 0;
    if (step.from_end) {
      if (auto error = array.count_elements().get(count)) {
        return error;
      }
    }
    idx_t target;
    if (!Target(step, count, target)) {
      return simdjson::SUCCESS;
    }
    const auto error = array.at(target).get(next);
    if (error == simdjson::INDEX_OUT_OF_BOUNDS ||
        error == simdjson::OUT_OF_BOUNDS) {
      return simdjson::SUCCESS;
    }
    if (error) {
      return error;
    }
    id = child;
    found = true;
    return simdjson::SUCCESS;
  }

  static JSONValueType RootType(ondemand::json_type type) {
    switch (type) {
      case ondemand::json_type::object:
        return JSONValueType::OBJECT;
      case ondemand::json_type::array:
        return JSONValueType::ARRAY;
      case ondemand::json_type::string:
        return JSONValueType::STRING;
      case ondemand::json_type::number:
        return JSONValueType::DOUBLE;
      case ondemand::json_type::boolean:
        return JSONValueType::BOOLEAN;
      case ondemand::json_type::null:
        return JSONValueType::JSON_NULL;
      default:
        return JSONValueType::INVALID;
    }
  }
  static bool Descent(const JSONPathNode& node) {
    return node.step.type == JSONPathStepType::DESCENT;
  }

  template<typename VALUE>
  simdjson::error_code Enter(VALUE& value, ondemand::json_type type,
                             idx_t begin, idx_t end, idx_t restore) {
    const idx_t depth = frames.size();
    const auto error = Visit(value, type, begin, end);
    if (frames.size() > depth) {
      frames.back().restore = restore;
    } else {
      active.resize(restore);
    }
    return error;
  }

  template<typename VALUE>
  simdjson::error_code Visit(VALUE& value, ondemand::json_type type,
                             idx_t begin, idx_t end) {
    bool capturing = false;
    bool members = false;
    bool elements = false;
    for (idx_t i = begin; i < end; i++) {
      const auto& node = tree.Node(active[i]);
      const bool wild = node.wild || Descent(node);
      capturing = capturing || !node.paths.empty();
      members = members || node.keys != 0 || wild;
      elements = elements || node.indexes != 0 || wild;
    }
    if (capturing && (type == ondemand::json_type::object ||
                      type == ondemand::json_type::array)) {
      if (auto error = CheckContainer(value)) {
        return error;
      }
    }
    T result{};
    bool valid = false;
    switch (type) {
      case ondemand::json_type::object: {
        ondemand::object object;
        if (auto error = value.get_object().get(object)) {
          return error;
        }
        if (capturing) {
          if (auto error = capture.Object(object, result, valid)) {
            return error;
          }
          Assign(begin, end, result, valid);
          if (!members || remaining == 0) {
            return simdjson::SUCCESS;
          }
          if (auto error = object.reset().error()) {
            return error;
          }
        }
        return members ? Members(object, begin, end) : simdjson::SUCCESS;
      }
      case ondemand::json_type::array: {
        ondemand::array array;
        if (auto error = value.get_array().get(array)) {
          return error;
        }
        if (capturing) {
          if (auto error = capture.Array(array, result, valid)) {
            return error;
          }
          Assign(begin, end, result, valid);
          if (!elements || remaining == 0) {
            return simdjson::SUCCESS;
          }
          if (auto error = array.reset().error()) {
            return error;
          }
        }
        return elements ? Elements(array, begin, end) : simdjson::SUCCESS;
      }
      default:
        if (capturing) {
          if (auto error = capture.Scalar(value, type, result, valid)) {
            return error;
          }
          Assign(begin, end, result, valid);
        }
        return simdjson::SUCCESS;
    }
  }

  void Assign(idx_t begin, idx_t end, const T& result, bool valid) {
    for (idx_t i = begin; i < end; i++) {
      for (const auto path : tree.Node(active[i]).paths) {
        if (tree.Wildcard()) {
          Append(result, valid);
        } else {
          matches.values[path] = result;
          matches.found[path] = valid;
          remaining--;
        }
      }
    }
  }

  void Resolve(idx_t id, JSONPathLeafKind kind) {
    const auto& node = tree.Node(id);
    for (const auto path : node.paths) {
      matches.values[path].kind = kind;
    }
    for (const auto child : node.children) {
      Resolve(child, kind);
    }
  }

  void ResolveKeys(const JSONPathNode& node, ondemand::json_type type) {
    const bool known = type != ondemand::json_type::unknown;
    for (const auto& key : node.keyed) {
      Resolve(key.child,
              known ? JSONPathLeafKind::MISSING : JSONPathLeafKind::UNKNOWN);
    }
    for (const auto child : node.folded) {
      Resolve(child, type == ondemand::json_type::null
                       ? JSONPathLeafKind::MISSING
                       : JSONPathLeafKind::UNKNOWN);
    }
  }

  void AssignNode(const JSONPathNode& node, const T& result, bool valid) {
    if (tree.Wildcard()) {
      if (!node.paths.empty()) {
        Append(result, valid);
      }
      return;
    }
    auto found = matches.found.data();
    for (const auto path : node.paths) {
      matches.values[path] = result;
      found[path] = valid;
    }
    remaining -= node.paths.size();
  }

  idx_t EveryElement(const JSONPathNode& node) const {
    if (!node.wild) {
      return DConstants::INVALID_INDEX;
    }
    for (const auto child : node.children) {
      if (tree.Node(child).step.type == JSONPathStepType::ELEMENTS) {
        return child;
      }
    }
    return DConstants::INVALID_INDEX;
  }

  template<typename VALUE>
  simdjson::error_code Plain(VALUE& value, ondemand::json_type type, idx_t id) {
    const auto& node = tree.Node(id);
    if (!node.paths.empty() && (type == ondemand::json_type::object ||
                                type == ondemand::json_type::array)) {
      if (auto error = CheckContainer(value)) {
        return error;
      }
    }
    T result{};
    bool valid = false;
    switch (type) {
      case ondemand::json_type::object: {
        ondemand::object object;
        if (auto error = value.get_object().get(object)) {
          return error;
        }
        const bool members = node.keys != 0 || !node.spread.empty();
        if (!node.paths.empty()) {
          if (auto error = capture.Object(object, result, valid)) {
            return error;
          }
          AssignNode(node, result, valid);
          if (!members || remaining == 0) {
            return simdjson::SUCCESS;
          }
          if (auto error = object.reset().error()) {
            return error;
          }
        }
        return members ? PlainMembers(object, node) : simdjson::SUCCESS;
      }
      case ondemand::json_type::array: {
        ondemand::array array;
        if (auto error = value.get_array().get(array)) {
          return error;
        }
        if constexpr (EXHAUSTIVE) {
          ResolveKeys(node, type);
        }
        const auto every = EveryElement(node);
        const bool elements =
          node.indexes != 0 || every != DConstants::INVALID_INDEX;
        if (!node.paths.empty()) {
          if (auto error = capture.Array(array, result, valid)) {
            return error;
          }
          AssignNode(node, result, valid);
          if (!elements || remaining == 0) {
            return simdjson::SUCCESS;
          }
          if (auto error = array.reset().error()) {
            return error;
          }
        }
        return elements ? PlainElements(array, node, every) : simdjson::SUCCESS;
      }
      default:
        if constexpr (EXHAUSTIVE) {
          ResolveKeys(node, type);
        }
        if (!node.paths.empty()) {
          if (auto error = capture.Scalar(value, type, result, valid)) {
            return error;
          }
          AssignNode(node, result, valid);
        }
        return simdjson::SUCCESS;
    }
  }

  simdjson::error_code PlainMembers(ondemand::object& object,
                                    const JSONPathNode& node) {
    if (!node.spread.empty()) {
      const auto every = node.spread[0];
      const bool leaf = !EXHAUSTIVE && tree.Node(every).children.empty();
      for (auto member_result : object) {
        ondemand::field field;
        if (auto error = std::move(member_result).get(field)) {
          return error;
        }
        if (matches.named) {
          uint64_t prefix;
          bool unescaped = false;
          if (auto error = JSONMemberName(field, capture.replace, member,
                                          prefix, &unescaped)) {
            return error;
          }
          if (unescaped) {
            capture.Unescaped(member);
          }
        }
        ondemand::value value = field.value();
        ondemand::json_type type;
        if (auto error = value.type().get(type)) {
          return error;
        }
        if (auto error = leaf ? Item(value, type) : Plain(value, type, every)) {
          return error;
        }
      }
      return simdjson::SUCCESS;
    }
    const auto here = ++stamp;
    idx_t open = node.keys;
    for (auto member : object) {
      ondemand::field field;
      if (auto error = std::move(member).get(field)) {
        return error;
      }
      std::string_view name;
      uint64_t prefix;
      if (auto error = JSONMemberName(field, capture.replace, name, prefix)) {
        return error;
      }
      auto child = tree.FindKey(node, name, prefix);
      if (child == DConstants::INVALID_INDEX) {
        for (const auto folded : node.folded) {
          if (absl::EqualsIgnoreCase(tree.Node(folded).step.key, name)) {
            child = folded;
            break;
          }
        }
        if (child == DConstants::INVALID_INDEX) {
          continue;
        }
      }
      if (stamps[child] == here) {
        if constexpr (EXHAUSTIVE) {
          Resolve(child, JSONPathLeafKind::UNKNOWN);
        }
        continue;
      }
      stamps[child] = here;
      ondemand::value value = field.value();
      ondemand::json_type type;
      if (auto error = value.type().get(type)) {
        return error;
      }
      if (auto error = Plain(value, type, child)) {
        return error;
      }
      if constexpr (!EXHAUSTIVE) {
        if (remaining == 0 || --open == 0) {
          return simdjson::SUCCESS;
        }
      }
    }
    if constexpr (EXHAUSTIVE) {
      for (const auto& key : node.keyed) {
        if (stamps[key.child] != here) {
          Resolve(key.child, JSONPathLeafKind::MISSING);
        }
      }
      for (const auto child : node.folded) {
        if (stamps[child] != here) {
          Resolve(child, JSONPathLeafKind::MISSING);
        }
      }
    }
    return simdjson::SUCCESS;
  }

  simdjson::error_code PlainElements(ondemand::array& array,
                                     const JSONPathNode& node, idx_t every) {
    if (every != DConstants::INVALID_INDEX) {
      const bool leaf = !EXHAUSTIVE && tree.Node(every).children.empty();
      for (auto element : array) {
        ondemand::value value;
        if (auto error = std::move(element).get(value)) {
          return error;
        }
        ondemand::json_type type;
        if (auto error = value.type().get(type)) {
          return error;
        }
        if (auto error = leaf ? Item(value, type) : Plain(value, type, every)) {
          return error;
        }
      }
      return simdjson::SUCCESS;
    }
    size_t count = 0;
    if (node.from_end) {
      if (auto error = array.count_elements().get(count)) {
        return error;
      }
    }
    if (node.indexes == 1) {
      for (const auto child : node.children) {
        const auto& step = tree.Node(child).step;
        if (!step.IsIndex()) {
          continue;
        }
        idx_t target;
        if (!Target(step, count, target)) {
          return simdjson::SUCCESS;
        }
        ondemand::value value;
        const auto error = array.at(target).get(value);
        if (error == simdjson::INDEX_OUT_OF_BOUNDS ||
            error == simdjson::OUT_OF_BOUNDS) {
          return simdjson::SUCCESS;
        }
        if (error) {
          return error;
        }
        ondemand::json_type type;
        if (auto failed = value.type().get(type)) {
          return failed;
        }
        return Plain(value, type, child);
      }
      return simdjson::SUCCESS;
    }
    idx_t index = 0;
    idx_t open = node.indexes;
    for (auto element : array) {
      for (const auto child : node.children) {
        const auto& step = tree.Node(child).step;
        idx_t target;
        if (!step.IsIndex() || !Target(step, count, target) ||
            target != index) {
          continue;
        }
        ondemand::value value;
        if (auto error = std::move(element).get(value)) {
          return error;
        }
        ondemand::json_type type;
        if (auto error = value.type().get(type)) {
          return error;
        }
        if (auto error = Plain(value, type, child)) {
          return error;
        }
        if (remaining == 0 || --open == 0) {
          return simdjson::SUCCESS;
        }
        break;
      }
      index++;
    }
    return simdjson::SUCCESS;
  }

  simdjson::error_code Child(ondemand::value& value, idx_t child) {
    ondemand::json_type type;
    if (auto error = value.type().get(type)) {
      return error;
    }
    const idx_t mark = active.size();
    active.push_back(NumericCast<uint32_t>(child));
    return Visit(value, type, mark, mark + 1);
  }

  idx_t Single(idx_t begin, idx_t end, bool object) const {
    if (end - begin != 1) {
      return DConstants::INVALID_INDEX;
    }
    const auto& node = tree.Node(active[begin]);
    if (node.wild || Descent(node) ||
        (object ? node.keys : node.indexes) != 1) {
      return DConstants::INVALID_INDEX;
    }
    for (const auto child : node.children) {
      const auto& step = tree.Node(child).step;
      if (object ? step.IsKey() : step.IsIndex()) {
        return child;
      }
    }
    return DConstants::INVALID_INDEX;
  }

  JSONWalkFrame& Push(bool object, idx_t begin, idx_t end) {
    auto& frame = frames.emplace_back();
    frame.object = object;
    frame.done = false;
    frame.begin = begin;
    frame.end = end;
    frame.stamp = ++stamp;
    frame.wild = false;
    frame.open = 0;
    frame.found = 0;
    frame.index = 0;
    frame.count = 0;
    for (idx_t i = begin; i < end; i++) {
      const auto& node = tree.Node(active[i]);
      frame.wild = frame.wild || node.wild || Descent(node);
      frame.open += object ? node.keys : node.indexes;
    }
    return frame;
  }

  void Advance(JSONWalkFrame& frame) {
    if (frame.object) {
      ++frame.member;
      frame.done = !frame.wild && frame.found == frame.open;
    } else {
      ++frame.element;
      frame.index++;
      frame.done = !frame.wild && frame.found == frame.open;
    }
  }

  simdjson::error_code Members(ondemand::object& object, idx_t begin,
                               idx_t end) {
    const auto single = Single(begin, end, true);
    if (single != DConstants::INVALID_INDEX) {
      const auto& parent = tree.Node(active[begin]);
      for (auto member : object) {
        ondemand::field field;
        if (auto error = std::move(member).get(field)) {
          return error;
        }
        std::string_view name;
        uint64_t prefix;
        if (auto error = JSONMemberName(field, capture.replace, name, prefix)) {
          return error;
        }
        if (tree.FindKey(parent, name, prefix) == single) {
          ondemand::value value = field.value();
          return Child(value, single);
        }
      }
      return simdjson::SUCCESS;
    }
    return std::move(object).begin().get(Push(true, begin, end).member);
  }

  void MatchKey(const JSONPathNode& node, std::string_view name,
                uint64_t prefix, uint64_t stamp, idx_t& found) {
    const auto child = tree.FindKey(node, name, prefix);
    if (child != DConstants::INVALID_INDEX && stamps[child] != stamp) {
      stamps[child] = stamp;
      found++;
      active.push_back(NumericCast<uint32_t>(child));
    }
    for (const auto spread : node.spread) {
      active.push_back(spread);
      if (Descent(tree.Node(spread))) {
        MatchKey(tree.Node(spread), name, prefix, stamp, found);
      }
    }
  }

  simdjson::error_code NextMember(idx_t id) {
    ondemand::field field;
    if (auto error = (*frames[id].member).get(field)) {
      return error;
    }
    std::string_view name;
    uint64_t prefix;
    bool unescaped = false;
    if (auto error =
          JSONMemberName(field, capture.replace, name, prefix, &unescaped)) {
      return error;
    }
    if (unescaped && matches.named) {
      capture.Unescaped(name);
    }
    member = name;
    const idx_t mark = active.size();
    const idx_t begin = frames[id].begin;
    const idx_t end = frames[id].end;
    const auto here = frames[id].stamp;
    idx_t found = 0;
    for (idx_t i = begin; i < end; i++) {
      const auto node = active[i];
      if (Descent(tree.Node(node))) {
        active.push_back(node);
      }
      MatchKey(tree.Node(node), name, prefix, here, found);
    }
    frames[id].found += found;
    if (active.size() > mark) {
      ondemand::value value = field.value();
      ondemand::json_type type;
      if (auto error = value.type().get(type)) {
        return error;
      }
      const idx_t depth = frames.size();
      if (auto error = Enter(value, type, mark, active.size(), mark)) {
        return error;
      }
      if (frames.size() > depth) {
        return simdjson::SUCCESS;
      }
    }
    Advance(frames[id]);
    return simdjson::SUCCESS;
  }

  static bool Target(const JSONPathStep& step, idx_t count, idx_t& target) {
    if (!step.from_end || step.index == 0) {
      target = step.index;
      return true;
    }
    target = count - step.index;
    return step.index <= count;
  }

  bool Counts(const JSONPathNode& node) const {
    if (node.from_end) {
      return true;
    }
    for (const auto child : node.children) {
      const auto& next = tree.Node(child);
      if (Descent(next) && Counts(next)) {
        return true;
      }
    }
    return false;
  }

  idx_t MatchIndex(const JSONPathNode& node, idx_t index, idx_t count) {
    idx_t found = 0;
    for (const auto child : node.children) {
      const auto& next = tree.Node(child);
      idx_t target;
      switch (next.step.type) {
        case JSONPathStepType::INDEX:
        case JSONPathStepType::MEMBER:
          if (Target(next.step, count, target) && target == index) {
            active.push_back(child);
            found++;
          }
          break;
        case JSONPathStepType::ELEMENTS:
          active.push_back(child);
          break;
        case JSONPathStepType::DESCENT:
          active.push_back(child);
          MatchIndex(next, index, count);
          break;
        default:
          break;
      }
    }
    return found;
  }

  simdjson::error_code Elements(ondemand::array& array, idx_t begin,
                                idx_t end) {
    bool counts = false;
    for (idx_t i = begin; i < end; i++) {
      counts = counts || Counts(tree.Node(active[i]));
    }
    size_t count = 0;
    if (counts) {
      if (auto error = array.count_elements().get(count)) {
        return error;
      }
    }
    const auto single = Single(begin, end, false);
    if (single != DConstants::INVALID_INDEX) {
      idx_t target;
      if (!Target(tree.Node(single).step, count, target)) {
        return simdjson::SUCCESS;
      }
      ondemand::value value;
      const auto error = array.at(target).get(value);
      if (error == simdjson::INDEX_OUT_OF_BOUNDS ||
          error == simdjson::OUT_OF_BOUNDS) {
        return simdjson::SUCCESS;
      }
      return error ? error : Child(value, single);
    }
    auto& frame = Push(false, begin, end);
    frame.count = count;
    return std::move(array).begin().get(frame.element);
  }

  simdjson::error_code NextElement(idx_t id) {
    const idx_t mark = active.size();
    const idx_t begin = frames[id].begin;
    const idx_t end = frames[id].end;
    const idx_t index = frames[id].index;
    const idx_t count = frames[id].count;
    idx_t found = 0;
    for (idx_t i = begin; i < end; i++) {
      const auto node = active[i];
      if (Descent(tree.Node(node))) {
        active.push_back(node);
      }
      found += MatchIndex(tree.Node(node), index, count);
    }
    frames[id].found += found;
    if (active.size() > mark) {
      ondemand::value value;
      if (auto error = (*frames[id].element).get(value)) {
        return error;
      }
      ondemand::json_type type;
      if (auto error = value.type().get(type)) {
        return error;
      }
      const idx_t depth = frames.size();
      if (auto error = Enter(value, type, mark, active.size(), mark)) {
        return error;
      }
      if (frames.size() > depth) {
        return simdjson::SUCCESS;
      }
    }
    Advance(frames[id]);
    return simdjson::SUCCESS;
  }

  const JSONPathTree& tree;
  JSONPathCapture<OUTPUT>& capture;
  JSONPathMatches<T>& matches;
  std::vector<uint32_t>& active;
  std::vector<uint64_t>& stamps;
  uint64_t& stamp;
  std::vector<JSONWalkFrame>& frames;
  std::string_view member;
  idx_t remaining = 0;
};

template<JSONPathOutput OUTPUT>
bool JSONTreeParser::MatchPaths(
  const char* data, idx_t len, const JSONPathTree& tree,
  JSONPathMatches<typename JSONPathValue<OUTPUT>::T>& matches,
  JSONParseError& error) {
  auto& st = *state;
  idx_t key_base = 0;
  if constexpr (OUTPUT == JSONPathOutput::KEYS) {
    key_base = ListVector::GetListSize(*matches.keys);
    matches.key_rows++;
  }
  const auto match = [&](ondemand::document& document,
                         const JSONSource& source) {
    matches.Reset(tree.PathCount());
    if constexpr (OUTPUT == JSONPathOutput::KEYS) {
      ListVector::SetListSize(*matches.keys, key_base);
    }
    const bool commas =
      HasFlag(flags, JSONReadFlags::ALLOW_TRAILING_COMMAS) && !source.commas;
    JSONPathCapture<OUTPUT> capture{
      *matches.arena,
      source,
      matches,
      commas ? &st.trailing : nullptr,
      HasFlag(flags, JSONReadFlags::ALLOW_INVALID_UNICODE),
      HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN),
      source.checked ? nullptr : &st};
    JSONPathWalker<OUTPUT> walker(tree, capture, st);
    return walker.Walk(document);
  };
  ondemand::document document;
  JSONSource source;
  if (!JSONReader::Open(*this, data, len, true, document, source) &&
      !match(document, source)) {
    return true;
  }
  return JSONReader::Read(*this, data, len, error, match);
}

template bool JSONTreeParser::MatchPaths<JSONPathOutput::JSON>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<string_t>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::TEXT>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<string_t>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::SCALAR>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<string_t>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::JSON_RAW>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<string_t>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::TEXT_RAW>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<string_t>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::EXISTS>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<bool>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::LENGTH>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<uint64_t>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::TYPE>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<JSONValueType>&,
  JSONParseError&);
template bool JSONTreeParser::MatchPaths<JSONPathOutput::KEYS>(
  const char*, idx_t, const JSONPathTree&, JSONPathMatches<list_entry_t>&,
  JSONParseError&);

template<JSONPathOutput OUTPUT>
simdjson::error_code JSONReader::Match(
  JSONTreeParser& parser, ondemand::document& document,
  const JSONPathTree& tree,
  JSONPathMatches<typename JSONPathValue<OUTPUT>::T>& matches) {
  auto& st = *parser.state;
  matches.Reset(tree.PathCount());
  const JSONSource source;
  JSONPathCapture<OUTPUT> capture{
    matches.arena ? *matches.arena : st.strings,
    source,
    matches,
    nullptr,
    HasFlag(parser.flags, JSONReadFlags::ALLOW_INVALID_UNICODE),
    HasFlag(parser.flags, JSONReadFlags::ALLOW_INF_AND_NAN),
    nullptr};
  JSONPathWalker<OUTPUT> walker(tree, capture, st);
  return walker.Walk(document);
}

template simdjson::error_code JSONReader::Match<JSONPathOutput::LEAF>(
  JSONTreeParser&, ondemand::document&, const JSONPathTree&,
  JSONPathMatches<JSONPathLeaf>&);

simdjson::error_code JSONReader::Open(JSONTreeParser& parser, const char* data,
                                      idx_t len, bool first,
                                      ondemand::document& document,
                                      JSONSource& source) {
  auto& st = *parser.state;
  const auto flags = parser.flags;
  if (HasJSONByteOrderMark(data, len)) {
    return simdjson::UTF8_ERROR;
  }
  const char* text = data;
  if (HasFlag(flags, JSONReadFlags::ALLOW_INVALID_UNICODE) &&
      !simdutf::validate_utf8(data, len)) {
    st.cleaned.clear();
    RepairUtf8(data, len, st.utf8_replacement, st.cleaned);
    text = st.cleaned.data();
    len = st.cleaned.size();
  }
  const char* uncommaed = LenientJSONInput(st, flags, text, len);
  const char* input = ReadableJSONInput(st, uncommaed, len);
  source.input = input;
  source.original = input == text ? nullptr : text;
  source.commas = uncommaed == text ? nullptr : &st.commas;
  source.checked = !first || HasFlag(flags, JSONReadFlags::VALIDATE_PATHS |
                                              JSONReadFlags::VALIDATED);
  if (auto error = IterateJSON(st, input, len, document)) {
    return error;
  }
  if (!first || !HasFlag(flags, JSONReadFlags::VALIDATE_PATHS)) {
    return simdjson::SUCCESS;
  }
  const auto error = document.validate();
  st.buffers.ThrowIfFailed(error);
  if (error) {
    return error;
  }
  document.rewind();
  return simdjson::SUCCESS;
}

bool JSONReader::Recover(JSONTreeParser& parser, const char* data, idx_t len,
                         bool first, simdjson::error_code code,
                         JSONParseError& error) {
  parser.state->buffers.ThrowIfFailed(code);
  if (!first) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("JSON that parses does not read: ", std::string_view(data, len)));
  }
  return parser.Parse(data, len, error) != nullptr;
}

bool JSONTreeParser::IsValid(const char* data, idx_t len,
                             JSONParseError& error) {
  if (IsPlain(state->lenient ? StrictJSONCopy(*state, flags, data, len) : data,
              len)) {
    return true;
  }
  if (Parse(data, len, error) == nullptr) {
    return false;
  }
  state->lenient = state->lenient ||
                   HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN) ||
                   HasFlag(flags, JSONReadFlags::ALLOW_TRAILING_COMMAS);
  return true;
}

bool JSONTreeParser::Lenient() const { return state->lenient; }

bool JSONTreeParser::IsPlain(const char* data, idx_t len) {
  auto& st = *state;
  return JSONVisitable(flags, data, len) &&
         !ValidateJSON(st, ReadableJSONInput(st, data, len), len);
}

bool JSONTreeParser::IsPlain(const char* data, idx_t len,
                             optional_idx& root_size) {
  auto& st = *state;
  root_size = optional_idx();
  return JSONVisitable(flags, data, len) &&
         !ValidateJSON(st, ReadableJSONInput(st, data, len), len, &root_size);
}

bool JSONTreeParser::Validate(const char* data, idx_t len, idx_t readable,
                              JSONParseError& error) {
  constexpr auto rewritten =
    static_cast<uint32_t>(JSONReadFlags::ALLOW_INVALID_UNICODE);
  const bool plain = (static_cast<uint32_t>(flags) & rewritten) == 0 &&
                     readable >= len + PADDING &&
                     !HasJSONByteOrderMark(data, len);
  if (plain && !ValidateJSON(*state, data, len)) {
    return true;
  }
  const idx_t mark = state->nodes.size();
  const auto root =
    ParseInto(*state, flags, data, len, readable, false, false, error);
  state->nodes.resize(mark);
  return root.IsValid();
}

JSONStringWriter::JSONStringWriter(JSONWriteFlags flags_p)
  : flags(flags_p), pretty(HasFlag(flags_p, JSONWriteFlags::PRETTY)) {}

void JSONStringWriter::Rewind(idx_t size) {
  used = size;
  counts.clear();
  node_frames.clear();
  build_frames.clear();
  after_key = false;
}

void JSONStringWriter::Grow(idx_t n) {
  const idx_t size =
    std::max<idx_t>(std::max<idx_t>(Capacity() * 2, used + n), 1024);
  if (!target) {
    buffer.resize_and_overwrite(
      size, [](char*, size_t new_size) { return new_size; });
    return;
  }
  if (target_arena) {
    target = char_ptr_cast(
      target_arena->Reallocate(data_ptr_cast(target), target_capacity, size));
    target_capacity = size;
    return;
  }
  buffer.resize_and_overwrite(std::max<idx_t>(buffer.size(), size),
                              [&](char* out, size_t new_size) {
                                memcpy(out, target, used);
                                return new_size;
                              });
  target = nullptr;
}

void JSONStringWriter::Indent(idx_t depth) {
  const idx_t spaces = depth * 4;
  auto out = Reserve(1 + spaces);
  *out = '\n';
  memset(out + 1, ' ', spaces);
  used += 1 + spaces;
}

void JSONStringWriter::BeforeValue() {
  if (after_key) {
    after_key = false;
    return;
  }
  if (counts.empty()) {
    return;
  }
  if (counts.back()++ > 0) {
    Put(',');
  }
  if (pretty) {
    Indent(counts.size());
  }
}

void JSONStringWriter::ThrowNotFinite() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG("Failed to write JSON: NaN and Infinity are not allowed"));
}

char* JSONStringWriter::WriteCheckedString(char* out, std::string_view value,
                                           JSONWriteFlags flags) {
  auto end = WriteString(out, value, flags);
  if (!end) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
      ERR_MSG("Failed to write JSON: a string is not valid UTF-8"));
  }
  return end;
}

char* JSONStringWriter::WriteCheckedKey(char* out, std::string_view key,
                                        JSONWriteFlags flags) {
  auto end = WriteString(out, key, flags);
  if (!end) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                    ERR_MSG("Failed to write JSON: a key is not valid UTF-8"));
  }
  *end++ = ':';
  return end;
}

void JSONStringWriter::PutUnsignedInteger(uint64_t value) {
  auto out = Reserve(NumberText::SLACK);
  used += NumericCast<idx_t>(NumberText::WriteUnsigned(value, out) - out);
}

void JSONStringWriter::PutSignedInteger(int64_t value) {
  auto out = Reserve(NumberText::SLACK);
  used += NumericCast<idx_t>(NumberText::WriteSigned(value, out) - out);
}

template<typename T>
void JSONStringWriter::PutDouble(T value) {
  auto out = Reserve(MAX_DOUBLE_LENGTH);
  used += NumericCast<idx_t>(WriteCheckedDouble(out, value, flags) - out);
}

void JSONStringWriter::PutString(std::string_view value, bool verbatim) {
  if (verbatim) {
    PutQuoted(value);
    return;
  }
  auto out = Reserve(StringReserve(value));
  used += NumericCast<idx_t>(WriteCheckedString(out, value, flags) - out);
}

void JSONStringWriter::PutKey(std::string_view key, bool verbatim) {
  auto out = Reserve((verbatim ? key.size() + 2 : StringReserve(key)) + 2);
  char* end;
  if (verbatim) {
    end = WriteQuoted(out, key);
    *end++ = ':';
  } else {
    end = WriteCheckedKey(out, key, flags);
  }
  if (pretty) {
    *end++ = ' ';
  }
  used += NumericCast<idx_t>(end - out);
}

simdjson_inline void JSONStringWriter::PutSeparator(bool first, idx_t depth) {
  if (!first) {
    Put(',');
  }
  if (pretty) {
    Indent(counts.size() + depth);
  }
}

simdjson_inline void JSONStringWriter::PutClose(bool object, bool empty,
                                                idx_t depth) {
  if (pretty && !empty) {
    Indent(counts.size() + depth);
  }
  Put(object ? '}' : ']');
}

void JSONStringWriter::Null() {
  BeforeValue();
  Put(NULL_TEXT.data(), NULL_TEXT.size());
}

void JSONStringWriter::Boolean(bool value) {
  BeforeValue();
  if (value) {
    Put("true", 4);
  } else {
    Put("false", 5);
  }
}

void JSONStringWriter::UnsignedInteger(uint64_t value) {
  BeforeValue();
  PutUnsignedInteger(value);
}

void JSONStringWriter::SignedInteger(int64_t value) {
  BeforeValue();
  PutSignedInteger(value);
}

void JSONStringWriter::Float(float value) {
  BeforeValue();
  PutDouble(value);
}

void JSONStringWriter::Double(double value) {
  BeforeValue();
  PutDouble(value);
}

void JSONStringWriter::Raw(std::string_view value) {
  BeforeValue();
  Put(value.data(), value.size());
}

void JSONStringWriter::String(std::string_view value) {
  BeforeValue();
  PutString(value, false);
}

void JSONStringWriter::StartObject() {
  BeforeValue();
  Put('{');
  counts.push_back(0);
}

void JSONStringWriter::Key(std::string_view key, bool verbatim) {
  if (counts.back()++ > 0) {
    Put(',');
  }
  if (pretty) {
    Indent(counts.size());
  }
  PutKey(key, verbatim);
  after_key = true;
}

void JSONStringWriter::EndObject() {
  const auto count = counts.back();
  counts.pop_back();
  if (pretty && count > 0) {
    Indent(counts.size());
  }
  Put('}');
}

void JSONStringWriter::StartArray() {
  BeforeValue();
  Put('[');
  counts.push_back(0);
}

void JSONStringWriter::EndArray() {
  const auto count = counts.back();
  counts.pop_back();
  if (pretty && count > 0) {
    Indent(counts.size());
  }
  Put(']');
}

struct JSONNodeTree {
  static bool VerbatimString(const JSONNode& value) { return value.boolean; }
  static const JSONNode* FirstChild(const JSONNode& value) {
    return value.First();
  }
  static bool Skip(const JSONNode&, bool) { return false; }
  static const JSONNode* NextChild(const JSONNode*& next, bool object,
                                   std::string_view& key, bool& verbatim) {
    auto child = next;
    if (object) {
      key = child->GetString();
      verbatim = child->boolean;
      child++;
    }
    next = child->Next();
    return child;
  }
};

template<bool IN_ARRAYS>
struct JSONNodeTreeWithoutNulls : JSONNodeTree {
  static bool Skip(const JSONNode& value, bool object) {
    return value.type == JSONValueType::JSON_NULL && (object || IN_ARRAYS);
  }
};

struct JSONBuildTree {
  static bool VerbatimString(const JSONBuildValue&) { return false; }
  static bool Skip(const JSONBuildValue&, bool) { return false; }
  static const JSONBuildValue* FirstChild(const JSONBuildValue& value) {
    return value.last ? value.last->next : nullptr;
  }
  static const JSONBuildValue* NextChild(const JSONBuildValue*& next, bool,
                                         std::string_view& key,
                                         bool& verbatim) {
    auto child = next;
    key = std::string_view(child->key, child->key_size);
    verbatim = child->key_verbatim;
    next = child->next;
    return child;
  }
};

template<typename TREE, typename T>
void JSONStringWriter::WriteTree(const T& root,
                                 std::vector<TreeFrame<T>>& frames) {
  BeforeValue();
  const auto base = frames.size();
  auto value = &root;
  while (true) {
    switch (value->type) {
      case JSONValueType::JSON_NULL:
        Put(NULL_TEXT.data(), NULL_TEXT.size());
        break;
      case JSONValueType::BOOLEAN:
        if (value->boolean) {
          Put("true", 4);
        } else {
          Put("false", 5);
        }
        break;
      case JSONValueType::UNSIGNED_INTEGER:
        PutUnsignedInteger(value->unsigned_integer);
        break;
      case JSONValueType::SIGNED_INTEGER:
        PutSignedInteger(value->signed_integer);
        break;
      case JSONValueType::DOUBLE:
        PutDouble(value->real);
        break;
      case JSONValueType::RAW:
        Put(value->str, value->size);
        break;
      case JSONValueType::STRING:
        PutString(std::string_view(value->str, value->size),
                  TREE::VerbatimString(*value));
        break;
      case JSONValueType::ARRAY:
      case JSONValueType::OBJECT: {
        const bool object = value->type == JSONValueType::OBJECT;
        Put(object ? '{' : '[');
        frames.push_back({object, true, value->size, TREE::FirstChild(*value)});
        break;
      }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Cannot write an invalid JSON value"));
    }
    while (true) {
      if (frames.size() == base) {
        return;
      }
      auto& frame = frames.back();
      if (frame.remaining == 0) {
        const bool object = frame.object;
        const bool empty = frame.first;
        frames.pop_back();
        PutClose(object, empty, frames.size() - base);
        continue;
      }
      frame.remaining--;
      std::string_view key;
      bool verbatim = false;
      value = TREE::NextChild(frame.next, frame.object, key, verbatim);
      if (TREE::Skip(*value, frame.object)) {
        continue;
      }
      PutSeparator(frame.first, frames.size() - base);
      frame.first = false;
      if (frame.object) {
        PutKey(key, verbatim);
      }
      break;
    }
  }
}

void JSONStringWriter::Value(const JSONNode& root) {
  WriteTree<JSONNodeTree>(root, node_frames);
}

void JSONStringWriter::ValueWithoutNulls(const JSONNode& root, bool in_arrays) {
  if (in_arrays) {
    WriteTree<JSONNodeTreeWithoutNulls<true>>(root, node_frames);
  } else {
    WriteTree<JSONNodeTreeWithoutNulls<false>>(root, node_frames);
  }
}

void JSONStringWriter::Value(const JSONBuildValue& root) {
  WriteTree<JSONBuildTree>(root, build_frames);
}

idx_t JSONStringWriter::StringLength(std::string_view value) {
  return 2 + EscapedSize(value, JSON_QUOTED_BYTES, JsonEscapeExtra);
}

static bool JSONStringValid(std::string_view value, JSONWriteFlags flags) {
  return HasFlag(flags, JSONWriteFlags::ALLOW_INVALID_UNICODE) ||
         simdutf::validate_utf8(value.data(), value.size());
}

idx_t JSONStringWriter::CheckedStringLength(std::string_view value,
                                            JSONWriteFlags flags) {
  if (!JSON_WRITTEN_BYTES.In(value)) {
    return value.size() + 2;
  }
  if (!JSONStringValid(value, flags)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
      ERR_MSG("Failed to write JSON: a string is not valid UTF-8"));
  }
  return StringLength(value);
}

static char* WriteEscapedContent(char* out, std::string_view value) {
  return WriteEscaped(
    out, value, JSON_QUOTED_BYTES, [](char* cursor, char byte) {
      if (byte == '"' || byte == '\\') {
        cursor[0] = '\\';
        cursor[1] = byte;
        return cursor + 2;
      }
      const char* escape =
        simdjson::internal::escape_tables<>::control[static_cast<uint8_t>(
          byte)];
      if (escape[1] == 'u') {
        memcpy(cursor, escape, 6);
        return cursor + 6;
      }
      memcpy(cursor, escape, 2);
      return cursor + 2;
    });
}

char* JSONStringWriter::WriteEscapedString(char* out, std::string_view value) {
  *out++ = '"';
  out = WriteEscapedContent(out, value);
  *out++ = '"';
  return out;
}

std::string JSONStringWriter::EscapedString(std::string_view value,
                                            bool quoted) {
  std::string result;
  const auto length = StringLength(value) - (quoted ? 0 : 2);
  result.resize_and_overwrite(length, [&](char* out, size_t) {
    if (quoted) {
      WriteEscapedString(out, value);
    } else {
      WriteEscapedContent(out, value);
    }
    return length;
  });
  return result;
}

char* JSONStringWriter::WriteString(char* out, std::string_view value,
                                    JSONWriteFlags flags) {
  if (!JSON_WRITTEN_BYTES.In(value)) {
    return WriteQuoted(out, value);
  }
  if (!JSONStringValid(value, flags)) {
    return nullptr;
  }
  return WriteEscapedString(out, value);
}

JSONBuilder::JSONBuilder(ArenaAllocator& arena_p) : arena(arena_p) {}

JSONBuildValue* JSONBuilder::Make(JSONValueType type) {
  auto value = reinterpret_cast<JSONBuildValue*>(
    arena.AllocateAligned(sizeof(JSONBuildValue)));
  value->type = type;
  value->boolean = false;
  value->key_verbatim = false;
  value->size = 0;
  value->key_size = 0;
  value->unsigned_integer = 0;
  value->next = nullptr;
  value->key = nullptr;
  return value;
}

const char* JSONBuilder::CopyString(std::string_view value) {
  if (value.empty()) {
    return "";
  }
  auto copy = arena.Allocate(value.size());
  memcpy(copy, value.data(), value.size());
  return const_char_ptr_cast(copy);
}

JSONBuildValue* JSONBuilder::Null() { return Make(JSONValueType::JSON_NULL); }

JSONBuildValue* JSONBuilder::Boolean(bool value) {
  auto result = Make(JSONValueType::BOOLEAN);
  result->boolean = value;
  return result;
}

JSONBuildValue* JSONBuilder::UnsignedInteger(uint64_t value) {
  auto result = Make(JSONValueType::UNSIGNED_INTEGER);
  result->unsigned_integer = value;
  return result;
}

JSONBuildValue* JSONBuilder::SignedInteger(int64_t value) {
  auto result = Make(JSONValueType::SIGNED_INTEGER);
  result->signed_integer = value;
  return result;
}

JSONBuildValue* JSONBuilder::Double(double value) {
  auto result = Make(JSONValueType::DOUBLE);
  result->real = value;
  return result;
}

JSONBuildValue* JSONBuilder::String(std::string_view value) {
  auto result = Make(JSONValueType::STRING);
  result->size = NumericCast<uint32_t>(value.size());
  result->str = CopyString(value);
  return result;
}

JSONBuildValue* JSONBuilder::Raw(std::string_view value) {
  auto result = Make(JSONValueType::RAW);
  result->size = NumericCast<uint32_t>(value.size());
  result->str = CopyString(value);
  return result;
}

JSONBuildValue* JSONBuilder::Object() {
  auto result = Make(JSONValueType::OBJECT);
  result->last = nullptr;
  return result;
}

JSONBuildValue* JSONBuilder::Array() {
  auto result = Make(JSONValueType::ARRAY);
  result->last = nullptr;
  return result;
}

static void AppendJSONChild(JSONBuildValue& container, JSONBuildValue* value) {
  if (container.last) {
    value->next = container.last->next;
    container.last->next = value;
  } else {
    value->next = value;
  }
  container.last = value;
  container.size++;
}

void JSONBuilder::Add(JSONBuildValue& object, std::string_view key,
                      JSONBuildValue* value, bool verbatim) {
  D_ASSERT(object.type == JSONValueType::OBJECT);
  value->key = key.data();
  value->key_size = NumericCast<uint32_t>(key.size());
  value->key_verbatim = verbatim;
  AppendJSONChild(object, value);
}

void JSONBuilder::Append(JSONBuildValue& array, JSONBuildValue* value) {
  D_ASSERT(array.type == JSONValueType::ARRAY);
  AppendJSONChild(array, value);
}

std::string_view JSONBuilder::Key(std::string_view key) {
  return std::string_view(CopyString(key), key.size());
}

JSONBuildValue* JSONBuilder::Copy(const JSONBuildValue& value) {
  switch (value.type) {
    case JSONValueType::JSON_NULL:
      return Null();
    case JSONValueType::BOOLEAN:
      return Boolean(value.boolean);
    case JSONValueType::UNSIGNED_INTEGER:
      return UnsignedInteger(value.unsigned_integer);
    case JSONValueType::SIGNED_INTEGER:
      return SignedInteger(value.signed_integer);
    case JSONValueType::DOUBLE:
      return Double(value.real);
    case JSONValueType::STRING:
      return String(std::string_view(value.str, value.size));
    case JSONValueType::RAW:
      return Raw(std::string_view(value.str, value.size));
    case JSONValueType::ARRAY:
    case JSONValueType::OBJECT: {
      const bool object = value.type == JSONValueType::OBJECT;
      auto result = object ? Object() : Array();
      auto child = value.last ? value.last->next : nullptr;
      for (uint32_t i = 0; i < value.size; i++) {
        auto copy = Copy(*child);
        if (object) {
          Add(*result, std::string_view(child->key, child->key_size), copy,
              child->key_verbatim);
        } else {
          Append(*result, copy);
        }
        child = child->next;
      }
      return result;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Cannot copy an invalid JSON value"));
  }
}

JSONValue::JSONValue() : node(nullptr) {}

JSONValue::JSONValue(const JSONNode* node_p) : node(node_p) {}

bool JSONValue::IsValid() const { return node != nullptr; }

JSONValueType JSONValue::GetType() const {
  return node ? node->type : JSONValueType::INVALID;
}

bool JSONValue::IsNull() const {
  return node && node->type == JSONValueType::JSON_NULL;
}

bool JSONValue::IsString() const {
  return node && node->type == JSONValueType::STRING;
}

bool JSONValue::IsArray() const {
  return node && node->type == JSONValueType::ARRAY;
}

bool JSONValue::IsObject() const {
  return node && node->type == JSONValueType::OBJECT;
}

bool JSONValue::IsInteger() const { return node && node->IsInteger(); }

std::string_view JSONValue::GetString() const {
  if (!node || (node->type != JSONValueType::STRING &&
                node->type != JSONValueType::RAW)) {
    return {};
  }
  return node->GetString();
}

bool JSONValue::GetBoolean() const {
  return node && node->type == JSONValueType::BOOLEAN && node->boolean;
}

uint64_t JSONValue::GetUnsignedInteger() const {
  return node->unsigned_integer;
}

int64_t JSONValue::GetSignedInteger() const { return node->signed_integer; }

double JSONValue::GetDouble() const { return node->real; }

JSONValue JSONValue::GetMember(std::string_view key) const {
  return JSONValue(node ? node->Get(key) : nullptr);
}

void JSONValue::IterateArray(
  const std::function<void(JSONValue)>& callback) const {
  if (!IsArray()) {
    return;
  }
  auto element = node->First();
  for (uint32_t i = 0; i < node->size; i++) {
    callback(JSONValue(element));
    element = element->Next();
  }
}

void JSONValue::IterateObject(
  const std::function<void(std::string_view, JSONValue)>& callback) const {
  if (!IsObject()) {
    return;
  }
  auto member = node->First();
  for (uint32_t i = 0; i < node->size; i++) {
    callback(member->GetString(), JSONValue(member + 1));
    member = (member + 1)->Next();
  }
}

std::string JSONValue::ToString(JSONWriteFlags flags) const {
  if (!node) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Failed to write JSON string"));
  }
  JSONStringWriter writer(flags);
  writer.Value(*node);
  return writer.ToString();
}

JSONDocument::JSONDocument() = default;
JSONDocument::~JSONDocument() = default;
JSONDocument::JSONDocument(JSONDocument&& other) noexcept = default;

std::unique_ptr<JSONDocument> JSONDocument::TryParse(const char* data,
                                                     idx_t len,
                                                     JSONParseError& error,
                                                     JSONReadFlags flags) {
  auto parser = std::make_unique<JSONTreeParser>(flags);
  auto root = parser->Parse(data, len, error);
  if (!root) {
    return nullptr;
  }
  auto result = std::make_unique<JSONDocument>();
  result->parser = std::move(parser);
  result->root = root;
  return result;
}

std::unique_ptr<JSONDocument> JSONDocument::Parse(const char* data, idx_t len,
                                                  JSONReadFlags flags) {
  JSONParseError error;
  auto result = TryParse(data, len, error, flags);
  if (!result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("Failed to parse JSON at byte ", error.position,
                            " of input: ", error.message));
  }
  return result;
}

JSONValue JSONDocument::GetRoot() const { return JSONValue(root); }

std::string JSONDocument::ToString(JSONWriteFlags flags) const {
  return GetRoot().ToString(flags);
}

JSONMutableValue::JSONMutableValue(JSONBuilder* builder_p,
                                   JSONBuildValue* value_p)
  : builder(builder_p), value(value_p) {}

static JSONBuildValue* Unattached(JSONBuilder& builder, JSONBuildValue* value) {
  return value->next ? builder.Copy(*value) : value;
}

void JSONMutableValue::Add(std::string_view key, JSONMutableValue child) {
  JSONBuilder::Add(*value, builder->Key(key),
                   Unattached(*builder, child.value));
}

void JSONMutableValue::AddString(std::string_view key, std::string_view text) {
  JSONBuilder::Add(*value, builder->Key(key), builder->String(text));
}

void JSONMutableValue::Append(JSONMutableValue child) {
  JSONBuilder::Append(*value, Unattached(*builder, child.value));
}

void JSONMutableValue::AppendString(std::string_view text) {
  JSONBuilder::Append(*value, builder->String(text));
}

struct JSONWriter::State {
  State() : arena(Allocator::DefaultAllocator()), builder(arena) {}

  ArenaAllocator arena;
  JSONBuilder builder;
  JSONBuildValue* root = nullptr;
};

JSONWriter::JSONWriter() : state(std::make_unique<State>()) {}

JSONWriter::~JSONWriter() = default;
JSONWriter::JSONWriter(JSONWriter&& other) noexcept = default;

JSONMutableValue JSONWriter::Wrap(JSONBuildValue* value) {
  return JSONMutableValue(&state->builder, value);
}

JSONMutableValue JSONWriter::CreateObject() {
  return Wrap(state->builder.Object());
}

JSONMutableValue JSONWriter::CreateArray() {
  return Wrap(state->builder.Array());
}

JSONMutableValue JSONWriter::CreateString(std::string_view value) {
  return Wrap(state->builder.String(value));
}

JSONMutableValue JSONWriter::CreateNull() {
  return Wrap(state->builder.Null());
}

JSONMutableValue JSONWriter::CreateBoolean(bool value) {
  return Wrap(state->builder.Boolean(value));
}

JSONMutableValue JSONWriter::CreateUnsignedInteger(uint64_t value) {
  return Wrap(state->builder.UnsignedInteger(value));
}

JSONMutableValue JSONWriter::CreateSignedInteger(int64_t value) {
  return Wrap(state->builder.SignedInteger(value));
}

JSONMutableValue JSONWriter::CreateDouble(double value) {
  return Wrap(state->builder.Double(value));
}

void JSONWriter::SetRoot(JSONMutableValue value) { state->root = value.value; }

std::string JSONWriter::ToString(JSONWriteFlags flags) const {
  if (!state->root) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Failed to write JSON string"));
  }
  JSONStringWriter out(flags);
  out.Value(*state->root);
  return out.ToString();
}

}  // namespace duckdb

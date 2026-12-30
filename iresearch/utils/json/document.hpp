////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>

#include <cmath>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

enum class JSONValueType : uint8_t {
  INVALID,
  JSON_NULL,
  BOOLEAN,
  UNSIGNED_INTEGER,
  SIGNED_INTEGER,
  DOUBLE,
  STRING,
  ARRAY,
  OBJECT,
  RAW,
};

enum class JSONReadFlags : uint32_t {
  NONE = 0,
  ALLOW_INVALID_UNICODE = 1 << 0,
  ALLOW_INF_AND_NAN = 1 << 1,
  ALLOW_TRAILING_COMMAS = 1 << 2,
  BIGNUM_AS_RAW = 1 << 3,
  NUMBER_AS_RAW = 1 << 4,
  VALIDATE_PATHS = 1 << 5,
  VALIDATED = 1 << 6,
  INF_AND_NAN_AS_RAW = 1 << 7,
};

constexpr JSONReadFlags operator|(JSONReadFlags a, JSONReadFlags b) {
  return static_cast<JSONReadFlags>(static_cast<uint32_t>(a) |
                                    static_cast<uint32_t>(b));
}

constexpr bool HasFlag(JSONReadFlags flags, JSONReadFlags flag) {
  return (static_cast<uint32_t>(flags) & static_cast<uint32_t>(flag)) != 0;
}

constexpr JSONReadFlags JSON_TYPE_READ_FLAGS =
  JSONReadFlags::ALLOW_INF_AND_NAN | JSONReadFlags::ALLOW_TRAILING_COMMAS |
  JSONReadFlags::BIGNUM_AS_RAW;

enum class JSONWriteFlags : uint32_t {
  NONE = 0,
  ALLOW_INVALID_UNICODE = 1 << 0,
  ALLOW_INF_AND_NAN = 1 << 1,
  PRETTY = 1 << 2,
  QUOTE_INF_AND_NAN = 1 << 3,
};

constexpr JSONWriteFlags operator|(JSONWriteFlags a, JSONWriteFlags b) {
  return static_cast<JSONWriteFlags>(static_cast<uint32_t>(a) |
                                     static_cast<uint32_t>(b));
}

constexpr bool HasFlag(JSONWriteFlags flags, JSONWriteFlags flag) {
  return (static_cast<uint32_t>(flags) & static_cast<uint32_t>(flag)) != 0;
}

struct JSONNode;

struct JSONNodeRange {
  struct Iterator {
    const JSONNode* node;
    uint32_t remaining;
    bool members;

    const JSONNode& operator*() const { return *node; }
    Iterator& operator++();
    bool operator==(const Iterator& other) const {
      return remaining == other.remaining;
    }
  };

  Iterator begin() const { return {first, size, members}; }
  Iterator end() const { return {nullptr, 0, members}; }

  const JSONNode* first;
  uint32_t size;
  bool members;
};

struct JSONNode {
  JSONValueType type;
  bool boolean;
  uint32_t size;
  union {
    uint64_t unsigned_integer;
    int64_t signed_integer;
    double real;
    const char* str;
    uint64_t nodes;
  };

  bool IsContainer() const {
    return type == JSONValueType::ARRAY || type == JSONValueType::OBJECT;
  }
  bool IsInteger() const {
    return type == JSONValueType::UNSIGNED_INTEGER ||
           type == JSONValueType::SIGNED_INTEGER;
  }
  bool IsUnsignedInteger() const {
    return type == JSONValueType::UNSIGNED_INTEGER ||
           (type == JSONValueType::SIGNED_INTEGER && signed_integer >= 0);
  }
  bool IsNumber() const {
    return IsInteger() || type == JSONValueType::DOUBLE ||
           type == JSONValueType::RAW;
  }
  std::string_view GetString() const { return {str, size}; }
  double GetNumber() const;
  const JSONNode* Next() const { return this + (IsContainer() ? nodes : 1); }
  const JSONNode* First() const { return this + 1; }
  const JSONNode* Get(std::string_view key) const;
  const JSONNode* Get(idx_t index) const;
  JSONNodeRange Elements() const { return {First(), size, false}; }
  JSONNodeRange Keys() const { return {First(), size, true}; }
};

static_assert(sizeof(JSONNode) == 16, "JSONNode is two words");

inline JSONNodeRange::Iterator& JSONNodeRange::Iterator::operator++() {
  node = members ? (node + 1)->Next() : node->Next();
  remaining--;
  return *this;
}

struct JSONNodePair {
  bool Within(const JSONNode& left_root, const JSONNode& right_root) const {
    return left >= &left_root && left < left_root.Next() &&
           right >= &right_root && right < right_root.Next();
  }

  const JSONNode* left = nullptr;
  const JSONNode* right = nullptr;
};

bool JSONEquals(const JSONNode& left, const JSONNode& right);
bool JSONEquals(const JSONNode& left, const JSONNode& right,
                JSONNodePair& unequal);
const char* JSONTypeName(JSONValueType type);
const char* JSONTypeDescription(const JSONNode& node);

bool ParseJSONInfOrNan(std::string_view token, double& result);
bool CopyWithoutJSONTrailingCommas(const char* data, idx_t len, char* out,
                                   irs::TrackedVector<idx_t>& commas);

struct JSONParseError {
  bool HasError() const { return has_error; }

  bool has_error = false;
  idx_t position = 0;
  std::string message;
};

enum class JSONPathStepType : uint8_t {
  KEY,
  INDEX,
  MEMBER,
  ELEMENTS,
  MEMBERS,
  DESCENT,
};

struct JSONPathStep {
  static JSONPathStep Key(std::string_view key, bool fold = false) {
    return {JSONPathStepType::KEY, false, fold, Escaped(key), key, 0};
  }
  static JSONPathStep Index(idx_t index, bool from_end = false) {
    return {JSONPathStepType::INDEX, from_end, false, false, "", index};
  }
  static JSONPathStep Member(std::string_view key, idx_t index,
                             bool from_end = false) {
    return {
      JSONPathStepType::MEMBER, from_end, false, Escaped(key), key, index};
  }
  static JSONPathStep Wildcard(JSONPathStepType type) {
    return {type, false, false, false, "", 0};
  }

  bool operator==(const JSONPathStep& other) const {
    return type == other.type && from_end == other.from_end &&
           fold == other.fold && key == other.key && index == other.index;
  }
  bool IsKey() const {
    return type == JSONPathStepType::KEY || type == JSONPathStepType::MEMBER;
  }
  bool IsIndex() const {
    return type == JSONPathStepType::INDEX || type == JSONPathStepType::MEMBER;
  }

  JSONPathStepType type;
  bool from_end;
  bool fold;
  bool escaped;
  std::string_view key;
  idx_t index;

 private:
  static bool Escaped(std::string_view key) { return key.contains('\\'); }
};

inline uint64_t JSONKeyPrefix(std::string_view key) {
  uint64_t prefix = 0;
  const idx_t head = key.size() < 8 ? key.size() : 8;
  for (idx_t i = 0; i < head; i++) {
    prefix |= static_cast<uint64_t>(static_cast<uint8_t>(key[i])) << (8 * i);
  }
  return prefix;
}

struct JSONPathKey {
  uint64_t prefix;
  uint32_t size;
  uint32_t child;
};

struct JSONPathNode {
  JSONPathStep step{};
  std::vector<uint32_t> children;
  std::vector<JSONPathKey> keyed;
  std::vector<uint32_t> folded;
  std::vector<uint32_t> spread;
  std::vector<uint32_t> paths;
  uint32_t keys = 0;
  uint32_t indexes = 0;
  bool from_end = false;
  bool wild = false;
};

class JSONPathTree {
 public:
  JSONPathTree() { Clear(); }

  void Clear();
  bool Add(std::span<const JSONPathStep> steps, idx_t path);

  const JSONPathNode& Node(idx_t id) const { return nodes[id]; }
  idx_t NodeCount() const { return size; }
  [[gnu::always_inline]] idx_t FindKey(const JSONPathNode& node,
                                       std::string_view key,
                                       uint64_t prefix) const {
    for (const auto& known : node.keyed) {
      if (known.size == key.size() && known.prefix == prefix &&
          (key.size() <= 8 ||
           nodes[known.child].step.key.substr(8) == key.substr(8))) {
        return known.child;
      }
    }
    return DConstants::INVALID_INDEX;
  }
  idx_t PathCount() const { return paths; }
  idx_t Depth() const { return depth; }
  bool Descends() const { return descends; }
  bool Wildcard() const { return wildcard; }

 private:
  std::vector<JSONPathNode> nodes;
  idx_t size = 0;
  idx_t paths = 0;
  idx_t depth = 0;
  bool wildcard = false;
  bool descends = false;
};

enum class JSONPathOutput : uint8_t {
  JSON,
  TEXT,
  SCALAR,
  EXISTS,
  LENGTH,
  TYPE,
  KEYS,
  JSON_RAW,
  TEXT_RAW,
  LEAF,
};

enum class JSONPathLeafKind : uint8_t {
  UNKNOWN,
  MISSING,
  STRING,
  BOOLEAN,
  NUMBER,
};

struct JSONPathLeaf {
  JSONPathLeafKind kind = JSONPathLeafKind::UNKNOWN;
  bool boolean = false;
  bool integral = false;
  int64_t integer = 0;
  double real = 0;
  std::string_view text;
};

template<JSONPathOutput OUTPUT>
struct JSONPathValue {
  using T = string_t;
};
template<>
struct JSONPathValue<JSONPathOutput::EXISTS> {
  using T = bool;
};
template<>
struct JSONPathValue<JSONPathOutput::LENGTH> {
  using T = uint64_t;
};
template<>
struct JSONPathValue<JSONPathOutput::TYPE> {
  using T = JSONValueType;
};
template<>
struct JSONPathValue<JSONPathOutput::KEYS> {
  using T = list_entry_t;
};
template<>
struct JSONPathValue<JSONPathOutput::LEAF> {
  using T = JSONPathLeaf;
};

template<typename T>
struct JSONPathMatches {
  [[gnu::always_inline]] void Reset(idx_t paths) {
    found.assign(paths, 0);
    if constexpr (std::is_same_v<T, JSONPathLeaf>) {
      values.assign(paths, T());
    } else if (values.size() < paths) {
      values.resize(paths);
    }
    item_count = 0;
    nul = false;
  }

  std::vector<T> values;
  std::vector<uint8_t> found;
  irs::TrackedVector<T> items;
  irs::TrackedVector<uint8_t> valid;
  irs::TrackedVector<string_t> names;
  idx_t item_count = 0;
  bool named = false;
  bool borrowed = false;
  bool nul = false;
  JSONValueType root = JSONValueType::INVALID;
  optional_ptr<ArenaAllocator> arena;
  optional_ptr<Vector> keys;
  idx_t key_rows = 0;
  idx_t key_expected = 0;
};

struct JSONTreeParserState;
class JSONStringWriter;

class JSONTreeParser {
 public:
  explicit JSONTreeParser(JSONReadFlags flags = JSONReadFlags::NONE,
                          Allocator& allocator = Allocator::DefaultAllocator());
  ~JSONTreeParser();
  JSONTreeParser(const JSONTreeParser&) = delete;
  JSONTreeParser& operator=(const JSONTreeParser&) = delete;
  JSONTreeParser(JSONTreeParser&& other) noexcept;

  static constexpr idx_t PADDING = 64;

  const JSONNode* Parse(const char* data, idx_t len, JSONParseError& error);
  const JSONNode* ParseBorrowed(const char* data, idx_t len,
                                JSONParseError& error);
  template<typename VALUE>
  const JSONNode* ParseValue(VALUE& value, const char* input,
                             const char* input_end);
  optional_idx ParseAppend(const char* data, idx_t len, JSONParseError& error);
  optional_idx ParseAppendBorrowed(const char* data, idx_t len,
                                   JSONParseError& error);
  optional_idx ParseAppend(const char* data, idx_t len, idx_t readable,
                           JSONParseError& error);
  bool Validate(const char* data, idx_t len, idx_t readable,
                JSONParseError& error);
  bool Write(const char* data, idx_t len, JSONStringWriter& writer,
             JSONParseError& error);
  template<JSONPathOutput OUTPUT>
  bool MatchPaths(const char* data, idx_t len, const JSONPathTree& tree,
                  JSONPathMatches<typename JSONPathValue<OUTPUT>::T>& matches,
                  JSONParseError& error);
  bool IsValid(const char* data, idx_t len, JSONParseError& error);
  bool IsPlain(const char* data, idx_t len);
  bool IsPlain(const char* data, idx_t len, optional_idx& root_size);
  bool Lenient() const;
  const JSONNode* ParsePrefix(const char* data, idx_t len, idx_t& consumed,
                              JSONParseError& error);
  void Clear();
  const JSONNode* Node(idx_t index) const;
  idx_t NodeCount() const;
  JSONReadFlags Flags() const { return flags; }
  void SetFlags(JSONReadFlags flags_p) { flags = flags_p; }
  void SetUtf8Replacement(std::string_view replacement);

 private:
  friend class JSONReader;

  JSONReadFlags flags;
  std::unique_ptr<JSONTreeParserState> state;
};

inline const char* JSONPaddingReadable(const char* data, idx_t len) {
  if (len == 0) {
    return nullptr;
  }
  const char* last =
    ReadableWithinPage(data + len - 1, JSONTreeParser::PADDING + 1);
  return last ? last - (len - 1) : nullptr;
}

inline void CopyPaddedJSON(char* out, const char* data, idx_t len) {
  memcpy(out, data, len);
  memset(out + len, 0, JSONTreeParser::PADDING);
}

inline idx_t FinishWrappedJSON(char* out, idx_t content) {
  out[0] = '[';
  out[content + 1] = ']';
  memset(out + content + 2, 0, JSONTreeParser::PADDING);
  return content + 2;
}

inline idx_t WrapJSONScalar(char* out, const char* data, idx_t len) {
  memcpy(out + 1, data, len);
  return FinishWrappedJSON(out, len);
}

struct JSONBuildValue {
  JSONValueType type;
  bool boolean;
  bool key_verbatim;
  uint32_t size;
  uint32_t key_size;
  union {
    uint64_t unsigned_integer;
    int64_t signed_integer;
    double real;
    const char* str;
    JSONBuildValue* last;
  };
  JSONBuildValue* next;
  const char* key;
};

class JSONStringWriter {
 public:
  static constexpr std::string_view NULL_TEXT = "null";

  explicit JSONStringWriter(JSONWriteFlags flags = JSONWriteFlags::NONE);

  void Clear() { Rewind(0); }
  void Rewind(idx_t size);
  void Null();
  void Boolean(bool value);
  void UnsignedInteger(uint64_t value);
  void SignedInteger(int64_t value);
  void Float(float value);
  void Double(double value);
  void Raw(std::string_view value);
  void String(std::string_view value);
  void StartObject();
  void Key(std::string_view key, bool verbatim = false);
  bool Pretty() const { return pretty; }
  JSONWriteFlags Flags() const { return flags; }
  void EndObject();
  void StartArray();
  void EndArray();
  void Value(const JSONNode& node);
  void ValueWithoutNulls(const JSONNode& node, bool in_arrays);
  void Value(const JSONBuildValue& value);
  char* RawSpace(idx_t n) {
    BeforeValue();
    return Reserve(n);
  }
  void RawEnd(const char* end) { used = static_cast<idx_t>(end - Data()); }
  char* Reserve(idx_t n) {
    if (used + n > Capacity()) {
      Grow(n);
    }
    return (target ? target : buffer.data()) + used;
  }

  std::string_view View() const { return std::string_view(Data(), used); }
  std::string ToString() const { return std::string(Data(), used); }
  idx_t Size() const { return used; }
  void Into(char* data, idx_t capacity, ArenaAllocator* arena = nullptr) {
    Clear();
    target = data;
    target_capacity = capacity;
    target_arena = arena;
  }
  bool InTarget() const { return target != nullptr; }
  char* Target() const { return target; }
  idx_t TargetCapacity() const { return target_capacity; }
  void Detach() {
    target = nullptr;
    target_arena = nullptr;
  }
  static constexpr idx_t RewriteReserve(idx_t length) { return length + 128; }
  static constexpr idx_t MAX_DOUBLE_LENGTH = 48;
  template<typename T>
  static char* WriteDouble(char* out, T value, JSONWriteFlags flags) {
    if (std::isfinite(value) ||
        HasFlag(flags, JSONWriteFlags::QUOTE_INF_AND_NAN)) {
      return NumberText::WriteFloat<NumberText::Json>(value, out);
    }
    if (!HasFlag(flags, JSONWriteFlags::ALLOW_INF_AND_NAN)) {
      return nullptr;
    }
    return NumberText::WriteFloat<NumberText::Postgres>(value, out);
  }
  static constexpr idx_t MaxStringLength(idx_t length) {
    return 6 * length + 2;
  }
  static idx_t StringLength(std::string_view value);
  static idx_t CheckedStringLength(std::string_view value,
                                   JSONWriteFlags flags);
  static char* WriteEscapedString(char* out, std::string_view value);
  static std::string EscapedString(std::string_view value, bool quoted = true);
  static char* WriteString(char* out, std::string_view value,
                           JSONWriteFlags flags);
  template<typename T>
  static char* WriteCheckedDouble(char* out, T value, JSONWriteFlags flags) {
    auto end = WriteDouble(out, value, flags);
    if (!end) {
      ThrowNotFinite();
    }
    return end;
  }
  static char* WriteCheckedString(char* out, std::string_view value,
                                  JSONWriteFlags flags);
  static char* WriteCheckedKey(char* out, std::string_view key,
                               JSONWriteFlags flags);

 private:
  template<typename T>
  struct TreeFrame {
    bool object;
    bool first;
    uint32_t remaining;
    const T* next;
  };

  template<typename TREE, typename T>
  void WriteTree(const T& root, irs::TrackedVector<TreeFrame<T>>& frames);
  void BeforeValue();
  void Indent(idx_t depth);
  void PutUnsignedInteger(uint64_t value);
  void PutSignedInteger(int64_t value);
  [[noreturn]] static void ThrowNotFinite();
  template<typename T>
  void PutDouble(T value);
  idx_t StringReserve(std::string_view value) const {
    const auto worst = MaxStringLength(value.size());
    return !target || used + worst <= target_capacity ? worst
                                                      : StringLength(value);
  }
  void PutString(std::string_view value, bool verbatim);
  void PutKey(std::string_view key, bool verbatim);
  void PutSeparator(bool first, idx_t depth);
  void PutClose(bool object, bool empty, idx_t depth);
  const char* Data() const { return target ? target : buffer.data(); }
  idx_t Capacity() const { return target ? target_capacity : buffer.size(); }
  void Grow(idx_t n);
  void Put(char c) {
    *Reserve(1) = c;
    used++;
  }
  void Put(const char* text, idx_t n) {
    memcpy(Reserve(n), text, n);
    used += n;
  }
  static char* WriteQuoted(char* out, std::string_view text) {
    out[0] = '"';
    memcpy(out + 1, text.data(), text.size());
    out[text.size() + 1] = '"';
    return out + text.size() + 2;
  }
  void PutQuoted(std::string_view text) {
    auto out = Reserve(text.size() + 2);
    used += static_cast<idx_t>(WriteQuoted(out, text) - out);
  }

 private:
  JSONWriteFlags flags;
  bool pretty;
  bool after_key = false;
  irs::TrackedString buffer;
  char* target = nullptr;
  idx_t target_capacity = 0;
  ArenaAllocator* target_arena = nullptr;
  idx_t used = 0;
  irs::TrackedVector<uint32_t> counts;
  irs::TrackedVector<TreeFrame<JSONNode>> node_frames;
  irs::TrackedVector<TreeFrame<JSONBuildValue>> build_frames;
};

class JSONWriteTarget {
 public:
  JSONWriteTarget(JSONStringWriter& writer_p, char* data, idx_t capacity,
                  ArenaAllocator* arena = nullptr)
    : writer(writer_p) {
    writer.Into(data, capacity, arena);
  }
  ~JSONWriteTarget() { writer.Detach(); }
  JSONWriteTarget(const JSONWriteTarget&) = delete;
  JSONWriteTarget& operator=(const JSONWriteTarget&) = delete;

 private:
  JSONStringWriter& writer;
};

template<typename WRITE>
bool JSONWriteInto(JSONStringWriter& writer, char* data, idx_t capacity,
                   bool& in_place, WRITE&& write) {
  JSONWriteTarget into(writer, data, capacity);
  const bool written = write();
  in_place = writer.InTarget();
  return written;
}

bool JSONRewritePadded(JSONTreeParser& parser, JSONStringWriter& writer,
                       const char* json, idx_t len, bool wrap,
                       AllocatedData& out, idx_t& size, JSONParseError& error);

template<typename WRITE, typename FINISH>
bool JSONWriteBufferToArena(ArenaAllocator& allocator, idx_t size_hint,
                            JSONStringWriter& writer, WRITE&& write,
                            FINISH&& finish) {
  const auto capacity = JSONStringWriter::RewriteReserve(size_hint);
  const auto buffer =
    StringVector::AllocateShrinkableBuffer(allocator, capacity);
  JSONWriteTarget into(writer, char_ptr_cast(buffer), capacity, &allocator);
  const bool written = write();
  if (written) {
    finish(writer.Target());
  }
  StringVector::FinalizeShrinkableBuffer(
    allocator, data_ptr_cast(writer.Target()), writer.TargetCapacity(),
    written ? writer.Size() : 0);
  return written;
}

template<typename WRITE>
bool JSONWriteToHeap(StringHeap& heap, idx_t size_hint,
                     JSONStringWriter& writer, string_t& result,
                     WRITE&& write) {
  return JSONWriteBufferToArena(
    heap.GetAllocator(), size_hint, writer, std::forward<WRITE>(write),
    [&](const char* text) {
      result = string_t(text, NumericCast<uint32_t>(writer.Size()));
    });
}

template<typename WRITE>
bool JSONWriteToVector(Vector& vector, idx_t size_hint,
                       JSONStringWriter& writer, string_t& result,
                       WRITE&& write) {
  return JSONWriteToHeap(StringVector::GetStringHeap(vector), size_hint, writer,
                         result, std::forward<WRITE>(write));
}

class JSONBuilder {
 public:
  explicit JSONBuilder(ArenaAllocator& arena_p) : arena(arena_p) {}

  JSONBuildValue* Null() { return Make(JSONValueType::JSON_NULL); }
  JSONBuildValue* Boolean(bool value);
  JSONBuildValue* UnsignedInteger(uint64_t value);
  JSONBuildValue* SignedInteger(int64_t value);
  JSONBuildValue* Double(double value);
  JSONBuildValue* String(std::string_view value);
  JSONBuildValue* Raw(std::string_view value);
  JSONBuildValue* Object();
  JSONBuildValue* Array();
  JSONBuildValue* Copy(const JSONBuildValue& value);
  std::string_view Key(std::string_view key) {
    return std::string_view(CopyString(key), key.size());
  }
  static void Add(JSONBuildValue& object, std::string_view key,
                  JSONBuildValue* value, bool verbatim = false);
  static void Append(JSONBuildValue& array, JSONBuildValue* value);

 private:
  JSONBuildValue* Make(JSONValueType type);
  const char* CopyString(std::string_view value);

 private:
  ArenaAllocator& arena;
};

class JSONValue {
 public:
  JSONValue() : node(nullptr) {}
  explicit JSONValue(const JSONNode* node_p) : node(node_p) {}

  bool IsValid() const { return node != nullptr; }
  JSONValueType GetType() const {
    return node ? node->type : JSONValueType::INVALID;
  }
  bool IsNull() const { return node && node->type == JSONValueType::JSON_NULL; }
  bool IsString() const { return node && node->type == JSONValueType::STRING; }
  bool IsArray() const { return node && node->type == JSONValueType::ARRAY; }
  bool IsObject() const { return node && node->type == JSONValueType::OBJECT; }
  bool IsInteger() const { return node && node->IsInteger(); }

  std::string_view GetString() const;
  bool GetBoolean() const {
    return node && node->type == JSONValueType::BOOLEAN && node->boolean;
  }
  uint64_t GetUnsignedInteger() const { return node->unsigned_integer; }
  int64_t GetSignedInteger() const { return node->signed_integer; }
  double GetDouble() const { return node->real; }

  JSONValue GetMember(std::string_view key) const {
    return JSONValue(node ? node->Get(key) : nullptr);
  }
  void IterateArray(absl::FunctionRef<void(JSONValue)> callback) const;
  void IterateObject(
    absl::FunctionRef<void(std::string_view, JSONValue)> callback) const;

  std::string ToString(JSONWriteFlags flags = JSONWriteFlags::NONE) const;

  const JSONNode* GetNode() const { return node; }

 private:
  const JSONNode* node;
};

class JSONDocument {
 public:
  JSONDocument() = default;
  JSONDocument(const JSONDocument&) = delete;
  JSONDocument& operator=(const JSONDocument&) = delete;
  JSONDocument(JSONDocument&& other) noexcept = default;

  static std::unique_ptr<JSONDocument> Parse(
    const char* data, idx_t len, JSONReadFlags flags = JSONReadFlags::NONE);
  static std::unique_ptr<JSONDocument> TryParse(
    const char* data, idx_t len, JSONParseError& error,
    JSONReadFlags flags = JSONReadFlags::NONE);

  JSONValue GetRoot() const { return JSONValue(root); }
  std::string ToString(JSONWriteFlags flags = JSONWriteFlags::NONE) const {
    return GetRoot().ToString(flags);
  }

 private:
  std::unique_ptr<JSONTreeParser> parser;
  const JSONNode* root = nullptr;
};

class JSONMutableValue {
  friend class JSONWriter;

 public:
  void Add(std::string_view key, JSONMutableValue value);
  void AddString(std::string_view key, std::string_view text) {
    JSONBuilder::Add(*value, builder->Key(key), builder->String(text));
  }
  void Append(JSONMutableValue value);
  void AppendString(std::string_view text) {
    JSONBuilder::Append(*value, builder->String(text));
  }

 private:
  JSONMutableValue(JSONBuilder* builder_p, JSONBuildValue* value_p)
    : builder(builder_p), value(value_p) {}

 private:
  JSONBuilder* builder;
  JSONBuildValue* value;
};

class JSONWriter {
 public:
  JSONWriter();
  ~JSONWriter();
  JSONWriter(const JSONWriter&) = delete;
  JSONWriter& operator=(const JSONWriter&) = delete;
  JSONWriter(JSONWriter&& other) noexcept;

  JSONMutableValue CreateObject();
  JSONMutableValue CreateArray();
  JSONMutableValue CreateString(std::string_view value);
  JSONMutableValue CreateNull();
  JSONMutableValue CreateBoolean(bool value);
  JSONMutableValue CreateSignedInteger(int64_t value);
  JSONMutableValue CreateDouble(double value);

  void SetRoot(JSONMutableValue value);
  std::string ToString(JSONWriteFlags flags = JSONWriteFlags::NONE) const;

 private:
  struct State;

  JSONMutableValue Wrap(JSONBuildValue* value);

 private:
  std::unique_ptr<State> state;
};

}  // namespace duckdb

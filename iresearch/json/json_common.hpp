////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <optional>

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/decimal_cast_operators.hpp"
#include "iresearch/common/operator/string_cast.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

//! JSONKey / json_key_map_t speeds up mapping from JSON key to column ID
struct JSONKey {
  const char* ptr;
  size_t len;
};

struct JSONKeyHash {
  inline std::size_t operator()(const JSONKey& k) const {
    size_t result;
    if (k.len >= sizeof(size_t)) {
      memcpy(&result, k.ptr + k.len - sizeof(size_t), sizeof(size_t));
    } else {
      result = 0;
      memcpy(&result, k.ptr, k.len);
    }
    return result;
  }
};

struct JSONKeyEquality {
  inline bool operator()(const JSONKey& a, const JSONKey& b) const {
    if (a.len != b.len) {
      return false;
    }
    return memcmp(a.ptr, b.ptr, a.len) == 0;
  }
};

template<typename T>
using json_key_map_t =
  irs::containers::NodeHashMap<JSONKey, T, JSONKeyHash, JSONKeyEquality>;

//! The type of a single element of a JSON path
enum class JSONPathElementType : uint8_t {
  //! Object key ($.key)
  KEY,
  //! Array index ($[0])
  INDEX,
  //! Array index counting from the back ($[#-1] or $[-1])
  REVERSE_INDEX,
  //! The position after the last array element ($[#])
  APPEND,
  //! Array wildcard ($[*])
  WILDCARD,
  //! Object wildcard ($.*)
  KEY_WILDCARD,
  //! Recursive wildcard ($.**), followed by a KEY element for $..key
  RECURSIVE_WILDCARD,
  //! JSON Pointer reference token: a member key, or an array index when [index]
  //! is valid
  POINTER,
};

//! A single element of a JSON path
struct JSONPathElement {
  JSONPathElementType type = JSONPathElementType::KEY;
  //! Key for KEY elements
  std::string key;
  //! Index for INDEX and REVERSE_INDEX elements
  idx_t index = 0;
};

inline bool IsWildcardElement(const JSONPathElement& element) {
  return element.type == JSONPathElementType::WILDCARD ||
         element.type == JSONPathElementType::KEY_WILDCARD ||
         element.type == JSONPathElementType::RECURSIVE_WILDCARD;
}

struct JSONPath {
  std::vector<JSONPathElement> elements;
  idx_t count = 0;
  std::vector<JSONPathStep> steps;
};

//! Iterates over the elements of a JSON path ($.field[index]... syntax)
class JSONPathIterator {
 public:
  //! The path must start with '$' (validate before constructing)
  JSONPathIterator(const char* ptr, idx_t len, bool binder);
  //! Get the next path element, returns false when the path is exhausted.
  //! Throws on a malformed path.
  bool Next(JSONPathElement& element);
  const char* Position() const { return ptr; }

 private:
  const char* ptr;
  const char* const end;
  const bool binder;
  std::string pending_key;
  bool pending = false;
};

enum class JSONPathForm : uint8_t {
  AS_GIVEN,
  INDEX,
  POINTER_KEY,
  QUOTED_KEY,
};

inline JSONPathForm GetJSONPathForm(const char* ptr, idx_t len, bool integral) {
  if (len == 0 || *ptr == '/' || *ptr == '$') {
    return JSONPathForm::AS_GIVEN;
  }
  if (integral) {
    return JSONPathForm::INDEX;
  }
  return memchr(ptr, '"', len) ? JSONPathForm::POINTER_KEY
                               : JSONPathForm::QUOTED_KEY;
}

//! Common JSON functionality for most JSON functions
struct JSONCommon {
 public:
  //! Maximum recursion depth for recursive functions
  static constexpr idx_t MAX_RECURSION_DEPTH = 128;
  //! Read/Write flags
  static constexpr auto READ_FLAG = JSON_TYPE_READ_FLAGS;
  static constexpr auto STRICT_READ_FLAG = JSONReadFlags::BIGNUM_AS_RAW;
  static constexpr auto WRITE_FLAG = JSONWriteFlags::ALLOW_INF_AND_NAN;
  static constexpr auto WRITE_PRETTY_FLAG =
    JSONWriteFlags::ALLOW_INF_AND_NAN | JSONWriteFlags::PRETTY;

 public:
  //! Constant JSON type strings
  static constexpr const char* TYPE_STRING_NULL = "NULL";
  static constexpr const char* TYPE_STRING_BOOLEAN = "BOOLEAN";
  static constexpr const char* TYPE_STRING_BIGINT = "BIGINT";
  static constexpr const char* TYPE_STRING_UBIGINT = "UBIGINT";
  static constexpr const char* TYPE_STRING_DOUBLE = "DOUBLE";
  static constexpr const char* TYPE_STRING_HUGEINT = "HUGEINT";
  static constexpr const char* TYPE_STRING_VARCHAR = "VARCHAR";
  static constexpr const char* TYPE_STRING_ARRAY = "ARRAY";
  static constexpr const char* TYPE_STRING_OBJECT = "OBJECT";

  static inline const char* ValTypeToString(const JSONNode& val) {
    return JSONTypeName(val.type);
  }

  static inline string_t ValTypeToStringT(const JSONNode& val) {
    return string_t(ValTypeToString(val));
  }

  static inline LogicalTypeId ValTypeToLogicalTypeId(const JSONNode& val) {
    switch (val.type) {
      case JSONValueType::JSON_NULL:
        return LogicalTypeId::SQLNULL;
      case JSONValueType::STRING:
        return LogicalTypeId::VARCHAR;
      case JSONValueType::ARRAY:
        return LogicalTypeId::LIST;
      case JSONValueType::OBJECT:
        return LogicalTypeId::STRUCT;
      case JSONValueType::BOOLEAN:
        return LogicalTypeId::BOOLEAN;
      case JSONValueType::UNSIGNED_INTEGER:
        return LogicalTypeId::UBIGINT;
      case JSONValueType::SIGNED_INTEGER:
        return LogicalTypeId::BIGINT;
      case JSONValueType::DOUBLE:
      case JSONValueType::RAW:
        return LogicalTypeId::DOUBLE;
      default:
        throw InternalException(
          "Unexpected JSON value type in ValTypeToLogicalTypeId");
    }
  }

 public:
  static inline const JSONNode* ReadDocumentUnsafe(JSONTreeParser& parser,
                                                   const string_t& input,
                                                   JSONParseError& error) {
    return parser.ParseBorrowed(input.GetData(), input.GetSize(), error);
  }
  static inline const JSONNode& ReadDocument(JSONTreeParser& parser,
                                             const char* data, idx_t size) {
    JSONParseError error;
    auto root = parser.Parse(data, size, error);
    if (!root) {
      ThrowParseError(data, size, error);
    }
    return *root;
  }
  static inline const JSONNode& ReadDocument(JSONTreeParser& parser,
                                             const string_t& input) {
    return ReadDocument(parser, input.GetData(), input.GetSize());
  }
  static inline const JSONNode& ReadBorrowedDocument(JSONTreeParser& parser,
                                                     const char* data,
                                                     idx_t size) {
    JSONParseError error;
    auto root = parser.ParseBorrowed(data, size, error);
    if (!root) {
      ThrowParseError(data, size, error);
    }
    return *root;
  }
  static inline const JSONNode& ReadBorrowedDocument(JSONTreeParser& parser,
                                                     const string_t& input) {
    return ReadBorrowedDocument(parser, input.GetData(), input.GetSize());
  }
  static std::string FormatParseError(const char* data, idx_t length,
                                      const JSONParseError& error,
                                      std::string_view extra = {}) {
    D_ASSERT(error.HasError());
    // Truncate, so we don't print megabytes worth of JSON
    const bool truncated = length > 50;
    // Have to replace \r, otherwise output is unreadable
    return absl::StrCat(
      "Malformed JSON at byte ", error.position, " of input: ", error.message,
      ". ", extra, " Input: \"",
      absl::StrReplaceAll(std::string_view(data, truncated ? 47 : length),
                          {{"\r", "\\r"}}),
      truncated ? "..." : "", "\"");
  }
  static void ThrowParseError(const char* data, idx_t length,
                              const JSONParseError& error,
                              std::string_view extra = {}) {
    throw InvalidInputException(FormatParseError(data, length, error, extra));
  }
  static inline string_t WriteDocument(JSONTreeParser& parser,
                                       const string_t& input,
                                       JSONStringWriter& writer,
                                       Vector& vector) {
    JSONParseError error;
    string_t result;
    if (!JSONWriteToVector(vector, input.GetSize(), writer, result, [&] {
          return parser.Write(input.GetData(), input.GetSize(), writer, error);
        })) {
      ThrowParseError(input.GetData(), input.GetSize(), error);
    }
    return result;
  }
  template<typename WRITE>
  static string_t WriteTo(Vector& vector, idx_t size_hint,
                          JSONStringWriter& writer, WRITE&& write) {
    string_t result;
    JSONWriteToVector(vector, size_hint, writer, result, [&] {
      write();
      return true;
    });
    return result;
  }
  static inline string_t WriteVal(const JSONNode& val, JSONStringWriter& writer,
                                  Vector& vector) {
    return WriteTo(vector, 0, writer, [&] { writer.Value(val); });
  }
  static std::string Truncate(std::string_view text, idx_t max_len) {
    return max_len < text.size() ? absl::StrCat(text.substr(0, max_len), "...")
                                 : std::string(text);
  }
  //! Slow and easy ToString for errors
  static std::string ValToString(const JSONNode& val,
                                 idx_t max_len = DConstants::INVALID_INDEX);
  static void ThrowValFormatError(std::string_view prefix, const JSONNode& val);

 public:
  //===--------------------------------------------------------------------===//
  // JSON pointer / path
  //===--------------------------------------------------------------------===//
  enum class JSONPathType : uint8_t {
    //! Extract a single value
    REGULAR = 0,
    //! Extract multiple values (when we have a '*' wildcard in the JSON Path)
    WILDCARD = 1,
  };

  //! Validate JSON Path ($.field[index]... syntax), returns true if there are
  //! wildcards in the path
  static JSONPathType ValidatePath(const char* ptr, const idx_t& len,
                                   const bool binder);

  static JSONPathType ParsePath(const char* ptr, idx_t len, bool integral,
                                bool binder, JSONPath& path);
  //! Get JSON path ($.field[index]... syntax)
  static const JSONNode* GetPath(const JSONNode* val, const char* ptr,
                                 const idx_t& len);
  //! Parse a JSON path ($.field[index]... syntax, no wildcards) into path
  //! elements
  static std::vector<JSONPathElement> ParsePathElements(const char* ptr,
                                                        idx_t len, bool binder);
  //! Appends ".key" to the path, quoting the key (as in "$.\"a.b\"") when
  //! needed so that the resulting path round-trips through JSON path extraction
  //! (issue #23148)
  static void AppendPathKey(std::string& path, std::string_view key);

  //! Decodes the JSON Pointer reference token at [ptr] up to the next '/',
  //! false on an invalid '~' escape
  static bool ReadPointerToken(const char*& ptr, const char* end,
                               std::string& token);
  //! The array index a JSON Pointer reference token spells, false when it is
  //! not one
  static bool PointerIndex(std::string_view token, idx_t& index);
};

}  // namespace duckdb

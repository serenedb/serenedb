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

#include "iresearch/json/json_common.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/common/exception/binder_exception.hpp"

namespace duckdb {

using JSONPathType = JSONCommon::JSONPathType;

std::string JSONCommon::ValToString(const JSONNode& val, idx_t max_len) {
  JSONStringWriter writer(WRITE_FLAG);
  writer.Value(val);
  return Truncate(writer.View(), max_len);
}

void JSONCommon::ThrowValFormatError(std::string_view prefix,
                                     const JSONNode& val) {
  throw InvalidInputException(
    absl::StrCat(prefix, JSONCommon::ValToString(val)));
}

std::string ThrowPathError(const char* ptr, const char* end,
                           const bool binder) {
  ptr--;
  auto msg = absl::StrCat("JSON path error near '",
                          std::string_view(ptr, end - ptr), "'");
  if (binder) {
    throw BinderException(msg);
  } else {
    throw InvalidInputException(msg);
  }
}

struct JSONKeyReadResult {
 public:
  static inline JSONKeyReadResult Empty() { return {idx_t(0), false, false}; }

  static inline JSONKeyReadResult WildCard() { return {1, false, true}; }

  static inline JSONKeyReadResult RecWildCard() { return {2, true, true}; }

  static inline JSONKeyReadResult RecWildCardShortcut() {
    return {1, true, true};
  }

  inline bool IsValid() { return (chars_read != 0); }

  inline bool IsWildCard() { return wildcard; }

 public:
  idx_t chars_read;
  bool recursive;
  bool wildcard;
};

static inline JSONKeyReadResult ReadString(const char* ptr,
                                           const char* const end,
                                           const bool escaped,
                                           std::string& key) {
  const char* const before = ptr;
  if (escaped) {
    key.clear();
    bool backslash = false;
    while (ptr != end) {
      if (backslash) {
        if (*ptr != '"' && *ptr != '\\') {
          key += '\\';
        }
        backslash = false;
      } else {
        if (*ptr == '"') {
          break;
        } else if (*ptr == '\\') {
          backslash = true;
          ptr++;
          continue;
        }
      }
      key += *ptr++;
    }
    if (ptr == end || backslash) {
      return JSONKeyReadResult::Empty();
    }
  } else {
    while (ptr != end) {
      if (*ptr == '.' || *ptr == '[') {
        break;
      }
      ptr++;
    }
    key.assign(before, NumericCast<idx_t>(ptr - before));
  }
  return {idx_t(ptr - before), false, key == "*"};
}

static inline idx_t ReadInteger(const char* ptr, const char* const end,
                                idx_t& idx) {
  static constexpr auto IDX_T_SAFE_DIG = 19;
  static constexpr auto IDX_T_MAX = ((idx_t)(~(idx_t)0));

  const char* const before = ptr;
  idx = 0;
  for (idx_t i = 0; i < IDX_T_SAFE_DIG; i++) {
    if (ptr == end) {
      // No closing ']'
      return 0;
    }
    if (*ptr == ']') {
      break;
    }
    uint8_t add = (uint8_t)(*ptr - '0');
    if (add <= 9) {
      idx = add + idx * 10;
    } else {
      // Not a digit
      return 0;
    }
    ptr++;
  }
  // Invalid if overflow
  return idx >= (idx_t)IDX_T_MAX ? 0 : ptr - before;
}

static inline JSONKeyReadResult ReadKey(const char* ptr, const char* const end,
                                        std::string& key) {
  D_ASSERT(ptr != end);
  if (*ptr == '*') {  // Wildcard
    if (ptr + 1 != end && *(ptr + 1) == '*') {
      return JSONKeyReadResult::RecWildCard();
    }
    return JSONKeyReadResult::WildCard();
  }
  bool recursive = false;
  if (*ptr == '.') {
    const char next = ptr + 1 == end ? '\0' : *(ptr + 1);
    if (next == '*') {
      return JSONKeyReadResult::RecWildCard();
    }
    if (next == '[') {
      return JSONKeyReadResult::RecWildCardShortcut();
    }
    ptr++;
    recursive = true;
  }
  if (ptr == end) {
    // recursive '.' with no key following it
    return JSONKeyReadResult::Empty();
  }
  bool escaped = false;
  if (*ptr == '"') {
    ptr++;  // Skip past opening '"'
    escaped = true;
  }
  auto result = ReadString(ptr, end, escaped, key);
  if (!result.IsValid()) {
    return result;
  }
  if (escaped) {
    result.chars_read += 2;  // Account for surrounding quotes
  }
  if (recursive) {
    result.chars_read += 1;
    result.recursive = true;
  }
  return result;
}

static inline bool ReadArrayIndex(const char*& ptr, const char* const end,
                                  JSONPathElement& element) {
  D_ASSERT(ptr != end);
  if (*ptr == '*') {  // Wildcard
    ptr++;
    if (ptr == end || *ptr != ']') {
      return false;
    }
    element.type = JSONPathElementType::WILDCARD;
  } else {
    element.type = JSONPathElementType::INDEX;
    if (*ptr == '#') {  // SQLite syntax to index from back of array
      ptr++;            // Skip over '#'
      if (ptr == end) {
        return false;
      }
      if (*ptr == ']') {
        element.type = JSONPathElementType::APPEND;
        ptr++;
        return true;
      }
      if (*ptr != '-') {
        return false;
      }
    }
    if (*ptr == '-') {
      ptr++;  // Skip over '-'
      element.type = JSONPathElementType::REVERSE_INDEX;
    }
    auto idx_len = ReadInteger(ptr, end, element.index);
    if (idx_len == 0) {
      return false;
    }
    ptr += idx_len;
  }
  ptr++;  // Skip past closing ']'
  return true;
}

JSONPathIterator::JSONPathIterator(const char* ptr_p, idx_t len, bool binder_p)
  : ptr(ptr_p), end(ptr_p + len), binder(binder_p) {
  D_ASSERT(len >= 1 && *ptr == '$');
  ptr++;  // Skip past '$'
}

bool JSONPathIterator::Next(JSONPathElement& element) {
  if (pending) {
    pending = false;
    element.type = JSONPathElementType::KEY;
    element.key.swap(pending_key);
    return true;
  }
  if (ptr == end) {
    return false;
  }
  const auto& c = *ptr++;
  if (ptr == end) {
    ThrowPathError(ptr, end, binder);
  }
  switch (c) {
    case '.': {  // Object field
      auto key = ReadKey(ptr, end, element.key);
      if (!key.IsValid()) {
        ThrowPathError(ptr, end, binder);
      }
      ptr += key.chars_read;
      if (key.recursive) {
        element.type = JSONPathElementType::RECURSIVE_WILDCARD;
        if (!key.IsWildCard()) {
          pending = true;
          pending_key.swap(element.key);
        }
      } else if (key.IsWildCard()) {
        element.type = JSONPathElementType::KEY_WILDCARD;
      } else {
        element.type = JSONPathElementType::KEY;
      }
      break;
    }
    case '[': {  // Array index
      if (!ReadArrayIndex(ptr, end, element)) {
        ThrowPathError(ptr, end, binder);
      }
      break;
    }
    default:
      ThrowPathError(ptr, end, binder);
  }
  return true;
}

JSONPathType JSONCommon::ValidatePath(const char* ptr, const idx_t& len,
                                      const bool binder) {
  D_ASSERT(len >= 1 && *ptr == '$');
  JSONPathType path_type = JSONPathType::REGULAR;
  JSONPathIterator iterator(ptr, len, binder);
  JSONPathElement element;
  while (iterator.Next(element)) {
    if (IsWildcardElement(element)) {
      path_type = JSONPathType::WILDCARD;
    }
  }
  return path_type;
}

//! Resolve a single path element against a JSON value
static inline const JSONNode* GetPathElement(const JSONNode* val,
                                             const JSONPathElement& element) {
  switch (element.type) {
    case JSONPathElementType::KEY:
      return val->Get(std::string_view(element.key));
    case JSONPathElementType::INDEX:
    case JSONPathElementType::REVERSE_INDEX: {
      if (val->type != JSONValueType::ARRAY) {
        return nullptr;
      }
      auto array_index = element.index;
      if (element.type == JSONPathElementType::REVERSE_INDEX &&
          array_index != 0) {
        array_index = val->size - array_index;
      }
      return val->Get(array_index);
    }
    case JSONPathElementType::APPEND:
      // [#] always returns NULL in SQLite
      return nullptr;
    default:  // LCOV_EXCL_START
      throw InternalException(
        "Invalid JSON path element encountered, call JSONCommon::ValidatePath "
        "first!");
  }  // LCOV_EXCL_STOP
}

const JSONNode* JSONCommon::GetPath(const JSONNode* val, const char* ptr,
                                    const idx_t& len) {
  // Path has been validated at this point
  JSONPathIterator iterator(ptr, len, false);
  JSONPathElement element;
  while (val != nullptr && iterator.Next(element)) {
    val = GetPathElement(val, element);
  }
  return val;
}

static JSONPathElement& NextPathElement(JSONPath& path) {
  if (path.count == path.elements.size()) {
    path.elements.emplace_back();
  }
  return path.elements[path.count++];
}

static JSONCommon::JSONPathType ReadPathElements(const char* ptr, idx_t len,
                                                 bool binder, JSONPath& path) {
  auto type = JSONCommon::JSONPathType::REGULAR;
  JSONPathIterator iterator(ptr, len, binder);
  while (iterator.Next(NextPathElement(path))) {
    if (IsWildcardElement(path.elements[path.count - 1])) {
      type = JSONCommon::JSONPathType::WILDCARD;
    }
  }
  path.count--;
  return type;
}

static void ReadPointerElements(const char* ptr, const char* end, bool slashed,
                                JSONPath& path) {
  while (slashed || ptr < end) {
    if (!slashed) {
      if (*ptr != '/') {
        break;
      }
      ptr++;
    }
    slashed = false;
    auto& element = NextPathElement(path);
    if (!JSONCommon::ReadPointerToken(ptr, end, element.key)) {
      element.type = JSONPathElementType::APPEND;
      return;
    }
    element.type = JSONPathElementType::POINTER;
    if (!JSONCommon::PointerIndex(element.key, element.index)) {
      element.index = DConstants::INVALID_INDEX;
    }
  }
  if (ptr < end) {
    NextPathElement(path).type = JSONPathElementType::APPEND;
  }
}

JSONCommon::JSONPathType JSONCommon::ParsePath(const char* ptr, idx_t len,
                                               bool integral, bool binder,
                                               JSONPath& path) {
  path.count = 0;
  path.steps.clear();
  auto type = JSONPathType::REGULAR;
  switch (GetJSONPathForm(ptr, len, integral)) {
    case JSONPathForm::INDEX: {
      char text[64];
      if (len + 3 <= sizeof(text)) {
        text[0] = '$';
        text[1] = '[';
        memcpy(text + 2, ptr, len);
        text[len + 2] = ']';
        type = ReadPathElements(text, len + 3, binder, path);
      } else {
        const auto index = absl::StrCat("$[", std::string_view(ptr, len), "]");
        type = ReadPathElements(index.c_str(), index.size(), binder, path);
      }
      break;
    }
    case JSONPathForm::POINTER_KEY:
      ReadPointerElements(ptr, ptr + len, true, path);
      break;
    case JSONPathForm::QUOTED_KEY:
      if (!memchr(ptr, '\\', len)) {
        auto& element = NextPathElement(path);
        element.type = JSONPathElementType::KEY;
        element.key.assign(ptr, len);
      } else {
        const auto quoted =
          absl::StrCat("$.\"", std::string_view(ptr, len), "\"");
        type = ReadPathElements(quoted.c_str(), quoted.size(), binder, path);
      }
      break;
    default:
      if (len == 0) {
        break;
      }
      if (*ptr == '/') {
        ReadPointerElements(ptr, ptr + len, false, path);
        break;
      }
      type = ReadPathElements(ptr, len, binder, path);
      break;
  }
  path.steps.reserve(path.count);
  for (idx_t i = 0; i < path.count; i++) {
    const auto& element = path.elements[i];
    switch (element.type) {
      case JSONPathElementType::KEY:
        path.steps.push_back(JSONPathStep::Key(element.key));
        break;
      case JSONPathElementType::INDEX:
        path.steps.push_back(JSONPathStep::Index(element.index));
        break;
      case JSONPathElementType::REVERSE_INDEX:
        path.steps.push_back(JSONPathStep::Index(element.index, true));
        break;
      case JSONPathElementType::POINTER:
        path.steps.push_back(
          element.index == DConstants::INVALID_INDEX
            ? JSONPathStep::Key(element.key)
            : JSONPathStep::Member(element.key, element.index));
        break;
      case JSONPathElementType::WILDCARD:
        path.steps.push_back(
          JSONPathStep::Wildcard(JSONPathStepType::ELEMENTS));
        break;
      case JSONPathElementType::KEY_WILDCARD:
        path.steps.push_back(JSONPathStep::Wildcard(JSONPathStepType::MEMBERS));
        break;
      case JSONPathElementType::RECURSIVE_WILDCARD:
        path.steps.push_back(JSONPathStep::Wildcard(JSONPathStepType::DESCENT));
        break;
      default:
        path.steps.push_back(
          JSONPathStep::Index(std::numeric_limits<idx_t>::max()));
        break;
    }
  }
  return type;
}

std::vector<JSONPathElement> JSONCommon::ParsePathElements(const char* ptr,
                                                           idx_t len,
                                                           bool binder) {
  std::vector<JSONPathElement> elements;
  JSONPathIterator iterator(ptr, len, binder);
  JSONPathElement element;
  while (iterator.Next(element)) {
    elements.push_back(element);
  }
  return elements;
}

//! Whether an object key can appear unquoted in a JSON path (as in "$.key").
//! Mirrors SQLite's json_each/json_tree: only keys consisting of an ASCII
//! letter followed by ASCII alphanumerics/underscores go unquoted
static bool JSONPathKeyNeedsQuoting(std::string_view key) {
  if (key.empty() || !absl::ascii_isalpha(key[0])) {
    return true;
  }
  for (const auto c : key) {
    if (!absl::ascii_isalnum(c) && c != '_') {
      return true;
    }
  }
  return false;
}

void JSONCommon::AppendPathKey(std::string& path, std::string_view key) {
  path += '.';
  if (!JSONPathKeyNeedsQuoting(key)) {
    path += key;
    return;
  }
  path += '"';
  for (const auto c : key) {
    if (c == '"' || c == '\\') {
      path += '\\';
    }
    path += c;
  }
  path += '"';
}

bool JSONCommon::ReadPointerToken(const char*& ptr, const char* end,
                                  std::string& token) {
  token.clear();
  while (ptr < end && *ptr != '/') {
    if (*ptr == '~') {
      if (ptr + 1 >= end || (ptr[1] != '0' && ptr[1] != '1')) {
        return false;
      }
      token += ptr[1] == '0' ? '~' : '/';
      ptr += 2;
      continue;
    }
    token += *ptr++;
  }
  return true;
}

bool JSONCommon::PointerIndex(std::string_view token, idx_t& index) {
  if (token.empty() || (token.size() > 1 && token[0] == '0')) {
    return false;
  }
  index = 0;
  for (auto c : token) {
    if (!absl::ascii_isdigit(c) ||
        index > std::numeric_limits<uint32_t>::max()) {
      return false;
    }
    index = index * 10 + static_cast<idx_t>(c - '0');
  }
  return true;
}

}  // namespace duckdb

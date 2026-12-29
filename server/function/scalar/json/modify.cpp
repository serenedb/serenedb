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

#include <span>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

enum class JSONModifyType : uint8_t {
  SET,
  INSERT,
  REPLACE,
  REMOVE,
};

//! Parse a JSONPath or bare key into path elements (throws on malformed paths
//! and wildcards)
static std::vector<JSONPathElement> ParseModifyPath(const char* ptr,
                                                    idx_t len) {
  std::vector<JSONPathElement> elements;
  if (len == 0) {
    return elements;  // The empty path addresses the whole document
  }
  if (*ptr == '$') {
    elements = JSONCommon::ParsePathElements(ptr, len);
    for (const auto& element : elements) {
      if (IsWildcardElement(element)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("JSON path wildcards are not supported in JSON "
                                "modification functions"));
      }
    }
  } else {
    // Bare key name
    JSONPathElement element;
    element.type = JSONPathElementType::KEY;
    element.key.assign(ptr, len);
    elements.push_back(std::move(element));
  }
  return elements;
}

//! Bind data for the JSON modification functions, holds the path elements of a
//! constant path
struct JSONModifyFunctionData : public FunctionData {
 public:
  JSONModifyFunctionData(bool constant_p, std::string path_p)
    : constant(constant_p), path(std::move(path_p)) {
    if (constant && (path.empty() || path[0] != '/')) {
      // JSONPath, bare key, or empty path: parse it once so execution can skip
      // tokenizing it per row
      try {
        elements = ParseModifyPath(path.c_str(), path.size());
        use_elements = true;
      } catch (const irs::SqlError&) {
        // Invalid path: parse per row instead, so the error surfaces only if a
        // row is actually evaluated, keeping it catchable by TRY and silent in
        // unreachable branches
      }
    }
  }
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<JSONModifyFunctionData>(constant, path);
  }
  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<JSONModifyFunctionData>(other_p);
    return constant == other.constant && path == other.path;
  }
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input) {
    bool constant = false;
    std::string path;
    auto path_val = input.TryGetConstant(1);
    if (path_val && !path_val->IsNull()) {
      constant = true;
      path =
        path_val->DefaultCastAs(LogicalType::VARCHAR).GetValue<std::string>();
    }
    return std::make_unique<JSONModifyFunctionData>(constant, std::move(path));
  }

 public:
  const bool constant;
  bool use_elements = false;
  const std::string path;
  std::vector<JSONPathElement> elements;
};

//! Resolve an array path element to a position, returns false if it is out of
//! range
static bool ResolveArrayPosition(idx_t arr_len, const JSONPathElement& element,
                                 idx_t& pos) {
  switch (element.type) {
    case JSONPathElementType::INDEX:
      pos = element.index;
      break;
    case JSONPathElementType::REVERSE_INDEX:
      if (element.index > arr_len) {
        return false;
      }
      pos = arr_len - element.index;
      break;
    case JSONPathElementType::APPEND:
      pos = arr_len;
      break;
    default:
      return false;
  }
  return pos <= arr_len;
}

static bool ParsePointerIndex(const std::string& token, idx_t& index) {
  if (token == "-") {
    index = std::numeric_limits<idx_t>::max();
    return true;
  }
  return JSONCommon::PointerIndex(token, index);
}

struct JSONModifyContainer {
  bool object;
  std::string_view key;
};

class JSONModifier {
 public:
  JSONModifier(JSONModifyType type_p, const JSONModifyFunctionData& info_p)
    : type(type_p),
      constant_pointer(info_p.constant && info_p.path.starts_with('/')),
      info(info_p) {
    if (constant_pointer) {
      pointer_valid = ParsePointer(info.path.data(), info.path.size());
    }
  }

  //! Apply a modification at a JSONPath or JSON Pointer, using the bind data's
  //! path elements when available
  bool Write(JSONStringWriter& writer, const JSONNode& root,
             const string_t& path_str, const JSONNode* new_val) {
    if (info.use_elements) {
      return WriteAtElements(writer, root, info.elements, new_val);
    }
    if (constant_pointer) {
      WriteAtPointer(writer, root, pointer_valid, new_val);
      return true;
    }
    // Non constant path, or a constant path that did not parse at bind time
    // (the error surfaces here)
    auto ptr = path_str.GetData();
    auto len = path_str.GetSize();
    if (len != 0 && *ptr == '/') {
      WriteAtPointer(writer, root, ParsePointer(ptr, len), new_val);
      return true;
    }
    return WriteAtElements(writer, root, ParseModifyPath(ptr, len), new_val);
  }

 private:
  bool WriteAtElements(JSONStringWriter& writer, const JSONNode& root,
                       std::span<const JSONPathElement> elements,
                       const JSONNode* new_val) {
    if (elements.empty()) {
      if (type == JSONModifyType::REMOVE) {
        return false;
      }
      writer.Value(type == JSONModifyType::INSERT ? root : *new_val);
      return true;
    }
    Reset(root);
    if (ResolveElements(elements)) {
      WriteModified(writer, 0, new_val);
    } else {
      writer.Value(root);
    }
    return true;
  }

  void WriteAtPointer(JSONStringWriter& writer, const JSONNode& root,
                      bool valid, const JSONNode* new_val) {
    Reset(root);
    if (valid && ResolvePointer()) {
      WriteModified(writer, 0, new_val);
    } else {
      writer.Value(root);
    }
  }

  void Reset(const JSONNode& root) {
    path.clear();
    path.push_back(&root);
    created.clear();
    remove = false;
  }

  bool ResolveElements(std::span<const JSONPathElement> elements) {
    const auto create =
      type == JSONModifyType::SET || type == JSONModifyType::INSERT;
    for (idx_t i = 0; i + 1 < elements.size(); i++) {
      auto& val = *path.back();
      auto& element = elements[i];
      const JSONNode* child;
      if (element.type == JSONPathElementType::KEY) {
        if (val.type != JSONValueType::OBJECT) {
          return false;
        }
        key = element.key;
        child = val.Get(key);
      } else {
        if (val.type != JSONValueType::ARRAY ||
            !ResolveArrayPosition(val.size, element, position)) {
          return false;
        }
        child = val.Get(position);
      }
      if (child) {
        path.push_back(child);
        continue;
      }
      if (!create) {
        return false;
      }
      for (idx_t j = i + 1; j < elements.size(); j++) {
        auto& next = elements[j];
        idx_t next_position;
        if (next.type == JSONPathElementType::KEY) {
          created.push_back({true, next.key});
        } else if (ResolveArrayPosition(0, next, next_position)) {
          created.push_back({false, std::string_view()});
        } else {
          return false;
        }
      }
      return true;
    }
    auto& val = *path.back();
    auto& element = elements.back();
    bool exists;
    if (element.type == JSONPathElementType::KEY) {
      if (val.type != JSONValueType::OBJECT) {
        return false;
      }
      key = element.key;
      exists = val.Get(key) != nullptr;
    } else {
      if (val.type != JSONValueType::ARRAY ||
          !ResolveArrayPosition(val.size, element, position)) {
        return false;
      }
      exists = position < val.size;
    }
    if (type == JSONModifyType::INSERT && exists) {
      return false;  // Existing values are never overwritten
    }
    if ((type == JSONModifyType::REPLACE || type == JSONModifyType::REMOVE) &&
        !exists) {
      return false;  // Missing paths are never created
    }
    remove = type == JSONModifyType::REMOVE;
    return true;
  }

  bool ParsePointer(const char* ptr, idx_t len) {
    tokens.clear();
    const auto end = ptr + len;
    while (ptr < end) {
      ptr++;
      tokens.emplace_back();
      if (!JSONCommon::ReadPointerToken(ptr, end, tokens.back())) {
        return false;
      }
    }
    return true;
  }

  bool ResolvePointer() {
    for (idx_t i = 0; i < tokens.size(); i++) {
      auto& val = *path.back();
      const JSONNode* child = nullptr;
      bool append = false;
      if (val.type == JSONValueType::OBJECT) {
        key = tokens[i];
        child = val.Get(key);
      } else if (val.type == JSONValueType::ARRAY) {
        idx_t index;
        if (ParsePointerIndex(tokens[i], index)) {
          append =
            index == val.size || index == std::numeric_limits<idx_t>::max();
          position = append ? val.size : index;
          child = val.Get(index);
        }
      } else {
        return false;
      }
      if (child && i + 1 < tokens.size()) {
        path.push_back(child);
        continue;
      }
      if (child) {
        if (type == JSONModifyType::INSERT) {
          return false;
        }
        remove = type == JSONModifyType::REMOVE;
        return true;
      }
      if (type == JSONModifyType::REPLACE || type == JSONModifyType::REMOVE ||
          (val.type == JSONValueType::ARRAY && !append)) {
        return false;
      }
      irs::containers::ReserveMore(created, tokens.size() - i - 1);
      for (idx_t j = i + 1; j < tokens.size(); j++) {
        created.push_back({true, tokens[j]});
      }
      return true;
    }
    return false;
  }

  void WriteNewValue(JSONStringWriter& writer, const JSONNode& new_val) {
    for (auto& container : created) {
      if (container.object) {
        writer.StartObject();
        writer.Key(container.key);
      } else {
        writer.StartArray();
      }
    }
    writer.Value(new_val);
    for (idx_t i = created.size(); i > 0; i--) {
      if (created[i - 1].object) {
        writer.EndObject();
      } else {
        writer.EndArray();
      }
    }
  }

  void WriteModified(JSONStringWriter& writer, idx_t depth,
                     const JSONNode* new_val) {
    auto& val = *path[depth];
    const auto modified = depth + 1 == path.size();
    const auto next = modified ? nullptr : path[depth + 1];
    if (val.type == JSONValueType::OBJECT) {
      writer.StartObject();
      bool written = false;
      for (auto& member_key : val.Keys()) {
        auto& member = *(&member_key + 1);
        if (modified && member_key.GetString() == key) {
          if (!remove && !written) {
            writer.Key(member_key.GetString());
            WriteNewValue(writer, *new_val);
            written = true;
          }
          continue;
        }
        writer.Key(member_key.GetString());
        if (&member == next) {
          WriteModified(writer, depth + 1, new_val);
        } else {
          writer.Value(member);
        }
      }
      if (modified && !remove && !written) {
        writer.Key(key);
        WriteNewValue(writer, *new_val);
      }
      writer.EndObject();
      return;
    }
    writer.StartArray();
    idx_t index = 0;
    for (auto& element : val.Elements()) {
      if (modified && index == position) {
        if (!remove) {
          WriteNewValue(writer, *new_val);
        }
      } else if (&element == next) {
        WriteModified(writer, depth + 1, new_val);
      } else {
        writer.Value(element);
      }
      index++;
    }
    if (modified && !remove && position == val.size) {
      WriteNewValue(writer, *new_val);
    }
    writer.EndArray();
  }

 private:
  const JSONModifyType type;
  bool remove = false;
  const bool constant_pointer;
  bool pointer_valid = false;
  const JSONModifyFunctionData& info;
  std::vector<const JSONNode*> path;
  std::string_view key;
  idx_t position = 0;
  std::vector<JSONModifyContainer> created;
  std::vector<std::string> tokens;
};

//! Shared implementation of json_set, json_insert, and json_replace
static void ModifyFunction(JSONModifyType type, DataChunk& args,
                           ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<JSONModifyFunctionData>(*func_expr.BindInfo());
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  JSONModifier modifier(type, info);

  const auto& values = args.data[2];
  const auto* constant_val =
    values.GetVectorType() == VectorType::CONSTANT_VECTOR
      ? ConstantVector::GetData<string_t>(values)
      : nullptr;
  const JSONNode* new_val = nullptr;
  TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
    args.data[0], args.data[1], values, result,
    [&](string_t doc_str, string_t path_str, string_t val_str) {
      auto& root = JSONCommon::ReadBorrowedDocument(lstate.parser, doc_str);
      if (!constant_val || !new_val) {
        new_val = &JSONCommon::ReadBorrowedDocument(
          lstate.second_parser, constant_val ? *constant_val : val_str);
      }

      return JSONCommon::WriteTo(
        result, doc_str.GetSize() + val_str.GetSize(), lstate.writer,
        [&] { modifier.Write(lstate.writer, root, path_str, new_val); });
    });
}

//! Set a value at a path in a JSON document (create if missing, overwrite if
//! exists)
static void JsonSetFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  ModifyFunction(JSONModifyType::SET, args, state, result);
}

//! Insert a value at a path in a JSON document (no-op if a value already exists
//! at the path)
static void JsonInsertFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  ModifyFunction(JSONModifyType::INSERT, args, state, result);
}

//! Replace the value at a path in a JSON document (no-op if the path does not
//! exist)
static void JsonReplaceFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  ModifyFunction(JSONModifyType::REPLACE, args, state, result);
}

//! Remove the value at a path in a JSON document (no-op if the path does not
//! exist)
static void JsonRemoveFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto& info = downCast<JSONModifyFunctionData>(*func_expr.BindInfo());
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  JSONModifier modifier(JSONModifyType::REMOVE, info);

  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result,
    [&](string_t doc_str, string_t path_str) -> std::optional<string_t> {
      auto& root = JSONCommon::ReadBorrowedDocument(lstate.parser, doc_str);

      string_t text;
      if (!JSONWriteToVector(
            result, doc_str.GetSize(), lstate.writer, text, [&] {
              return modifier.Write(lstate.writer, root, path_str, nullptr);
            })) {
        return std::nullopt;  // Removing the root leaves no document behind
      }
      return text;
    });
}

ScalarFunctionSet JSONFunctions::GetSetFunction() {
  ScalarFunction fun("json_set", {}, LogicalType::JSON(), JsonSetFunction,
                     JSONModifyFunctionData::Bind, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature()
    .AddParameter("json", LogicalType::JSON())
    .AddParameter("path", LogicalType::VARCHAR)
    .AddParameter("value", LogicalType::JSON());
  // throws for invalid JSON paths
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

ScalarFunctionSet JSONFunctions::GetInsertFunction() {
  ScalarFunction fun("json_insert", {}, LogicalType::JSON(), JsonInsertFunction,
                     JSONModifyFunctionData::Bind, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature()
    .AddParameter("json", LogicalType::JSON())
    .AddParameter("path", LogicalType::VARCHAR)
    .AddParameter("value", LogicalType::JSON());
  // throws for invalid JSON paths
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

ScalarFunctionSet JSONFunctions::GetReplaceFunction() {
  ScalarFunction fun("json_replace", {}, LogicalType::JSON(),
                     JsonReplaceFunction, JSONModifyFunctionData::Bind, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature()
    .AddParameter("json", LogicalType::JSON())
    .AddParameter("path", LogicalType::VARCHAR)
    .AddParameter("value", LogicalType::JSON());
  // throws for invalid JSON paths
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

ScalarFunctionSet JSONFunctions::GetRemoveFunction() {
  ScalarFunction fun("json_remove", {}, LogicalType::JSON(), JsonRemoveFunction,
                     JSONModifyFunctionData::Bind, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature()
    .AddParameter("json", LogicalType::JSON())
    .AddParameter("path", LogicalType::VARCHAR);
  // throws for invalid JSON paths
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

}  // namespace duckdb

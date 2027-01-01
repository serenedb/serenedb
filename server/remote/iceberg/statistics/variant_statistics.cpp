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

#include "server/remote/iceberg/statistics/variant_statistics.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/constant.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Path / type extraction
//===--------------------------------------------------------------------===//

//! Extract the variant field names from a stats path. The path inside the
//! variant alternates "typed_value" / <field name>, e.g. {v, typed_value,
//! person, typed_value, age, typed_value} starting at variant_field_start ->
//! {"person", "age"}. An empty result denotes the root.
static std::vector<std::string> ExtractVariantFieldNames(
  std::span<const std::string> path, idx_t variant_field_start) {
  std::vector<std::string> field_names;
  if (variant_field_start < path.size()) {
    field_names.reserve((path.size() - variant_field_start) / 2);
  }
  for (idx_t i = variant_field_start; i + 1 < path.size(); i += 2) {
    if (path[i] != "typed_value") {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Expected typed_value at position ", i,
                " in variant stats path ", absl::StrJoin(path, ".")));
    }
    field_names.push_back(path[i + 1]);
  }
  return field_names;
}

static void AppendJsonPathSegment(std::string& path, std::string_view name) {
  path += "['";
  for (const char c : name) {
    switch (c) {
      case '\'':
      case '\\':
        path += '\\';
        path += c;
        break;
      case '\b':
        path += "\\b";
        break;
      case '\f':
        path += "\\f";
        break;
      case '\n':
        path += "\\n";
        break;
      case '\r':
        path += "\\r";
        break;
      case '\t':
        path += "\\t";
        break;
      default:
        if (absl::ascii_iscntrl(c) && c != 0x7F) {
          absl::StrAppend(&path, "\\u",
                          absl::Hex(static_cast<uint8_t>(c), absl::kZeroPad4));
        } else {
          path += c;
        }
        break;
    }
  }
  path += "']";
}

//! Walk the variant shredding type to resolve the leaf type of a shredded
//! field. The shredding type nests a "typed_value" field at every layer; struct
//! fields recurse by name and lists by "element". Appends the segments of the
//! normalized Iceberg JSON path, {"person","age"} -> "['person']['age']": per
//! spec the path of a list's elements is that of the list.
static LogicalType ExtractVariantType(const LogicalType& variant_type,
                                      std::span<const std::string> field_names,
                                      std::string& json_path,
                                      idx_t field_idx = 0) {
  if (variant_type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Expected variant shredding type to be a struct, found ",
              variant_type.ToString()));
  }
  for (auto& entry : StructType::GetChildTypes(variant_type)) {
    if (entry.first != "typed_value") {
      continue;
    }
    if (field_idx >= field_names.size()) {
      // reached the final type - this is the leaf
      return entry.second;
    }
    auto& field_name = field_names[field_idx];
    if (entry.second.id() == LogicalTypeId::LIST) {
      if (field_name != "element") {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Found a list while resolving variant field ",
                  absl::StrJoin(field_names, "."), " - expected \"element\""));
      }
      return ExtractVariantType(ListType::GetChildType(entry.second),
                                field_names, json_path, field_idx + 1);
    }
    if (entry.second.id() != LogicalTypeId::STRUCT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Expected struct while resolving variant field ",
                              absl::StrJoin(field_names, "."), ", found ",
                              entry.second.ToString()));
    }
    for (auto& typed_child : StructType::GetChildTypes(entry.second)) {
      if (typed_child.first == field_name) {
        AppendJsonPathSegment(json_path, field_name);
        return ExtractVariantType(typed_child.second, field_names, json_path,
                                  field_idx + 1);
      }
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Could not find variant field ", absl::StrJoin(field_names, "."),
              " in shredding type ", variant_type.ToString()));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("Could not find typed_value in variant shredding type ",
            variant_type.ToString()));
}

//===--------------------------------------------------------------------===//
// Bounds serialization
//===--------------------------------------------------------------------===//

//! Serialize a bounds object (a struct keyed by JSON path) to the
//! parquet-variant encoding by casting it to VARIANT and calling
//! variant_to_parquet_variant, then concatenating the metadata and value blobs.
static std::optional<std::string> SerializeBoundsVariant(
  ClientContext& context, const Value& bounds_struct) {
  auto variant_value = bounds_struct.DefaultTryCastAs(LogicalType::VARIANT());
  if (!variant_value) {
    return std::nullopt;
  }

  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(
    std::make_unique<BoundConstantExpression>(std::move(*variant_value)));

  const auto expr = BindBuiltinScalarExpression(
    context, "variant_to_parquet_variant", std::move(children));
  Value result;
  if (!ExpressionExecutor::TryEvaluateFoldable(context, *expr, result) ||
      result.IsNull()) {
    return std::nullopt;
  }

  // parquet variant is STRUCT(metadata BLOB, value BLOB)
  auto& result_children = StructValue::GetChildren(result);
  if (result_children.size() < 2 || result_children[0].IsNull() ||
      result_children[1].IsNull()) {
    return std::nullopt;
  }
  // return metadata + value
  return absl::StrCat(StringValue::Get(result_children[0]),
                      StringValue::Get(result_children[1]));
}

//===--------------------------------------------------------------------===//
// IcebergVariantBounds
//===--------------------------------------------------------------------===//

void IcebergVariantBounds::AddStatsEntry(std::span<const std::string> full_path,
                                         idx_t variant_field_start,
                                         std::span<const Value> col_stats) {
  D_ASSERT(variant_field_start < full_path.size());
  auto& leaf = full_path.back();

  // the "metadata" leaf carries the variant shredding type
  if (full_path.size() == variant_field_start + 1 && leaf == "metadata") {
    for (auto& stat : col_stats) {
      auto& stat_children = StructValue::GetChildren(stat);
      if (StringValue::Get(stat_children[0]) == "variant_type") {
        variant_type_str = StringValue::Get(stat_children[1]);
      }
    }
    return;
  }

  //! Even-length suffixes identify wrapper groups named after object fields or
  //! list elements.
  if ((full_path.size() - variant_field_start) % 2 == 0) {
    return;
  }

  // check leafs have values. That means path is not fully shredded
  if (leaf == "value") {
    std::optional<idx_t> null_count, num_values;
    for (auto& child : col_stats) {
      auto& child_children = StructValue::GetChildren(child);
      if (StringValue::Get(child_children[0]) == "null_count") {
        null_count =
          StringUtil::ToUnsigned(StringValue::Get(child_children[1]));
      }
      if (StringValue::Get(child_children[0]) == "num_values") {
        num_values =
          StringUtil::ToUnsigned(StringValue::Get(child_children[1]));
      }
    }
    if (!num_values || !null_count || *num_values != *null_count) {
      // be conservative: missing counts OR any non-null -> treat as partial
      partial_paths.push_back(
        ExtractVariantFieldNames(full_path, variant_field_start));
    }
  }
  //! Typed entries carry either container counts or primitive bounds.
  if (leaf != "typed_value") {
    return;
  }

  FieldBound bound;
  bound.field_names = ExtractVariantFieldNames(full_path, variant_field_start);
  std::optional<idx_t> null_count;
  std::optional<idx_t> num_values;
  bool is_leaf = false;
  bool has_nan = false;
  for (auto& stat : col_stats) {
    auto& stat_children = StructValue::GetChildren(stat);
    auto& name = StringValue::Get(stat_children[0]);
    if (name == "min") {
      bound.min_value = StringValue::Get(stat_children[1]);
    } else if (name == "max") {
      bound.max_value = StringValue::Get(stat_children[1]);
    } else if (name == "null_count") {
      null_count = StringUtil::ToUnsigned(StringValue::Get(stat_children[1]));
    } else if (name == "num_values") {
      num_values = StringUtil::ToUnsigned(StringValue::Get(stat_children[1]));
    } else if (name == "column_size_bytes") {
      is_leaf = true;
    } else if (name == "has_nan") {
      has_nan = StringValue::Get(stat_children[1]) == "true";
    }
  }
  //! Containers have no physical column size, and their counts exclude absent
  //! parents.
  if (!is_leaf && num_values && null_count && *null_count == 0) {
    non_null_containers.insert(bound.field_names);
  }
  if (bound.min_value && !has_nan) {
    fields.push_back(std::move(bound));
  }
}

bool IcebergVariantBounds::Finalize(ClientContext& context,
                                    std::optional<std::string>& lower_blob,
                                    std::optional<std::string>& upper_blob) {
  if (!HasBounds()) {
    return false;
  }

  LogicalType shredding_type;
  try {
    shredding_type =
      Binder::CreateBinder(context)->GetNamedType(*variant_type_str);
  } catch (const irs::SqlError&) {
    return false;
  }

  child_list_t<Value> lower_children;
  child_list_t<Value> upper_children;
  for (auto& field : fields) {
    bool drop_field = false;
    for (auto& partial_path : partial_paths) {
      //! A present typed container can have unshredded object fields without
      //! invalidating its children.
      if (non_null_containers.contains(partial_path) ||
          partial_path.size() > field.field_names.size()) {
        continue;
      }
      bool is_prefix = true;
      for (idx_t i = 0; i < partial_path.size(); i++) {
        if (partial_path[i] != field.field_names[i]) {
          is_prefix = false;
          break;
        }
      }
      if (is_prefix) {
        drop_field = true;
        break;
      }
    }
    if (drop_field) {
      // field was not fully shredded, so we do not include it in our stats.
      continue;
    }
    LogicalType leaf_type;
    std::string json_path = "$";
    try {
      leaf_type =
        ExtractVariantType(shredding_type, field.field_names, json_path);
    } catch (const irs::SqlError&) {
      // could not resolve this field in the first pass - skip it
      continue;
    }
    if (field.min_value) {
      auto typed = Value(*field.min_value).DefaultTryCastAs(leaf_type);
      if (typed) {
        lower_children.emplace_back(json_path, std::move(*typed));
      }
    }
    if (field.max_value) {
      auto typed = Value(*field.max_value).DefaultTryCastAs(leaf_type);
      if (typed) {
        upper_children.emplace_back(json_path, std::move(*typed));
      }
    }
  }

  if (lower_children.empty() && upper_children.empty()) {
    return false;
  }
  if (!lower_children.empty()) {
    lower_blob =
      SerializeBoundsVariant(context, Value::STRUCT(std::move(lower_children)));
  }
  if (!upper_children.empty()) {
    upper_blob =
      SerializeBoundsVariant(context, Value::STRUCT(std::move(upper_children)));
  }
  return lower_blob || upper_blob;
}

//===--------------------------------------------------------------------===//
// Bounds deserialization
//===--------------------------------------------------------------------===//

bool IcebergVariantBoundsReader::Deserialize(ClientContext& context,
                                             const string_t& blob,
                                             Value& result) {
  if (blob.GetSize() == 0) {
    return false;
  }

  // The parquet extension owns the canonical variant binary decoder; the
  // iceberg extension does not link against it, so we decode through the
  // registered 'variant_bytes_to_variant' scalar function (the inverse of
  // 'variant_to_parquet_variant' that IcebergVariantBounds::Finalize uses to
  // serialize the bounds).
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value::BLOB_RAW(blob.AsView())));

  const auto expr = BindBuiltinScalarExpression(
    context, "variant_bytes_to_variant", std::move(children));
  Value variant_value;
  if (!ExpressionExecutor::TryEvaluateFoldable(context, *expr, variant_value) ||
      variant_value.IsNull()) {
    return false;
  }
  result = std::move(variant_value);
  return true;
}

//! Reverse of AppendJsonPathSegment: "$['person']['address']['zip']" ->
//! {"person","address","zip"}, "$" -> {}.
static std::vector<std::string> ParseJsonPathSegments(std::string_view path) {
  std::vector<std::string> segments;
  absl::ConsumePrefix(&path, "$");
  while (absl::ConsumePrefix(&path, "['")) {
    auto& segment = segments.emplace_back();
    while (!path.empty() && path[0] != '\'') {
      if (!absl::ConsumePrefix(&path, "\\")) {
        segment += path[0];
        path.remove_prefix(1);
        continue;
      }
      if (path.empty()) {
        break;
      }
      const char escaped = path[0];
      path.remove_prefix(1);
      switch (escaped) {
        case 'b':
          segment += '\b';
          break;
        case 'f':
          segment += '\f';
          break;
        case 'n':
          segment += '\n';
          break;
        case 'r':
          segment += '\r';
          break;
        case 't':
          segment += '\t';
          break;
        case 'u': {
          std::string bytes;
          if (path.size() >= 4 &&
              absl::HexStringToBytes(path.substr(0, 4), &bytes)) {
            segment += bytes[1];
            path.remove_prefix(4);
          }
          break;
        }
        default:
          segment += escaped;
          break;
      }
    }
    if (!absl::ConsumePrefix(&path, "']")) {
      segments.pop_back();
      break;
    }
  }
  return segments;
}

namespace {

//! A node in the reconstructed bounds object: either a leaf scalar bound, or a
//! nested object whose children are kept in insertion order so the resulting
//! struct is deterministic.
struct BoundNode {
  bool is_leaf = false;
  Value leaf;
  std::vector<std::pair<std::string, std::unique_ptr<BoundNode>>> children;

  BoundNode& Child(const std::string& key) {
    for (auto& entry : children) {
      if (entry.first == key) {
        return *entry.second;
      }
    }
    children.emplace_back(key, std::make_unique<BoundNode>());
    return *children.back().second;
  }

  const BoundNode* TryGet(const std::vector<std::string>& path) const {
    const auto* node = this;
    for (const auto& key : path) {
      const auto it = absl::c_find_if(
        node->children, [&](const auto& entry) { return entry.first == key; });
      if (it == node->children.end()) {
        return nullptr;
      }
      node = it->second.get();
    }
    return node;
  }
};

void InsertPath(BoundNode& root, std::span<const std::string> segments,
                const Value& value) {
  BoundNode* node = &root;
  for (auto& segment : segments) {
    node = &node->Child(segment);
  }
  node->is_leaf = true;
  node->leaf = value;
}

Value NodeToValue(const BoundNode& node) {
  if (node.is_leaf || node.children.empty()) {
    return node.leaf;
  }
  child_list_t<Value> struct_children;
  struct_children.reserve(node.children.size());
  for (auto& entry : node.children) {
    struct_children.emplace_back(entry.first, NodeToValue(*entry.second));
  }
  return Value::STRUCT(std::move(struct_children));
}

}  // namespace

bool IcebergVariantBoundsReader::RekeyBoundsVariant(
  const Value& bounds_variant, const std::vector<std::string>& path,
  Value& result) {
  if (bounds_variant.IsNull() ||
      bounds_variant.type().id() != LogicalTypeId::VARIANT) {
    return false;
  }

  Value struct_value;
  try {
    // Convert the VARIANT into a regular nested Value: objects become STRUCTs
    // keyed by the variant's object keys (the flat JSON paths
    // "$['person']['address']['zip']", ...), with the leaf bounds as typed
    // scalars.
    Vector tmp(bounds_variant, count_t(1));
    RecursiveUnifiedVectorFormat format;
    Vector::RecursiveToUnifiedFormat(tmp, format);
    UnifiedVariantVectorData variant_data(format);
    struct_value = VariantUtils::ConvertVariantToValue(variant_data, 0, 0);
  } catch (const irs::SqlError&) {
    return false;
  }

  if (struct_value.IsNull() ||
      struct_value.type().id() != LogicalTypeId::STRUCT) {
    return false;
  }

  // The bounds object is flat: each key is a full JSON path. Rebuild the nested
  // structure those paths describe (e.g. "$['person']['address']['zip']" ->
  // {person: {address: {zip: <bound>}}}) so a nested filter access like
  // "variant_col.person.address.zip" resolves against it. A flat dotted key
  // would leave the access NULL.
  auto& child_types = StructType::GetChildTypes(struct_value.type());
  auto& child_values = StructValue::GetChildren(struct_value);
  BoundNode root;
  for (idx_t i = 0; i < child_types.size(); i++) {
    InsertPath(root,
               ParseJsonPathSegments(child_types[i].first.GetIdentifierName()),
               child_values[i]);
  }
  const auto* node = root.TryGet(path);
  if (root.children.empty() || !node) {
    return false;
  }

  Value nested_struct = NodeToValue(*node);
  auto variant_result = nested_struct.DefaultTryCastAs(LogicalType::VARIANT());
  if (!variant_result) {
    return false;
  }
  result = std::move(*variant_result);
  return true;
}

}  // namespace duckdb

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

#include "server/function/scalar/json/structure.hpp"

#include <magic_enum/magic_enum.hpp>
#include <ranges>

#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/formats/json/reader_options.hpp"
#include "server/function/scalar/json/executors.hpp"

namespace duckdb {

static bool IsNumeric(LogicalTypeId type) {
  return type == LogicalTypeId::DOUBLE || type == LogicalTypeId::UBIGINT ||
         type == LogicalTypeId::BIGINT || type == LogicalTypeId::HUGEINT;
}

static LogicalTypeId MaxNumericType(const LogicalTypeId& a,
                                    const LogicalTypeId& b) {
  D_ASSERT(a != b);
  if (a == LogicalTypeId::DOUBLE || b == LogicalTypeId::DOUBLE) {
    return LogicalTypeId::DOUBLE;
  }
  if (a == LogicalTypeId::HUGEINT || b == LogicalTypeId::HUGEINT) {
    return LogicalTypeId::HUGEINT;
  }
  // One is BIGINT and the other is UBIGINT - need HUGEINT to represent both
  // ranges
  if ((a == LogicalTypeId::BIGINT && b == LogicalTypeId::UBIGINT) ||
      (a == LogicalTypeId::UBIGINT && b == LogicalTypeId::BIGINT)) {
    return LogicalTypeId::HUGEINT;
  }
  return LogicalTypeId::BIGINT;
}

JSONStructureNode::JSONStructureNode(const std::string_view key)
  : key(std::make_unique<std::string>(key)) {}

static void DetachChildren(JSONStructureNode& node,
                           irs::TrackedVector<JSONStructureNode>& pending) {
  for (auto& description : node.descriptions) {
    pending.append_range(std::views::as_rvalue(description.children));
    description.children.clear();
  }
}

JSONStructureNode::~JSONStructureNode() {
  bool leaf = true;
  for (auto& description : descriptions) {
    leaf = leaf && description.children.empty();
  }
  if (leaf) {
    return;
  }
  irs::TrackedVector<JSONStructureNode> pending;
  DetachChildren(*this, pending);
  while (!pending.empty()) {
    auto node = std::move(pending.back());
    pending.pop_back();
    DetachChildren(node, pending);
  }
}

JSONStructureDescription& JSONStructureNode::AddDescription(
  const LogicalTypeId type) {
  if (descriptions.empty()) {
    // Empty, just put this type in there
    descriptions.emplace_back(type);
    return descriptions.back();
  }

  if (descriptions.size() == 1 &&
      descriptions[0].type == LogicalTypeId::SQLNULL) {
    // Only a NULL in there, override
    descriptions[0].type = type;
    return descriptions[0];
  }

  if (type == LogicalTypeId::SQLNULL) {
    // 'descriptions' is non-empty, so let's not add NULL
    return descriptions.back();
  }

  // Check if type is already in there or if we can merge numerics
  const auto is_numeric = IsNumeric(type);
  for (auto& description : descriptions) {
    if (type == description.type) {
      return description;
    }
    if (is_numeric && IsNumeric(description.type)) {
      description.type = MaxNumericType(type, description.type);
      return description;
    }
  }
  // Type was not there, create a new description
  descriptions.emplace_back(type);
  return descriptions.back();
}

optional_ptr<const JSONStructureDescription> JSONStructureNode::Only(
  const LogicalTypeId type) const {
  return descriptions.size() == 1 && descriptions.front().type == type
           ? optional_ptr(descriptions.front())
           : nullptr;
}

optional_ptr<const JSONStructureNode> JSONStructureNode::Member(
  const std::string_view name) const {
  const auto object = Only(LogicalTypeId::STRUCT);
  if (!object) {
    return nullptr;
  }
  const auto found = object->key_map.find(name);
  return found == object->key_map.end()
           ? nullptr
           : optional_ptr(object->children[found->second]);
}

optional_ptr<const JSONStructureNode> JSONStructureNode::Element() const {
  const auto list = Only(LogicalTypeId::LIST);
  return list ? optional_ptr(list->children.front()) : nullptr;
}

JSONStructureNode JSONStructureNode::AnyMember() const {
  JSONStructureNode merged;
  if (const auto object = Only(LogicalTypeId::STRUCT)) {
    for (const auto& child : object->children) {
      JSONStructure::MergeNodes(merged, child);
    }
  }
  return merged;
}

uint32_t JSONStructureNode::FittingFormats() const {
  const auto text = Only(LogicalTypeId::VARCHAR);
  return text ? text->fitting_formats : JSONStructureDescription::EVERY_FORMAT;
}

JSONStructureNode& JSONStructureDescription::GetOrCreateChild() {
  D_ASSERT(type == LogicalTypeId::LIST);
  if (children.empty()) {
    children.emplace_back();
  }
  D_ASSERT(children.size() == 1);
  return children.back();
}

idx_t JSONStructureDescription::FindOrAddChild(const std::string_view key,
                                               const JSONKeyImage& image,
                                               const idx_t hint) {
  static constexpr idx_t SKIPPED_KEYS = 3;
  for (auto child = hint + 1; child <= hint + SKIPPED_KEYS; child++) {
    if (HasKey(child, key, image)) {
      return child;
    }
  }
  return key_map
    .lazy_emplace(key,
                  [&](const auto& construct) {
                    children.emplace_back(key);
                    key_images.push_back(image);
                    construct(*children.back().key, children.size() - 1);
                  })
    ->second;
}

static void ExtractStructure(const JSONNode& val, JSONStructureNode& node);

static void ExtractStructureArray(const JSONNode& arr,
                                  JSONStructureNode& node) {
  D_ASSERT(arr.type == JSONValueType::ARRAY);
  auto& description = node.GetOrCreateDescription(LogicalTypeId::LIST);
  auto& child = description.GetOrCreateChild();

  for (auto& val : arr.Elements()) {
    ExtractStructure(val, child);
  }
}

static void ExtractStructureObject(const JSONNode& obj,
                                   JSONStructureNode& node) {
  D_ASSERT(obj.type == JSONValueType::OBJECT);
  auto& description = node.GetOrCreateDescription(LogicalTypeId::STRUCT);
  idx_t next = 0;
  for (auto& key : obj.Keys()) {
    D_ASSERT(key.type == JSONValueType::STRING);
    const auto child = description.GetOrCreateChildIndex(key.GetString(), next);
    next = child + 1;
    ExtractStructure(*(&key + 1), description.children[child]);
  }
}

static void ExtractStructureVal(const JSONNode& val, JSONStructureNode& node) {
  D_ASSERT(!val.IsContainer());
  node.GetOrCreateDescription(JSONCommon::ValTypeToLogicalTypeId(val));
}

static void ExtractStructure(const JSONNode& val, JSONStructureNode& node) {
  StackDepth::Check();
  node.count++;
  if (val.type == JSONValueType::JSON_NULL) {
    node.null_count++;
  }

  switch (val.type) {
    case JSONValueType::ARRAY:
      return ExtractStructureArray(val, node);
    case JSONValueType::OBJECT:
      return ExtractStructureObject(val, node);
    default:
      return ExtractStructureVal(val, node);
  }
}

static void WriteStructure(const JSONStructureNode& node,
                           JSONStringWriter& writer) {
  StackDepth::Check();
  if (node.descriptions.empty()) {
    writer.String(JSONCommon::TYPE_STRING_NULL);
    return;
  }
  if (node.descriptions.size() !=
      1) {  // Inconsistent types, so we resort to JSON
    writer.String(LogicalType::JSON_TYPE_NAME);
    return;
  }
  auto& desc = node.descriptions[0];
  D_ASSERT(desc.type != LogicalTypeId::INVALID);
  switch (desc.type) {
    case LogicalTypeId::LIST:
      D_ASSERT(desc.children.size() == 1);
      writer.StartArray();
      WriteStructure(desc.children[0], writer);
      writer.EndArray();
      return;
    case LogicalTypeId::STRUCT:
      if (desc.children.empty()) {
        // Empty struct - let's do JSON instead
        writer.String(LogicalType::JSON_TYPE_NAME);
        return;
      }
      writer.StartObject();
      for (auto& child : desc.children) {
        D_ASSERT(child.key);
        writer.Key(*child.key);
        WriteStructure(child, writer);
      }
      writer.EndObject();
      return;
    default:
      writer.String(magic_enum::enum_name(desc.type));
      return;
  }
}

static std::optional<string_t> JSONStructureFunction(
  const JSONNode* val, JSONFunctionLocalState& lstate, Vector& result) {
  auto& writer = lstate.writer;
  JSONStructureNode structure;
  ExtractStructure(*val, structure);
  return JSONCommon::WriteTo(result, 0, writer,
                             [&] { WriteStructure(structure, writer); });
}

static void StructureFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  JSONExecutors::UnaryExecute<string_t>(args, state, result,
                                        JSONStructureFunction);
}

static void GetStructureFunctionInternal(ScalarFunctionSet& set,
                                         const LogicalType& input_type) {
  ScalarFunction fun({}, LogicalType::JSON(), StructureFunction, nullptr,
                     nullptr, JSONFunctionLocalState::Init);
  fun.GetSignature().AddParameter("json", input_type);
  set.AddFunction(fun);
}

ScalarFunctionSet JSONFunctions::GetStructureFunction() {
  ScalarFunctionSet set("json_structure");
  GetStructureFunctionInternal(set, LogicalType::VARCHAR);
  set.SetFallible();
  GetStructureFunctionInternal(set, LogicalType::JSON());
  return set;
}

static LogicalType StructureToTypeArray(
  ClientContext& context, const JSONStructureNode& node, const idx_t max_depth,
  const double field_appearance_threshold, const idx_t map_inference_threshold,
  const idx_t depth, const LogicalType& null_type) {
  D_ASSERT(node.descriptions.size() == 1 &&
           node.descriptions[0].type == LogicalTypeId::LIST);
  const auto& desc = node.descriptions[0];
  D_ASSERT(desc.children.size() == 1);

  return LogicalType::LIST(JSONStructure::StructureToType(
    context, desc.children[0], max_depth, field_appearance_threshold,
    map_inference_threshold, depth + 1, null_type));
}

static void MergeNodeArray(JSONStructureNode& merged,
                           const JSONStructureDescription& child_desc,
                           bool ignores_case) {
  D_ASSERT(child_desc.type == LogicalTypeId::LIST);
  auto& merged_desc = merged.GetOrCreateDescription(LogicalTypeId::LIST);
  auto& merged_child = merged_desc.GetOrCreateChild();
  for (auto& list_child : child_desc.children) {
    JSONStructure::MergeNodes(merged_child, list_child, ignores_case);
  }
}

static std::vector<Identifier> KeysOf(const JSONStructureDescription& object) {
  std::vector<Identifier> keys;
  keys.reserve(object.children.size());
  for (const auto& child : object.children) {
    keys.emplace_back(*child.key);
  }
  return keys;
}

static void MergeNodeObject(JSONStructureNode& merged,
                            const JSONStructureDescription& child_desc,
                            bool ignores_case) {
  D_ASSERT(child_desc.type == LogicalTypeId::STRUCT);
  auto& merged_desc = merged.GetOrCreateDescription(LogicalTypeId::STRUCT);
  std::vector<Identifier> spelled;
  if (ignores_case) {
    spelled = SpellLike(KeysOf(merged_desc), KeysOf(child_desc));
  }
  for (idx_t i = 0; i < child_desc.children.size(); i++) {
    const auto& struct_child = child_desc.children[i];
    const auto& key =
      spelled.empty() ? *struct_child.key : spelled[i].GetIdentifierName();
    auto& merged_child =
      merged_desc.children[merged_desc.GetOrCreateChildIndex(key, i)];
    JSONStructure::MergeNodes(merged_child, struct_child, ignores_case);
  }
}

static void MergeNodeVal(JSONStructureNode& merged,
                         const JSONStructureDescription& child_desc) {
  D_ASSERT(child_desc.type != LogicalTypeId::LIST &&
           child_desc.type != LogicalTypeId::STRUCT);
  auto& merged_desc = merged.GetOrCreateDescription(child_desc.type);
  if (child_desc.text_type == LogicalTypeId::INVALID ||
      merged.descriptions.size() != 1) {
    return;
  }
  // Sticky offset state across parallel auto-detect tasks
  auto& offset = merged_desc.timestamp_offset_state;
  offset = offset | child_desc.timestamp_offset_state;
  const bool same_type = merged_desc.text_type == LogicalTypeId::INVALID ||
                         merged_desc.text_type == child_desc.text_type;
  merged_desc.text_type = same_type && offset != TimestampOffsetState::MIXED
                            ? child_desc.text_type
                            : LogicalTypeId::VARCHAR;
  merged_desc.fitting_formats &= child_desc.fitting_formats;
}

void JSONStructure::MergeNodes(JSONStructureNode& merged,
                               const JSONStructureNode& node,
                               bool ignores_case) {
  StackDepth::Check();
  merged.count += node.count;
  merged.null_count += node.null_count;
  for (const auto& child_desc : node.descriptions) {
    switch (child_desc.type) {
      case LogicalTypeId::LIST:
        MergeNodeArray(merged, child_desc, ignores_case);
        break;
      case LogicalTypeId::STRUCT:
        MergeNodeObject(merged, child_desc, ignores_case);
        break;
      default:
        MergeNodeVal(merged, child_desc);
        break;
    }
  }
}

static void AddDateLeaves(const JSONStructureNode& node,
                          const DateFormatMap& formats,
                          std::shared_ptr<DateFormatMap>& sorted) {
  StackDepth::Check();
  if (node.descriptions.size() != 1) {
    return;
  }
  const auto& desc = node.descriptions.front();
  if (desc.fitting_formats != desc.EVERY_FORMAT) {
    if (!sorted) {
      sorted = std::make_shared<DateFormatMap>(formats);
    }
    sorted->AddLeaf(desc.text_type, desc.fitting_formats);
  }
  for (const auto& child : desc.children) {
    AddDateLeaves(child, formats, sorted);
  }
}

void JSONStructure::PreferFittingFormats(
  std::shared_ptr<const JSONStructureNode> node,
  std::shared_ptr<const DateFormatMap>& formats) {
  std::shared_ptr<DateFormatMap> sorted;
  AddDateLeaves(*node, *formats, sorted);
  if (sorted) {
    sorted->PreferFittingFormats();
    sorted->sampled = std::move(node);
    formats = std::move(sorted);
  }
}

static double CalculateTypeSimilarity(const LogicalType& merged,
                                      const LogicalType& type, idx_t max_depth,
                                      idx_t depth);

static double CalculateMapAndStructSimilarity(const LogicalType& map_type,
                                              const LogicalType& struct_type,
                                              const bool swapped,
                                              const idx_t max_depth,
                                              const idx_t depth) {
  const auto& map_value_type = MapType::ValueType(map_type);
  const auto& struct_child_types = StructType::GetChildTypes(struct_type);
  double total_similarity = 0;
  for (const auto& struct_child_type : struct_child_types) {
    const auto similarity =
      swapped
        ? CalculateTypeSimilarity(struct_child_type.second, map_value_type,
                                  max_depth, depth + 1)
        : CalculateTypeSimilarity(map_value_type, struct_child_type.second,
                                  max_depth, depth + 1);
    if (similarity < 0) {
      return similarity;
    }
    total_similarity += similarity;
  }
  return total_similarity / static_cast<double>(struct_child_types.size());
}

static double CalculateTypeSimilarity(const LogicalType& merged,
                                      const LogicalType& type,
                                      const idx_t max_depth,
                                      const idx_t depth) {
  StackDepth::Check();
  if (depth >= max_depth || merged.id() == LogicalTypeId::SQLNULL ||
      type.id() == LogicalTypeId::SQLNULL) {
    return 1;
  }
  if (merged.IsJSONType()) {
    // Incompatible types
    return -1;
  }
  if (type.IsJSONType() || merged == type) {
    return 1;
  }

  switch (merged.id()) {
    case LogicalTypeId::STRUCT: {
      if (type.id() == LogicalTypeId::MAP) {
        // This can happen for empty structs/maps ("{}"), or in rare cases where
        // an inconsistent struct becomes consistent when merged, but does not
        // have enough children to be considered a map.
        return CalculateMapAndStructSimilarity(type, merged, true, max_depth,
                                               depth);
      } else if (type.id() != LogicalTypeId::STRUCT) {
        return -1;
      }

      // Only structs can be merged into a struct
      D_ASSERT(type.id() == LogicalTypeId::STRUCT);
      const auto& merged_child_types = StructType::GetChildTypes(merged);
      const auto& type_child_types = StructType::GetChildTypes(type);

      irs::containers::FlatHashMap<std::string_view, const LogicalType*>
        merged_child_types_map;
      merged_child_types_map.reserve(merged_child_types.size());
      for (const auto& merged_child : merged_child_types) {
        merged_child_types_map.emplace(merged_child.first,
                                       &merged_child.second);
      }

      double total_similarity = 0;
      for (const auto& type_child_type : type_child_types) {
        const auto it = merged_child_types_map.find(type_child_type.first);
        if (it == merged_child_types_map.end()) {
          return -1;
        }
        const auto similarity = CalculateTypeSimilarity(
          *it->second, type_child_type.second, max_depth, depth + 1);
        if (similarity < 0) {
          return similarity;
        }
        total_similarity += similarity;
      }
      return total_similarity / static_cast<double>(merged_child_types.size());
    }
    case LogicalTypeId::MAP: {
      if (type.id() == LogicalTypeId::MAP) {
        return CalculateTypeSimilarity(MapType::ValueType(merged),
                                       MapType::ValueType(type), max_depth,
                                       depth + 1);
      }

      // Only maps and structs can be merged into a map
      if (type.id() != LogicalTypeId::STRUCT) {
        return -1;
      }
      return CalculateMapAndStructSimilarity(merged, type, false, max_depth,
                                             depth);
    }
    case LogicalTypeId::LIST: {
      // Only lists can be merged into a list
      if (type.id() != LogicalTypeId::LIST) {
        return -1;
      }
      D_ASSERT(type.id() == LogicalTypeId::LIST);
      const auto& merged_child_type = ListType::GetChildType(merged);
      const auto& type_child_type = ListType::GetChildType(type);
      return CalculateTypeSimilarity(merged_child_type, type_child_type,
                                     max_depth, depth + 1);
    }
    default:
      // This is only reachable if type has been inferred using candidate_types,
      // but candidate_types were not consistent among all map values
      return 1;
  }
}

static bool IsStructureInconsistent(const JSONStructureDescription& desc,
                                    const idx_t sample_count,
                                    const idx_t null_count,
                                    const double field_appearance_threshold) {
  D_ASSERT(sample_count > null_count);
  double total_child_counts = 0;
  for (const auto& child : desc.children) {
    total_child_counts += static_cast<double>(child.count) /
                          static_cast<double>(sample_count - null_count);
  }
  const auto avg_occurrence =
    total_child_counts / static_cast<double>(desc.children.size());
  return avg_occurrence < field_appearance_threshold;
}

static LogicalType GetMergedType(
  ClientContext& context, const JSONStructureNode& node, const idx_t max_depth,
  const double field_appearance_threshold, const idx_t map_inference_threshold,
  const idx_t depth, const LogicalType& null_type) {
  return JSONStructure::StructureToType(
    context, node.AnyMember(), max_depth, field_appearance_threshold,
    map_inference_threshold, depth + 1, null_type);
}

static LogicalType StructureToTypeObject(
  ClientContext& context, const JSONStructureNode& node, const idx_t max_depth,
  const double field_appearance_threshold, const idx_t map_inference_threshold,
  const idx_t depth, const LogicalType& null_type) {
  D_ASSERT(node.descriptions.size() == 1 &&
           node.descriptions[0].type == LogicalTypeId::STRUCT);
  auto& desc = node.descriptions[0];

  if (desc.children.empty()) {
    if (map_inference_threshold != DConstants::INVALID_INDEX) {
      return LogicalType::MAP(LogicalType::VARCHAR, LogicalType::JSON());
    } else {
      return LogicalType::JSON();
    }
  }

  // An empty key can't be a STRUCT member name, so such objects can only be a
  // MAP or JSON
  bool has_empty_key = false;
  for (auto& child : desc.children) {
    D_ASSERT(child.key);
    has_empty_key = has_empty_key || child.key->empty();
  }
  if (has_empty_key && map_inference_threshold == DConstants::INVALID_INDEX) {
    return LogicalType::JSON();
  }

  // If it's an inconsistent object we also just do MAP with the best-possible,
  // recursively-merged value type
  if (has_empty_key ||
      (map_inference_threshold != DConstants::INVALID_INDEX &&
       IsStructureInconsistent(desc, node.count, node.null_count,
                               field_appearance_threshold))) {
    return LogicalType::MAP(
      LogicalType::VARCHAR,
      GetMergedType(context, node, max_depth, field_appearance_threshold,
                    map_inference_threshold, depth + 1, null_type));
  }

  // We have a consistent object
  child_list_t<LogicalType> child_types;
  child_types.reserve(desc.children.size());
  for (auto& child : desc.children) {
    D_ASSERT(child.key);
    child_types.emplace_back(
      *child.key, JSONStructure::StructureToType(
                    context, child, max_depth, field_appearance_threshold,
                    map_inference_threshold, depth + 1, null_type));
  }

  // If we have many children and all children have similar-enough types we
  // infer map
  if (desc.children.size() >= map_inference_threshold) {
    LogicalType map_value_type =
      GetMergedType(context, node, max_depth, field_appearance_threshold,
                    map_inference_threshold, depth + 1, LogicalTypeId::SQLNULL);

    double total_similarity = 0;
    for (const auto& child_type : child_types) {
      const auto similarity = CalculateTypeSimilarity(
        map_value_type, child_type.second, max_depth, depth + 1);
      if (similarity < 0) {
        total_similarity = similarity;
        break;
      }
      total_similarity += similarity;
    }
    const auto avg_similarity =
      total_similarity / static_cast<double>(child_types.size());
    if (avg_similarity >= 0.8) {
      if (null_type != LogicalTypeId::SQLNULL) {
        map_value_type =
          GetMergedType(context, node, max_depth, field_appearance_threshold,
                        map_inference_threshold, depth + 1, null_type);
      }
      return LogicalType::MAP(LogicalType::VARCHAR, map_value_type);
    }
  }

  return LogicalType::STRUCT(child_types);
}

static LogicalType StructureToTypeString(const JSONStructureNode& node) {
  D_ASSERT(node.descriptions.size() == 1 &&
           node.descriptions[0].type == LogicalTypeId::VARCHAR);
  const auto text_type = node.descriptions[0].text_type;
  return text_type == LogicalTypeId::INVALID ? LogicalTypeId::VARCHAR
                                             : text_type;
}

LogicalType JSONStructure::StructureToType(
  ClientContext& context, const JSONStructureNode& node, const idx_t max_depth,
  const double field_appearance_threshold, const idx_t map_inference_threshold,
  const idx_t depth, const LogicalType& null_type) {
  StackDepth::Check();
  if (depth >= max_depth) {
    return LogicalType::JSON();
  }
  if (node.descriptions.empty()) {
    return LogicalType::JSON();  // no data observed, fall back to generic JSON
                                 // type
  }
  if (node.descriptions.size() !=
      1) {  // Inconsistent types, so we resort to JSON
    return LogicalType::JSON();
  }
  auto& desc = node.descriptions[0];
  D_ASSERT(desc.type != LogicalTypeId::INVALID);
  switch (desc.type) {
    case LogicalTypeId::LIST:
      return StructureToTypeArray(context, node, max_depth,
                                  field_appearance_threshold,
                                  map_inference_threshold, depth, null_type);
    case LogicalTypeId::STRUCT:
      return StructureToTypeObject(context, node, max_depth,
                                   field_appearance_threshold,
                                   map_inference_threshold, depth, null_type);
    case LogicalTypeId::VARCHAR:
      return StructureToTypeString(node);
    case LogicalTypeId::UBIGINT:
      return LogicalTypeId::HUGEINT;
    case LogicalTypeId::SQLNULL:
      return null_type;
    case LogicalTypeId::GEOMETRY:
      return LogicalType::GEOMETRY();
    default:
      return desc.type;
  }
}

}  // namespace duckdb

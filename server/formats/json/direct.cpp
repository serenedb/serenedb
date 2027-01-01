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

#include "server/formats/json/direct.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <span>

#include "iresearch/types/cast/geo.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/function/scalar/json/scalar.hpp"
#include "server/function/types/json.hpp"

namespace duckdb {

namespace ondemand = simdjson::ondemand;

namespace {

JsonDirectFast DirectFast(JsonDirectKind kind, LogicalTypeId id) {
  if (kind == JsonDirectKind::STRING ||
      (kind == JsonDirectKind::VALUE && id == LogicalTypeId::VARCHAR)) {
    return JsonDirectFast::STRING;
  }
  if (kind == JsonDirectKind::VALUE && id == LogicalTypeId::BIGINT) {
    return JsonDirectFast::BIGINT;
  }
  if (kind == JsonDirectKind::VALUE && id == LogicalTypeId::INTEGER) {
    return JsonDirectFast::INTEGER;
  }
  if (kind == JsonDirectKind::VALUE && id == LogicalTypeId::DOUBLE) {
    return JsonDirectFast::DOUBLE;
  }
  return JsonDirectFast::NONE;
}

void DropReferences(std::span<JsonDirectNode> nodes, idx_t id) {
  StackDepth::Check();
  if (nodes[id].fast == JsonDirectFast::STRING) {
    nodes[id].fast = JsonDirectFast::NONE;
  }
  const auto children = nodes[id].children;
  for (auto child : children) {
    DropReferences(nodes, child);
  }
  if (nodes[id].child != DConstants::INVALID_INDEX) {
    DropReferences(nodes, nodes[id].child);
  }
  if (nodes[id].key != DConstants::INVALID_INDEX) {
    DropReferences(nodes, nodes[id].key);
  }
}

bool BlobText(Vector& vector, std::string_view text, string_t& result) {
  auto blob = StringVector::EmptyString(vector, text.size());
  idx_t bytes = 0;
  if (!TextParse::Blob<TextForm::DuckDB>(text.data(), text.size(),
                                         blob.GetDataWriteable(), bytes)
         .Ok()) {
    return false;
  }
  blob.SetSizeAndFinalize(static_cast<uint32_t>(bytes), text.size());
  result = blob;
  return true;
}

idx_t RowOfElement(const list_entry_t* entries, const ValidityMask& validity,
                   idx_t count, idx_t element) {
  for (idx_t row = 0; row < count; row++) {
    if (validity.RowIsValid(row) &&
        element < entries[row].offset + entries[row].length) {
      return row;
    }
  }
  return 0;
}

void NullMapsWithNullKeys(const list_entry_t* entries, const ValidityMask& keys,
                          idx_t key_count, ValidityMask& maps, idx_t count) {
  if (keys.CheckAllValid(key_count)) {
    return;
  }
  for (idx_t row = 0; row < count; row++) {
    const auto& [offset, length] = entries[row];
    if (maps.RowIsValid(row) && !keys.CheckAllValid(offset + length, offset)) {
      maps.SetInvalid(row);
    }
  }
}

idx_t WrapScalarInto(std::vector<char>& buffer, const char* json, idx_t len) {
  if (buffer.size() < len + 2 + JSONTreeParser::PADDING) {
    buffer.resize(len + 2 + JSONTreeParser::PADDING);
  }
  return WrapJSONScalar(buffer.data(), json, len);
}

JsonDirectKind RecordKind(const LogicalType& type) {
  if (type.IsJSONType()) {
    return JsonDirectKind::RECORD_JSON;
  }
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return JsonDirectKind::RECORD_LIST;
    case LogicalTypeId::STRUCT:
      return JsonDirectKind::RECORD;
    default:
      return type == LogicalType::VARCHAR ? JsonDirectKind::RECORD_TEXT
                                          : JsonDirectKind::RECORD_CAST;
  }
}

void ResetRecord(JsonDirectNodeState& state, idx_t member_count) {
  if (!state.record) {
    state.record = std::make_unique<JsonRecordState>();
  }
  state.record->Reset(member_count);
}

const JSONNode* LastMember(const JSONNode& object, std::string_view name) {
  const JSONNode* member = nullptr;
  for (const auto& key : object.Keys()) {
    if (key.GetString() == name) {
      member = &key + 1;
    }
  }
  return member;
}

void CopyRows(const Vector& source, const SelectionVector& source_rows,
              std::span<const sel_t> rows, Vector& target) {
  idx_t begin = 0;
  while (begin < rows.size()) {
    idx_t end = begin + 1;
    while (end < rows.size() && rows[end] == rows[end - 1] + 1) {
      end++;
    }
    VectorOperations::Copy(source, target, source_rows, end, begin,
                           rows[begin]);
    begin = end;
  }
}

}  // namespace

std::string JsonObjectErrorMessage(JsonObjectError error,
                                   std::string_view object,
                                   std::string_view key) {
  switch (error) {
    case JsonObjectError::UNKNOWN:
      return absl::StrCat("Object ", object, " has unknown key \"", key, "\"");
    case JsonObjectError::DUPLICATE:
      return absl::StrCat("Object ", object, " has duplicate key \"", key,
                          "\"");
    default:
      return absl::StrCat("Object ", object, " does not have key \"", key,
                          "\"");
  }
}

void JsonKeyMap::Add(const std::string& name, idx_t position, idx_t column) {
  keys.emplace(name, column);
  const Folded added{position, column};
  auto& first = folded_keys.try_emplace(name, added).first->second;
  if (position < first.position) {
    first = added;
  }
}

void JsonKeyMap::AddUnread(const std::string& name, idx_t position) {
  if (folded_keys.contains(name)) {
    Add(name, position, DConstants::INVALID_INDEX);
  }
}

void JsonKeyMap::Classify(std::string_view key, JsonKeyHint& hint) const {
  hint.column = DConstants::INVALID_INDEX;
  hint.strength = UNKNOWN;
  auto exact = keys.find(key);
  if (exact != keys.end()) {
    hint.column = exact->second;
    hint.strength = EXACT;
    return;
  }
  auto folded = folded_keys.find(key);
  if (folded != folded_keys.end()) {
    hint.column = folded->second.column;
    hint.strength = FOLDED;
  }
}

optional_ptr<const JsonKeyHint> JsonKeyMap::Learn(
  std::vector<JsonKeyHint>& hints, idx_t position, std::string_view key,
  const JSONKeyImage& image) const {
  if (position == hints.size()) {
    hints.emplace_back();
  }
  auto& hint = hints[position];
  if (memchr(key.data(), '\\', key.size())) {
    return nullptr;
  }
  hint.key.assign(key.data(), key.size());
  hint.image = image;
  Classify(key, hint);
  return hint;
}

const JsonKeyHint& JsonKeyMap::Find(std::string_view key,
                                    JsonKeyHint& hint) const {
  Classify(key, hint);
  return hint;
}

idx_t PlanJsonNode(std::vector<JsonDirectNode>& nodes, const LogicalType& type,
                   optional_ptr<const ColumnIndex> index,
                   const JsonPlanOptions& plan,
                   optional_ptr<const JSONStructureNode> sampled) {
  StackDepth::Check();
  if (type.HasBase() && !type.IsDomain()) {
    return PlanJsonNode(nodes, type.Base(), index, plan, sampled);
  }
  if (index && index->ChildIndexCount() == 0) {
    index = nullptr;
  }
  JsonDirectNode node;
  const auto id = type.id();
  if (JSONTransform::UsesDateFormats(type, plan.date_format_map)) {
    node.kind = JsonDirectKind::STRING;
    if (sampled) {
      node.fitting_formats = sampled->FittingFormats();
    }
  } else if (type.IsJSONType() && !type.IsDomain()) {
    node.kind = JsonDirectKind::JSON;
  } else if ((plan.rendering && id != LogicalTypeId::VARCHAR &&
              !type.IsNested()) ||
             (plan.postgres_blobs && id == LogicalTypeId::BLOB)) {
    node.kind = JsonDirectKind::TEXT;
  } else if (type.IsNamed()) {
    node.kind = JsonDirectKind::NAMED;
    node.child = PlanJsonNode(nodes, type.WithoutName(), nullptr, plan);
    DropReferences(nodes, node.child);
  } else if (JSONTransform::ParsesFromString(type)) {
    node.kind = JsonDirectKind::STRING;
  } else {
    switch (id) {
      case LogicalTypeId::SQLNULL:
        node.kind = JsonDirectKind::NULL_VALUE;
        break;
      case LogicalTypeId::BOOLEAN:
      case LogicalTypeId::TINYINT:
      case LogicalTypeId::SMALLINT:
      case LogicalTypeId::INTEGER:
      case LogicalTypeId::BIGINT:
      case LogicalTypeId::UTINYINT:
      case LogicalTypeId::USMALLINT:
      case LogicalTypeId::UINTEGER:
      case LogicalTypeId::UBIGINT:
      case LogicalTypeId::HUGEINT:
      case LogicalTypeId::UHUGEINT:
      case LogicalTypeId::FLOAT:
      case LogicalTypeId::DOUBLE:
      case LogicalTypeId::DECIMAL:
      case LogicalTypeId::VARCHAR:
      case LogicalTypeId::BLOB:
        node.kind = JsonDirectKind::VALUE;
        break;
      case LogicalTypeId::GEOMETRY:
      case LogicalTypeId::GEOGRAPHY:
        node.kind = JsonDirectKind::GEOMETRY;
        break;
      case LogicalTypeId::BIGNUM:
        node.kind = JsonDirectKind::TEXT;
        break;
      case LogicalTypeId::STRUCT: {
        node.kind = JsonDirectKind::STRUCT;
        const idx_t child_count = StructType::GetChildCount(type);
        const idx_t projected = index ? index->ChildIndexCount() : child_count;
        std::vector<bool> kept(child_count, false);
        irs::containers::ReserveMore(node.children, projected);
        irs::containers::ReserveMore(node.names, projected);
        irs::containers::ReserveMore(node.slots, projected);
        for (idx_t i = 0; i < projected; i++) {
          const idx_t slot =
            index ? index->GetChildIndex(i).GetPrimaryIndex() : i;
          const auto& name =
            StructType::GetChildName(type, slot).GetIdentifierName();
          kept[slot] = true;
          node.slots.push_back(slot);
          node.names.push_back(name);
          node.keys.Add(name, slot, i);
          node.children.push_back(
            PlanJsonNode(nodes, StructType::GetChildType(type, slot),
                         index ? &index->GetChildIndex(i) : nullptr, plan,
                         sampled ? sampled->Member(name) : nullptr));
        }
        for (idx_t slot = 0; slot < child_count; slot++) {
          if (kept[slot]) {
            continue;
          }
          node.unprojected.push_back(slot);
          if (plan.names_differ_only_in_case) {
            node.keys.AddUnread(
              StructType::GetChildName(type, slot).GetIdentifierName(), slot);
          }
        }
        node.unknown_key_error = projected == child_count;
        break;
      }
      case LogicalTypeId::TUPLE:
        node.kind = JsonDirectKind::TUPLE;
        for (auto& child : StructType::GetChildTypes(type)) {
          node.children.push_back(
            PlanJsonNode(nodes, child.second, nullptr, plan));
        }
        break;
      case LogicalTypeId::LIST:
        node.kind = JsonDirectKind::LIST;
        node.child = PlanJsonNode(nodes, ListType::GetChildType(type), nullptr,
                                  plan, sampled ? sampled->Element() : nullptr);
        break;
      case LogicalTypeId::ARRAY:
        node.kind = JsonDirectKind::ARRAY;
        node.size = ArrayType::GetSize(type);
        node.child =
          PlanJsonNode(nodes, ArrayType::GetChildType(type), nullptr, plan);
        break;
      case LogicalTypeId::MAP: {
        node.kind = JsonDirectKind::MAP;
        const auto& key_type = MapType::KeyType(type);
        if (key_type.id() != LogicalTypeId::VARCHAR || key_type.IsNamed()) {
          node.key = PlanJsonNode(nodes, key_type, nullptr, plan);
          DropReferences(nodes, node.key);
        }
        const auto any = sampled ? sampled->AnyMember() : JSONStructureNode{};
        node.child =
          PlanJsonNode(nodes, MapType::ValueType(type), nullptr, plan, any);
        break;
      }
      case LogicalTypeId::UNION:
        node.kind = JsonDirectKind::UNION;
        irs::containers::ReserveMore(node.children,
                                     UnionType::GetMemberCount(type));
        irs::containers::ReserveMore(node.names,
                                     UnionType::GetMemberCount(type));
        for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
          node.names.push_back(
            UnionType::GetMemberName(type, i).GetIdentifierName());
          node.children.push_back(PlanJsonNode(
            nodes, UnionType::GetMemberType(type, i), nullptr, plan));
        }
        break;
      default:
        node.kind = JsonDirectKind::UNSUPPORTED;
        break;
    }
  }
  node.fast = DirectFast(node.kind, id);
  if (node.kind == JsonDirectKind::MAP &&
      node.key == DConstants::INVALID_INDEX) {
    node.fast = JsonDirectFast::STRING;
  }
  nodes.push_back(std::move(node));
  return nodes.size() - 1;
}

idx_t PlanJsonRecord(std::vector<JsonDirectNode>& nodes,
                     const LogicalType& type) {
  StackDepth::Check();
  JsonDirectNode node;
  node.kind = RecordKind(type);
  if (type.IsDomain() && node.kind != JsonDirectKind::RECORD_CAST) {
    node.kind = JsonDirectKind::RECORD_DOMAIN;
    node.child = PlanJsonRecord(nodes, type.Base());
  } else if (node.kind == JsonDirectKind::RECORD_LIST) {
    node.child = PlanJsonRecord(nodes, ListType::GetChildType(type));
  } else if (node.kind == JsonDirectKind::RECORD) {
    const idx_t member_count = StructType::GetChildCount(type);
    node.children.reserve(member_count);
    node.names.reserve(member_count);
    node.slots.reserve(member_count);
    for (idx_t i = 0; i < member_count; i++) {
      const auto& name = StructType::GetChildName(type, i).GetIdentifierName();
      node.slots.push_back(i);
      node.names.push_back(name);
      node.keys.AddExact(name, i);
      node.children.push_back(
        PlanJsonRecord(nodes, StructType::GetChildType(type, i)));
    }
  }
  nodes.push_back(std::move(node));
  return nodes.size() - 1;
}

JsonDirectDecoder::JsonDirectDecoder(const std::vector<JsonDirectNode>& nodes_p,
                                     JSONTransformOptions& options_p,
                                     JSONTreeParser& parser_p,
                                     JSONStringWriter& writer_p)
  : nodes(nodes_p),
    options(options_p),
    decimal_parameters(false, &options_p.error_message),
    parser(parser_p),
    writer(writer_p),
    states(nodes_p.size()) {}

void JsonDirectDecoder::Bind(idx_t id, Vector& vector, idx_t capacity) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  state.target = &vector;
  state.list_size = 0;
  state.string_rows = 0;
  state.other_rows = 0;
  state.any_object = false;
  switch (node.kind) {
    case JsonDirectKind::STRING:
    case JsonDirectKind::TEXT:
    case JsonDirectKind::GEOMETRY:
    case JsonDirectKind::NAMED:
    case JsonDirectKind::RECORD_CAST:
      if (!state.strings) {
        state.strings =
          std::make_unique<Vector>(LogicalType::VARCHAR, capacity);
      } else {
        state.strings->Initialize(VectorDataInitialization::UNINITIALIZED,
                                  capacity);
      }
      if (node.kind == JsonDirectKind::NAMED) {
        state.storage =
          std::make_unique<Vector>(vector.GetType().WithoutName(), capacity);
        Bind(node.child, *state.storage, capacity);
      }
      break;
    case JsonDirectKind::RECORD_DOMAIN:
      state.storage =
        std::make_unique<Vector>(vector.GetType().Base(), capacity);
      Bind(node.child, *state.storage, capacity);
      break;
    case JsonDirectKind::RECORD:
      ResetRecord(state, node.children.size());
      [[fallthrough]];
    case JsonDirectKind::STRUCT: {
      auto& entries = StructVector::GetEntries(vector);
      state.found.Resize(node.children.size());
      for (idx_t i = 0; i < node.children.size(); i++) {
        Bind(node.children[i], entries[node.slots[i]], capacity);
      }
      break;
    }
    case JsonDirectKind::TUPLE: {
      auto& entries = StructVector::GetEntries(vector);
      for (idx_t i = 0; i < node.children.size(); i++) {
        Bind(node.children[i], entries[i], capacity);
      }
      break;
    }
    case JsonDirectKind::UNION:
      for (idx_t i = 0; i < node.children.size(); i++) {
        Bind(node.children[i], UnionVector::GetMember(vector, i), capacity);
      }
      break;
    case JsonDirectKind::RECORD_LIST:
      ResetRecord(state, 0);
      [[fallthrough]];
    case JsonDirectKind::LIST:
      state.list_capacity = ListVector::GetListCapacity(vector);
      Bind(node.child, ListVector::GetChildMutable(vector),
           state.list_capacity);
      break;
    case JsonDirectKind::MAP:
      state.list_capacity = ListVector::GetListCapacity(vector);
      Bind(node.child, MapVector::GetValues(vector), state.list_capacity);
      if (node.key != DConstants::INVALID_INDEX) {
        Bind(node.key, MapVector::GetKeys(vector), state.list_capacity);
      }
      break;
    case JsonDirectKind::ARRAY:
      Bind(node.child, ArrayVector::GetChildMutable(vector),
           capacity * node.size);
      break;
    default:
      break;
  }
  Own(id, 0, capacity);
}

void JsonDirectDecoder::Own(idx_t id, idx_t from, idx_t capacity) {
  auto& node = nodes[id];
  auto& state = states[id];
  switch (node.kind) {
    case JsonDirectKind::STRING:
    case JsonDirectKind::TEXT:
    case JsonDirectKind::NAMED:
    case JsonDirectKind::RECORD_CAST:
      state.strings->Reserve(capacity);
      state.data = FlatVector::GetDataMutable(*state.strings);
      state.validity = &FlatVector::ValidityMutable(*state.strings);
      break;
    case JsonDirectKind::GEOMETRY:
      state.strings->Reserve(capacity);
      FlatVector::ValidityMutable(*state.strings)
        .SetInvalidRange(from, capacity);
      state.data = FlatVector::GetDataMutable(*state.target);
      state.validity = &FlatVector::ValidityMutable(*state.target);
      break;
    case JsonDirectKind::RECORD_DOMAIN:
      return;
    case JsonDirectKind::STRUCT:
    case JsonDirectKind::TUPLE:
    case JsonDirectKind::ARRAY:
    case JsonDirectKind::NULL_VALUE:
    case JsonDirectKind::UNSUPPORTED:
    case JsonDirectKind::RECORD:
      state.validity = &FlatVector::ValidityMutable(*state.target);
      break;
    case JsonDirectKind::UNION: {
      auto& tags = UnionVector::GetTags(*state.target);
      state.data = FlatVector::GetDataMutable(tags);
      state.tags = &FlatVector::ValidityMutable(tags);
      state.validity = &FlatVector::ValidityMutable(*state.target);
      state.tags->SetInvalidRange(from, capacity);
      break;
    }
    case JsonDirectKind::MAP:
      state.data = FlatVector::GetDataMutable(*state.target);
      state.validity = &FlatVector::ValidityMutable(*state.target);
      if (node.key == DConstants::INVALID_INDEX) {
        state.keys = FlatVector::GetDataMutable<string_t>(
          MapVector::GetKeys(*state.target));
      }
      break;
    default:
      state.data = FlatVector::GetDataMutable(*state.target);
      state.validity = &FlatVector::ValidityMutable(*state.target);
      break;
  }
  state.validity->SetInvalidRange(from, capacity);
}

void JsonDirectDecoder::Refresh(idx_t id, idx_t from, idx_t capacity) {
  StackDepth::Check();
  auto& node = nodes[id];
  Own(id, from, capacity);
  switch (node.kind) {
    case JsonDirectKind::STRUCT:
    case JsonDirectKind::TUPLE:
    case JsonDirectKind::UNION:
    case JsonDirectKind::RECORD:
      for (auto child : node.children) {
        Refresh(child, from, capacity);
      }
      break;
    case JsonDirectKind::NAMED:
    case JsonDirectKind::RECORD_DOMAIN:
      states[id].storage->Reserve(capacity);
      Refresh(node.child, from, capacity);
      break;
    case JsonDirectKind::ARRAY:
      Refresh(node.child, from * node.size, capacity * node.size);
      break;
    default:
      break;
  }
}

void JsonDirectDecoder::Reserve(idx_t id, idx_t from, idx_t capacity) {
  states[id].target->Reserve(capacity);
  Refresh(id, from, capacity);
}

void JsonDirectDecoder::Grow(idx_t id) {
  auto& node = nodes[id];
  auto& state = states[id];
  ListVector::Reserve(*state.target, std::max<idx_t>(2 * state.list_capacity,
                                                     STANDARD_VECTOR_SIZE));
  const idx_t from = state.list_capacity;
  state.list_capacity = ListVector::GetListCapacity(*state.target);
  Refresh(node.child, from, state.list_capacity);
  if (node.kind == JsonDirectKind::MAP) {
    if (node.key != DConstants::INVALID_INDEX) {
      Refresh(node.key, from, state.list_capacity);
    } else {
      state.keys =
        FlatVector::GetDataMutable<string_t>(MapVector::GetKeys(*state.target));
    }
  }
}

bool JsonDirectDecoder::Fail(std::string message) {
  if (keep_going) {
    if (!failed) {
      failed = true;
      first_error = std::move(message);
      first_error_row = current_row;
    }
    return true;
  }
  options.error_message = std::move(message);
  conversion = true;
  return false;
}

JsonDecodeStatus JsonDirectDecoder::Failure() {
  if (conversion) {
    conversion = false;
    return JsonDecodeStatus::CONVERSION;
  }
  return JsonDecodeStatus::SYNTAX;
}

const JSONNode* JsonDirectDecoder::ErrorNode(std::string_view text) {
  if (!error_parser) {
    error_parser = std::make_unique<JSONTreeParser>(parser.Flags());
  }
  error_parser->SetFlags(parser.Flags());
  JSONParseError error;
  return error_parser->ParseBorrowed(text.data(), text.size(), error);
}

const JSONNode* JsonDirectDecoder::ErrorNode(ondemand::value& value) {
  auto text = TrimJSONToken(value.raw_json_token());
  if (!text.empty() && (text[0] == '{' || text[0] == '[')) {
    const char* start = text.data();
    const idx_t available =
      document_end > start ? NumericCast<idx_t>(document_end - start) : 0;
    const idx_t end = JsonContainerEnd(start, available);
    if (end == DConstants::INVALID_INDEX) {
      return nullptr;
    }
    text = std::string_view(start, end);
  }
  return ErrorNode(text);
}

std::string JsonDirectDecoder::ErrorText(std::string_view text) {
  auto node = ErrorNode(text);
  if (node) {
    return JSONCommon::ValToString(*node, 50);
  }
  return JSONCommon::Truncate(text, 50);
}

std::string JsonDirectDecoder::ErrorValue(ondemand::value& value) {
  auto node = ErrorNode(value);
  if (node) {
    return JSONCommon::ValToString(*node, 50);
  }
  return JSONCommon::Truncate(TrimJSONToken(value.raw_json_token()), 50);
}

bool JsonDirectDecoder::FailExpected(const char* expected,
                                     ondemand::value& value) {
  auto node = ErrorNode(value);
  if (!node) {
    return Fail(
      absl::StrCat("Expected ", expected, ", but got ", ErrorValue(value)));
  }
  return Fail(absl::StrCat("Expected ", expected, ", but got ",
                           JSONCommon::ValTypeToString(*node), ": ",
                           JSONCommon::ValToString(*node, 50)));
}

bool JsonDirectDecoder::Special(ondemand::value& value) {
  double special;
  return HasFlag(parser.Flags(), JSONReadFlags::ALLOW_INF_AND_NAN) &&
         ParseJSONInfOrNan(value.raw_json_token(), special);
}

bool JsonDirectDecoder::OtherShape(ondemand::value& value,
                                   ondemand::json_type type, JsonShape& shape) {
  switch (type) {
    case ondemand::json_type::null: {
      bool is_null = false;
      auto error = value.is_null().get(is_null);
      if (error && error != simdjson::INCORRECT_TYPE) {
        return false;
      }
      if (is_null) {
        shape = JsonShape::NULL_VALUE;
        return true;
      }
      shape = JsonShape::SCALAR;
      return Special(value);
    }
    default:
      shape = JsonShape::SCALAR;
      return Special(value);
  }
}

bool JsonDirectDecoder::Skip(ondemand::value& value, ValidityMask& validity,
                             idx_t row) {
  validity.SetInvalid(row);
  return Accepts(value);
}

bool JsonDirectDecoder::Scalar(ondemand::value& value, JsonShape shape,
                               bool raw_numbers, JsonScalar& scalar) {
  if (shape == JsonShape::STRING) {
    scalar.kind = JsonScalar::Kind::TEXT;
    return !value.get_string().get(scalar.text);
  }
  if (shape != JsonShape::SCALAR) {
    scalar.kind = JsonScalar::Kind::OTHER;
    return true;
  }
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type == ondemand::json_type::boolean) {
    scalar.kind = JsonScalar::Kind::BOOLEAN;
    return !value.get_bool().get(scalar.boolean);
  }
  const auto flags = parser.Flags();
  const auto token = TrimJSONToken(value.raw_json_token());
  if (type != ondemand::json_type::number) {
    scalar.kind = JsonScalar::Kind::DOUBLE;
    return HasFlag(flags, JSONReadFlags::ALLOW_INF_AND_NAN) &&
           ParseJSONInfOrNan(token, scalar.real);
  }
  const auto raw = raw_numbers && HasFlag(flags, JSONReadFlags::NUMBER_AS_RAW)
                     ? JSONNumberRaw::UNCHECKED
                     : JSONNumberRaw::NEVER;
  JSONNumber number;
  if (ReadJSONNumber(value, token, flags, raw, number)) {
    return false;
  }
  switch (number.kind) {
    case JSONNumberKind::SIGNED:
      scalar.kind = JsonScalar::Kind::SIGNED;
      scalar.signed_integer = number.signed_integer;
      return true;
    case JSONNumberKind::UNSIGNED:
      scalar.kind = JsonScalar::Kind::UNSIGNED;
      scalar.unsigned_integer = number.unsigned_integer;
      return true;
    case JSONNumberKind::DOUBLE:
      scalar.kind = JsonScalar::Kind::DOUBLE;
      scalar.real = number.real;
      return true;
    default:
      scalar.kind = JsonScalar::Kind::TEXT;
      scalar.text = token;
      return true;
  }
}

bool JsonDirectDecoder::Text(ondemand::value& value, JsonShape shape,
                             bool raw_numbers, Vector& target,
                             string_t& result) {
  switch (shape) {
    case JsonShape::STRING:
      return StringText(value, target, result);
    case JsonShape::OBJECT:
    case JsonShape::ARRAY:
      return ValueText(value, target, result);
    default:
      break;
  }
  JsonScalar scalar;
  if (!Scalar(value, shape, raw_numbers, scalar)) {
    return false;
  }
  char number[JSONStringWriter::MAX_DOUBLE_LENGTH + NumberText::SLACK];
  const char* end;
  switch (scalar.kind) {
    case JsonScalar::Kind::BOOLEAN:
      result = scalar.boolean ? string_t("true", 4) : string_t("false", 5);
      return true;
    case JsonScalar::Kind::SIGNED:
      end = NumberText::WriteSigned(scalar.signed_integer, number);
      break;
    case JsonScalar::Kind::UNSIGNED:
      end = NumberText::WriteUnsigned(scalar.unsigned_integer, number);
      break;
    case JsonScalar::Kind::DOUBLE:
      end = JSONStringWriter::WriteDouble(number, scalar.real,
                                          JSONWriteFlags::ALLOW_INF_AND_NAN);
      break;
    case JsonScalar::Kind::TEXT:
      result = StringVector::AddStringOrBlob(target, scalar.text.data(),
                                             scalar.text.size());
      return true;
    default:
      return false;
  }
  result = StringVector::AddStringOrBlob(target, number,
                                         NumericCast<idx_t>(end - number));
  return true;
}

bool JsonDirectDecoder::Mismatch(idx_t id, const char* expected,
                                 ondemand::value& value, idx_t row) {
  auto& state = states[id];
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  state.validity->SetInvalid(row);
  if (shape == JsonShape::NULL_VALUE) {
    return true;
  }
  if (nodes[id].kind == JsonDirectKind::RECORD_LIST) {
    return RecordLiteral(id, value, shape, row);
  }
  if (options.strict_cast) {
    return FailExpected(expected, value);
  }
  return Accepts(value);
}

optional_ptr<const JsonKeyHint> JsonDirectDecoder::UnescapedHint(
  const JsonKeyMap& keys, ondemand::field& field) {
  std::string_view key;
  if (field.unescaped_key().get(key)) {
    return nullptr;
  }
  key_scratch.key.assign(key.data(), key.size());
  return &keys.Find(key, key_scratch);
}

template<bool SPELLINGS_KNOWN>
bool JsonDirectDecoder::Struct(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::object) {
    JsonShape shape;
    if (!Shape(value, shape)) {
      return false;
    }
    if (shape == JsonShape::NULL_VALUE) {
      state.validity->SetInvalid(row);
      return true;
    }
    state.validity->SetValid(row);
    if (options.strict_cast) {
      return FailExpected("OBJECT", value);
    }
    return Accepts(value);
  }
  ondemand::object object;
  if (value.get_object().get(object)) {
    return false;
  }
  state.validity->SetValid(row);
  auto found = state.found.Data();
  if constexpr (!SPELLINGS_KNOWN) {
    memset(found, 0, state.found.Size());
  }
  const bool failed_before = failed;
  JsonObjectError pending = JsonObjectError::NONE;
  std::string_view pending_key;
  const bool unknown_error =
    node.unknown_key_error && options.error_unknown_key;
  const auto end = Fields<true, false>(
    object, node.keys, state.hints, found, unknown_error,
    options.error_duplicate_key, pending, pending_key,
    [](ondemand::field&, std::string_view) { return JsonFieldIntercept::NONE; },
    [&](ondemand::field& field) {
      auto child = std::move(field).value();
      return Accepts(child);
    },
    [&](idx_t column) { return Forget(node.children[column], row); },
    [&](idx_t column, ondemand::field& field) {
      auto child = std::move(field).value();
      return Decode(node.children[column], child, row);
    });
  if (end != JsonFieldsEnd::DONE) {
    return !SPELLINGS_KNOWN &&
           (end == JsonFieldsEnd::TWO_SPELLINGS || conversion) &&
           StructOfTwoSpellings(id, value.raw_json_token().data(), row,
                                failed_before);
  }
  if (pending == JsonObjectError::NONE && options.error_missing_key) {
    for (idx_t i = 0; i < node.children.size(); i++) {
      if (!found[i]) {
        pending = JsonObjectError::MISSING;
        pending_key = node.names[i];
        break;
      }
    }
  }
  if (pending != JsonObjectError::NONE) {
    return Fail(
      JsonObjectErrorMessage(pending, ErrorValue(value), pending_key));
  }
  return true;
}

template bool JsonDirectDecoder::Struct<false>(idx_t, ondemand::value&, idx_t);

bool JsonDirectDecoder::StructOfTwoSpellings(idx_t id, const char* json,
                                             idx_t row, bool failed_before) {
  auto& state = states[id];
  const auto size =
    JsonContainerEnd(json, NumericCast<idx_t>(document_end - json));
  ondemand::parser object_parser;
  ondemand::document document;
  ondemand::object object;
  ondemand::value value;
  if (size == DConstants::INVALID_INDEX ||
      ReserveJSONParser(object_parser, size) ||
      object_parser.iterate(json, size, NumericCast<idx_t>(readable_end - json))
        .get(document) ||
      document.get_object().get(object) ||
      !FindTwoSpellings(object, nodes[id].keys, state.found.Data(),
                        state.found.Size(),
                        [](ondemand::field&) { return false; })) {
    return false;
  }
  document.rewind();
  if (document.get_value().get(value)) {
    return false;
  }
  conversion = false;
  failed = failed_before;
  Null(id, row);
  return Struct<true>(id, value, row);
}

bool JsonDirectDecoder::List(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::array) {
    return Mismatch(id, "ARRAY", value, row);
  }
  ondemand::array array;
  if (value.get_array().get(array)) {
    return false;
  }
  state.validity->SetValid(row);
  auto& entry = reinterpret_cast<list_entry_t*>(state.data)[row];
  entry.offset = state.list_size;
  for (auto element_result : array) {
    ondemand::value element;
    if (std::move(element_result).get(element)) {
      return false;
    }
    if (state.list_size == state.list_capacity) {
      Grow(id);
    }
    if (!Decode(node.child, element, state.list_size)) {
      return false;
    }
    state.list_size++;
  }
  entry.length = state.list_size - entry.offset;
  return true;
}

bool JsonDirectDecoder::Map(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::object) {
    return Mismatch(id, "OBJECT", value, row);
  }
  ondemand::object object;
  if (value.get_object().get(object)) {
    return false;
  }
  state.validity->SetValid(row);
  auto& entry = reinterpret_cast<list_entry_t*>(state.data)[row];
  entry.offset = state.list_size;
  for (auto field_result : object) {
    ondemand::field field;
    if (std::move(field_result).get(field)) {
      return false;
    }
    if (state.list_size == state.list_capacity) {
      Grow(id);
    }
    if (node.key == DConstants::INVALID_INDEX) {
      std::string_view key = field.escaped_key();
      const bool plain = !JSON_ESCAPED_BYTES.In(key);
      if (plain && node.fast == JsonDirectFast::STRING) {
        MakeString(key.data(), key.size(), readable_end,
                   state.keys[state.list_size]);
      } else {
        if (!plain && field.unescaped_key().get(key)) {
          return false;
        }
        state.keys[state.list_size] =
          key.size() <= string_t::INLINE_LENGTH
            ? string_t(key.data(), UnsafeNumericCast<uint32_t>(key.size()))
            : StringVector::AddStringOrBlob(MapVector::GetKeys(*state.target),
                                            key.data(), key.size());
      }
    } else {
      const auto token = TrimJSONToken(field.key_raw_json_token());
      const auto status = DecodeKey(node.key, field, token, state.list_size);
      if (status != JsonDecodeStatus::DECODED) {
        conversion = status == JsonDecodeStatus::CONVERSION;
        return false;
      }
    }
    auto child = std::move(field).value();
    if (!Decode(node.child, child, state.list_size)) {
      return false;
    }
    state.list_size++;
  }
  entry.length = state.list_size - entry.offset;
  return true;
}

bool JsonDirectDecoder::Tuple(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::array) {
    return Mismatch(id, "ARRAY", value, row);
  }
  ondemand::array array;
  if (value.get_array().get(array)) {
    return false;
  }
  state.validity->SetValid(row);
  idx_t index = 0;
  for (auto element_result : array) {
    ondemand::value element;
    if (std::move(element_result).get(element)) {
      return false;
    }
    if (index < node.children.size()) {
      if (!Decode(node.children[index], element, row)) {
        return false;
      }
    } else if (!Accepts(element)) {
      return false;
    }
    index++;
  }
  return true;
}

bool JsonDirectDecoder::Array(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::array) {
    return Mismatch(id, "ARRAY", value, row);
  }
  ondemand::array array;
  if (value.get_array().get(array)) {
    return false;
  }
  const bool going = keep_going;
  const bool had_failed = failed;
  keep_going = true;
  idx_t elements = 0;
  for (auto element_result : array) {
    ondemand::value element;
    if (std::move(element_result).get(element)) {
      keep_going = going;
      return false;
    }
    const bool decode = elements < node.size && failed == had_failed;
    if (decode ? !Decode(node.child, element, row * node.size + elements)
               : !Accepts(element)) {
      keep_going = going;
      return false;
    }
    elements++;
  }
  keep_going = going;
  const bool child_failed = failed && !had_failed;
  if (child_failed && (!going || elements != node.size)) {
    failed = false;
    first_error_row = 0;
    std::string message = std::move(first_error);
    first_error.clear();
    if (elements == node.size) {
      return Fail(std::move(message));
    }
  }
  if (elements != node.size) {
    state.validity->SetInvalid(row);
    if (options.strict_cast) {
      return Fail(absl::StrCat("Expected array of size ", node.size,
                               ", but got '", ErrorValue(value), "' with size ",
                               elements));
    }
    return true;
  }
  state.validity->SetValid(row);
  return true;
}

bool JsonDirectDecoder::Union(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  ondemand::json_type type;
  if (value.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::object) {
    JsonShape shape;
    if (!Shape(value, shape)) {
      return false;
    }
    state.validity->SetInvalid(row);
    state.tags->SetInvalid(row);
    if (shape == JsonShape::NULL_VALUE) {
      return true;
    }
    if (!options.strict_cast) {
      return Accepts(value);
    }
    auto error_node = ErrorNode(value);
    return Fail(
      absl::StrCat("Expected an object representing a union, got ",
                   error_node ? JSONTypeDescription(*error_node) : "unknown"));
  }
  ondemand::object object;
  if (value.get_object().get(object)) {
    return false;
  }
  size_t fields;
  if (object.count_fields().get(fields)) {
    return false;
  }
  if (fields != 1) {
    state.validity->SetInvalid(row);
    state.tags->SetInvalid(row);
    if (!options.strict_cast) {
      return true;
    }
    return Fail(
      fields > 1 ? "Found object containing more than one key, instead of union"
                 : "Found empty object, instead of union");
  }
  for (auto field_result : object) {
    ondemand::field field;
    if (std::move(field_result).get(field)) {
      return false;
    }
    std::string_view key;
    if (field.unescaped_key().get(key)) {
      return false;
    }
    const auto tag = FindName(node.names, key);
    if (!tag) {
      state.validity->SetInvalid(row);
      state.tags->SetInvalid(row);
      if (!options.strict_cast) {
        return true;
      }
      return Fail(absl::StrCat(
        "Found object containing unknown key, instead of union: ", key));
    }
    reinterpret_cast<union_tag_t*>(state.data)[row] =
      NumericCast<union_tag_t>(tag.position);
    state.validity->SetValid(row);
    state.tags->SetValid(row);
    auto child = std::move(field).value();
    if (!Decode(node.children[tag.position], child, row)) {
      return false;
    }
  }
  return true;
}

bool JsonDirectDecoder::GeometryValue(idx_t id, ondemand::value& value,
                                      idx_t row) {
  auto& state = states[id];
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  auto& string_validity = FlatVector::ValidityMutable(*state.strings);
  switch (shape) {
    case JsonShape::NULL_VALUE:
      state.validity->SetInvalid(row);
      string_validity.SetInvalid(row);
      return true;
    case JsonShape::STRING: {
      std::string_view text;
      if (value.get_string().get(text)) {
        return false;
      }
      FlatVector::GetDataMutable<string_t>(*state.strings)[row] =
        StringVector::AddString(*state.strings, text);
      string_validity.SetValid(row);
      return true;
    }
    case JsonShape::OBJECT: {
      const auto* const text = value.raw_json_token().data();
      auto& result = reinterpret_cast<string_t*>(state.data)[row];
      if (ReadFirstGeoJSON(geojson, {text, document_end}, *state.target,
                           result)) {
        state.any_object = true;
        state.validity->SetValid(row);
        return true;
      }
      auto root = parser.ParseValue(value, text, document_end);
      if (!root) {
        return false;
      }
      state.any_object = true;
      std::string message;
      if (ReadGeoJSON(geojson, *root, *state.target, result, message)) {
        state.validity->SetValid(row);
        return true;
      }
      if (message.empty()) {
        message = CastStringExceptionText(JSONCommon::ValToString(*root, 50),
                                          "GEOMETRY");
      }
      state.validity->SetInvalid(row);
      return options.strict_cast ? Fail(std::move(message)) : true;
    }
    default:
      state.validity->SetInvalid(row);
      if (options.strict_cast) {
        return Fail(CastStringExceptionText(ErrorValue(value), "GEOMETRY"));
      }
      return Accepts(value);
  }
}

bool JsonDirectDecoder::Alias(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  if (shape == JsonShape::NULL_VALUE) {
    state.validity->SetInvalid(row);
    return true;
  }
  if (shape == JsonShape::STRING) {
    std::string_view text;
    if (value.get_string().get(text)) {
      return false;
    }
    reinterpret_cast<string_t*>(state.data)[row] =
      StringVector::AddString(*state.strings, text);
    state.validity->SetValid(row);
    state.string_rows++;
    return true;
  }
  state.other_rows++;
  return Decode(node.child, value, row);
}

bool JsonDirectDecoder::Json(idx_t id, ondemand::value& value, idx_t row) {
  auto& state = states[id];
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  if (shape == JsonShape::NULL_VALUE) {
    state.validity->SetInvalid(row);
    return true;
  }
  if (!ValueText(value, *state.target,
                 reinterpret_cast<string_t*>(state.data)[row])) {
    return false;
  }
  state.validity->SetValid(row);
  return true;
}

bool JsonDirectDecoder::ValueText(ondemand::value& value, Vector& target,
                                  string_t& result) {
  std::string_view raw;
  if (value.raw_json().get(raw)) {
    return false;
  }
  JSONParseError error;
  return JSONWriteToVector(target, raw.size(), writer, result, [&] {
    return parser.Write(raw.data(), raw.size(), writer, error);
  });
}

bool JsonDirectDecoder::Other(idx_t id, ondemand::value& value, idx_t row) {
  auto& state = states[id];
  switch (nodes[id].kind) {
    case JsonDirectKind::TEXT: {
      JsonShape shape;
      if (!Shape(value, shape)) {
        return false;
      }
      if (shape == JsonShape::NULL_VALUE) {
        state.validity->SetInvalid(row);
        return true;
      }
      const bool raw_numbers =
        HasFlag(parser.Flags(), JSONReadFlags::NUMBER_AS_RAW);
      if (!Text(value, shape, raw_numbers, *state.strings,
                reinterpret_cast<string_t*>(state.data)[row])) {
        return false;
      }
      state.validity->SetValid(row);
      return true;
    }
    case JsonDirectKind::JSON:
      return Json(id, value, row);
    case JsonDirectKind::GEOMETRY:
      return GeometryValue(id, value, row);
    case JsonDirectKind::NAMED:
      return Alias(id, value, row);
    case JsonDirectKind::TUPLE:
      return Tuple(id, value, row);
    case JsonDirectKind::ARRAY:
      return Array(id, value, row);
    case JsonDirectKind::UNION:
      return Union(id, value, row);
    case JsonDirectKind::RECORD:
      return Record(id, value, row);
    case JsonDirectKind::RECORD_LIST:
      return List(id, value, row);
    case JsonDirectKind::RECORD_DOMAIN:
      return Other(nodes[id].child, value, row);
    case JsonDirectKind::RECORD_TEXT:
    case JsonDirectKind::RECORD_JSON:
    case JsonDirectKind::RECORD_CAST:
      return RecordValue(id, value, row);
    default:
      return Accepts(value);
  }
}

bool JsonDirectDecoder::DecodeRecord(idx_t id, ondemand::value& value,
                                     idx_t row, idx_t from) {
  base_row = from;
  mismatched = false;
  if (!Record(id, value, row)) {
    return false;
  }
  if (ABSL_PREDICT_FALSE(mismatched)) {
    const auto record = ErrorNode(value);
    if (!record) {
      return false;
    }
    ThrowMismatch(id, *record, {}, {});
  }
  return true;
}

void JsonDirectDecoder::DefaultRecord(idx_t id, idx_t row, idx_t from) {
  auto& state = states[id];
  const auto& base = state.record->base;
  if (!base || !FlatVector::Validity(*base).RowIsValid(from)) {
    return;
  }
  base_row = from;
  state.validity->SetValid(row);
  memset(state.found.Data(), 0, state.found.Size());
  TakeFromBase(id, row);
}

bool JsonDirectDecoder::Record(idx_t id, ondemand::value& value, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  if (shape != JsonShape::OBJECT) {
    state.validity->SetInvalid(row);
    return shape == JsonShape::NULL_VALUE ||
           RecordLiteral(id, value, shape, row);
  }
  ondemand::object object;
  if (value.get_object().get(object)) {
    return false;
  }
  state.validity->SetValid(row);
  const auto found = state.found.Data();
  memset(found, 0, state.found.Size());
  idx_t position = 0;
  for (auto field_result : object) {
    ondemand::field field;
    if (std::move(field_result).get(field)) {
      return false;
    }
    auto hint = node.keys.Match(state.hints, position++, field.escaped_key());
    if (ABSL_PREDICT_FALSE(!hint)) {
      hint = UnescapedHint(node.keys, field);
      if (!hint) {
        return false;
      }
      irs::pg::CheckJsonText(key_scratch.key);
    }
    const auto column = hint->column;
    if (column == DConstants::INVALID_INDEX) {
      continue;
    }
    if (ABSL_PREDICT_FALSE(found[column] != 0)) {
      Null(node.children[column], row);
    }
    found[column] = 1;
    auto member = std::move(field).value();
    if (!Other(node.children[column], member, row)) {
      return false;
    }
  }
  TakeFromBase(id, row);
  return true;
}

void JsonDirectDecoder::TakeFromBase(idx_t id, idx_t row) {
  auto& state = states[id];
  auto& record = *state.record;
  if (!record.base ||
      !FlatVector::Validity(*record.base).RowIsValid(base_row)) {
    return;
  }
  const auto found = state.found.Data();
  for (idx_t i = 0; i < record.members.size(); i++) {
    if (!found[i]) {
      record.members[i].rows.push_back(UnsafeNumericCast<sel_t>(row));
      record.members[i].base_rows.push_back(UnsafeNumericCast<sel_t>(base_row));
    }
  }
}

bool JsonDirectDecoder::RecordValue(idx_t id, ondemand::value& value,
                                    idx_t row) {
  auto& state = states[id];
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  if (shape == JsonShape::NULL_VALUE) {
    state.validity->SetInvalid(row);
    return true;
  }
  auto& texts = state.strings ? *state.strings : *state.target;
  auto& result = reinterpret_cast<string_t*>(state.data)[row];
  std::string_view text;
  if (shape == JsonShape::STRING) {
    if (value.get_string().get(text)) {
      return false;
    }
    irs::pg::CheckJsonText(text);
    if (nodes[id].kind == JsonDirectKind::RECORD_JSON) {
      result = JSONCommon::WriteTo(texts, text.size(), writer,
                                   [&] { writer.String(text); });
    } else {
      result = StringVector::AddString(texts, text);
    }
  } else {
    if (value.raw_json().get(text)) {
      return false;
    }
    result = StringVector::AddString(
      texts, source->Original(absl::StripTrailingAsciiWhitespace(text)));
  }
  state.validity->SetValid(row);
  return true;
}

bool JsonDirectDecoder::RecordLiteral(idx_t id, ondemand::value& value,
                                      JsonShape shape, idx_t row) {
  if (shape != JsonShape::STRING) {
    mismatched = true;
    return true;
  }
  std::string_view text;
  if (value.get_string().get(text)) {
    return false;
  }
  irs::pg::CheckJsonText(text);
  auto& state = states[id];
  auto& rows = state.record->literals;
  if (rows.empty()) {
    state.strings = std::make_unique<Vector>(LogicalType::VARCHAR);
  } else {
    state.strings->Reserve(rows.size() + 1);
  }
  FlatVector::GetDataMutable<string_t>(*state.strings)[rows.size()] =
    StringVector::AddString(*state.strings, text);
  rows.push_back(UnsafeNumericCast<sel_t>(row));
  return true;
}

void JsonDirectDecoder::ThrowMismatch(idx_t id, const JSONNode& value,
                                      std::string_view key,
                                      std::string_view element) const {
  StackDepth::Check();
  auto& node = nodes[id];
  const bool literal = value.type == JSONValueType::JSON_NULL ||
                       value.type == JSONValueType::STRING;
  switch (node.kind) {
    case JsonDirectKind::RECORD:
      if (value.type == JSONValueType::OBJECT) {
        for (idx_t i = 0; i < node.children.size(); i++) {
          if (const auto member = LastMember(value, node.names[i])) {
            ThrowMismatch(node.children[i], *member, node.names[i], {});
          }
        }
      } else if (!literal) {
        irs::pg::ThrowNotJsonObject(value.type == JSONValueType::ARRAY);
      }
      return;
    case JsonDirectKind::RECORD_LIST:
      if (value.type == JSONValueType::ARRAY) {
        const bool nested =
          nodes[node.child].kind == JsonDirectKind::RECORD_LIST;
        idx_t index = 0;
        for (const auto& child : value.Elements()) {
          ThrowMismatch(
            node.child, child, nested ? key : std::string_view(),
            nested ? absl::StrCat(element, "[", index, "]") : std::string());
          index++;
        }
      } else if (!literal) {
        irs::pg::ThrowNotJsonArray(key, element);
      }
      return;
    case JsonDirectKind::RECORD_DOMAIN:
      ThrowMismatch(node.child, value, key, element);
      return;
    default:
      return;
  }
}

bool JsonDirectDecoder::Value(JsonDirectKind kind, data_ptr_t data,
                              ValidityMask& validity, Vector& string_vector,
                              Vector& vector, ondemand::value& value,
                              idx_t row) {
  JsonShape shape;
  if (!Shape(value, shape)) {
    return false;
  }
  if (shape == JsonShape::NULL_VALUE) {
    validity.SetInvalid(row);
    return true;
  }
  if (ABSL_PREDICT_TRUE(shape == JsonShape::STRING)) {
    std::string_view text;
    if (value.get_string().get(text)) {
      return false;
    }
    return StringValue(kind, data, validity, string_vector, vector, text, row,
                       [&] { return ErrorValue(value); });
  }
  const bool strict = options.strict_cast;
  const auto& column_type = vector.GetType();
  if (kind == JsonDirectKind::STRING) {
    if (strict) {
      validity.SetInvalid(row);
      return Fail(
        CastStringExceptionText(ErrorValue(value), column_type.ToString()));
    }
    return Skip(value, validity, row);
  }
  if (column_type.id() == LogicalTypeId::VARCHAR ||
      column_type.id() == LogicalTypeId::BLOB) {
    return Text(value, shape, false, vector,
                reinterpret_cast<string_t*>(data)[row]);
  }
  const bool decimal = column_type.id() == LogicalTypeId::DECIMAL;
  JsonScalar scalar;
  if (!Scalar(value, shape, decimal, scalar)) {
    return false;
  }
  if (CastScalar(column_type, data, row, scalar)) {
    return true;
  }
  validity.SetInvalid(row);
  if (strict) {
    return Fail(
      CastStringExceptionText(ErrorValue(value), column_type.ToString()));
  }
  return shape == JsonShape::OBJECT || shape == JsonShape::ARRAY
           ? Accepts(value)
           : true;
}

template<typename ERROR_TEXT>
bool JsonDirectDecoder::StringValue(JsonDirectKind kind, data_ptr_t data,
                                    ValidityMask& validity,
                                    Vector& string_vector, Vector& vector,
                                    std::string_view text, idx_t row,
                                    const ERROR_TEXT& error_text) {
  auto& result = reinterpret_cast<string_t*>(data)[row];
  if (kind == JsonDirectKind::STRING) {
    result = StringVector::AddString(string_vector, text);
    return true;
  }
  const auto& column_type = vector.GetType();
  if (column_type.id() == LogicalTypeId::VARCHAR) {
    result = StringVector::AddString(vector, text);
    return true;
  }
  if (column_type.id() == LogicalTypeId::BLOB) {
    if (BlobText(vector, text, result)) {
      return true;
    }
  } else {
    JsonScalar scalar;
    scalar.kind = JsonScalar::Kind::TEXT;
    scalar.text = text;
    if (CastScalar(column_type, data, row, scalar)) {
      return true;
    }
  }
  validity.SetInvalid(row);
  if (options.strict_cast) {
    return Fail(CastStringExceptionText(error_text(), column_type.ToString()));
  }
  return true;
}

bool JsonDirectDecoder::CastScalar(const LogicalType& column_type,
                                   data_ptr_t data, idx_t row,
                                   const JsonScalar& scalar) {
  const bool strict = options.strict_cast;
  switch (column_type.id()) {
    case LogicalTypeId::BOOLEAN:
      return JsonScalarNumber<bool>(scalar, strict,
                                    reinterpret_cast<bool*>(data)[row]);
    case LogicalTypeId::TINYINT:
      return JsonScalarNumber<int8_t>(scalar, strict,
                                      reinterpret_cast<int8_t*>(data)[row]);
    case LogicalTypeId::SMALLINT:
      return JsonScalarNumber<int16_t>(scalar, strict,
                                       reinterpret_cast<int16_t*>(data)[row]);
    case LogicalTypeId::INTEGER:
      return JsonScalarNumber<int32_t>(scalar, strict,
                                       reinterpret_cast<int32_t*>(data)[row]);
    case LogicalTypeId::BIGINT:
      return JsonScalarNumber<int64_t>(scalar, strict,
                                       reinterpret_cast<int64_t*>(data)[row]);
    case LogicalTypeId::UTINYINT:
      return JsonScalarNumber<uint8_t>(scalar, strict,
                                       reinterpret_cast<uint8_t*>(data)[row]);
    case LogicalTypeId::USMALLINT:
      return JsonScalarNumber<uint16_t>(scalar, strict,
                                        reinterpret_cast<uint16_t*>(data)[row]);
    case LogicalTypeId::UINTEGER:
      return JsonScalarNumber<uint32_t>(scalar, strict,
                                        reinterpret_cast<uint32_t*>(data)[row]);
    case LogicalTypeId::UBIGINT:
      return JsonScalarNumber<uint64_t>(scalar, strict,
                                        reinterpret_cast<uint64_t*>(data)[row]);
    case LogicalTypeId::HUGEINT:
      return JsonScalarNumber<hugeint_t>(
        scalar, strict, reinterpret_cast<hugeint_t*>(data)[row]);
    case LogicalTypeId::UHUGEINT:
      return JsonScalarNumber<uhugeint_t>(
        scalar, strict, reinterpret_cast<uhugeint_t*>(data)[row]);
    case LogicalTypeId::FLOAT:
      return JsonScalarNumber<float>(scalar, strict,
                                     reinterpret_cast<float*>(data)[row]);
    case LogicalTypeId::DOUBLE:
      return JsonScalarNumber<double>(scalar, strict,
                                      reinterpret_cast<double*>(data)[row]);
    case LogicalTypeId::DECIMAL: {
      const auto width = DecimalType::GetWidth(column_type);
      const auto scale = DecimalType::GetScale(column_type);
      return irs::Resolve<DecimalTypes>(
        column_type.InternalType(), [&]<typename T> IRS_FORCE_INLINE {
          return JsonScalarDecimal<T>(scalar, decimal_parameters, width, scale,
                                      reinterpret_cast<T*>(data)[row]);
        });
    }
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("JSON value decoder reached a type it does not decode: ",
                column_type.ToString()));
  }
}

JsonDecodeStatus JsonDirectDecoder::IterateWrapped(
  idx_t id, ondemand::parser& document_parser,
  optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
  idx_t readable, idx_t row) {
  ondemand::document document;
  auto code = ReserveJSONParser(document_parser, len);
  if (!code) {
    code = document_parser.iterate(json, len, readable).get(document);
  }
  ThrowAllocation(code, memory);
  if (code) {
    return JsonDecodeStatus::SYNTAX;
  }
  ondemand::array array;
  if (document.get_array().get(array)) {
    return JsonDecodeStatus::SYNTAX;
  }
  idx_t seen = 0;
  for (auto element_result : array) {
    ondemand::value element;
    if (std::move(element_result).get(element) || seen++ != 0) {
      return JsonDecodeStatus::SYNTAX;
    }
    if (!Decode(id, element, row)) {
      return Failure();
    }
  }
  if (seen != 1 || !document.at_end()) {
    return JsonDecodeStatus::SYNTAX;
  }
  return JsonDecodeStatus::DECODED;
}

JsonDecodeStatus JsonDirectDecoder::DecodeWrapped(
  idx_t id, ondemand::parser& document_parser,
  optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
  idx_t readable, idx_t row) {
  const auto saved_end = document_end;
  const auto saved_readable = readable_end;
  document_end = json + len - 1;
  readable_end = json + readable;
  const auto status =
    IterateWrapped(id, document_parser, memory, json, len, readable, row);
  document_end = saved_end;
  readable_end = saved_readable;
  return status;
}

JsonDecodeStatus JsonDirectDecoder::DecodeDocument(
  idx_t id, ondemand::parser& document_parser,
  optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
  idx_t readable, idx_t row) {
  if (JsonContainerStart(json, len) < len) {
    return DecodeContainer(id, document_parser, memory, json, len, readable,
                           row);
  }
  return DecodeScalarDocument(id, document_parser, memory, json, len, row);
}

JsonDecodeStatus JsonDirectDecoder::DecodeScalarDocument(
  idx_t id, ondemand::parser& document_parser,
  optional_ptr<JSONParserBuffers> memory, const char* json, idx_t len,
  idx_t row) {
  const idx_t wrapped = WrapScalarInto(wrap, json, len);
  return DecodeWrapped(id, document_parser, memory, wrap.data(), wrapped,
                       wrap.size(), row);
}

JsonDecodeStatus JsonDirectDecoder::DecodeKey(idx_t id, ondemand::field& field,
                                              std::string_view token,
                                              idx_t row) {
  const auto kind = nodes[id].kind;
  if (kind == JsonDirectKind::VALUE || kind == JsonDirectKind::STRING) {
    std::string_view key = field.escaped_key();
    if (JSON_ESCAPED_BYTES.In(key) && field.unescaped_key().get(key)) {
      return JsonDecodeStatus::SYNTAX;
    }
    auto& state = states[id];
    state.validity->SetValid(row);
    auto& strings = state.strings ? *state.strings : *state.target;
    if (!StringValue(kind, state.data, *state.validity, strings, *state.target,
                     key, row, [&] { return ErrorText(token); })) {
      return Failure();
    }
    return JsonDecodeStatus::DECODED;
  }
  if (!key_parser) {
    key_parser = std::make_unique<ondemand::parser>();
  }
  const idx_t wrapped = WrapScalarInto(key_wrap, token.data(), token.size());
  return DecodeWrapped(id, *key_parser, nullptr, key_wrap.data(), wrapped,
                       key_wrap.size(), row);
}

void JsonDirectDecoder::Null(idx_t id, idx_t row) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  switch (node.kind) {
    case JsonDirectKind::STRUCT:
    case JsonDirectKind::TUPLE:
    case JsonDirectKind::UNION:
      state.validity->SetInvalid(row);
      if (node.kind == JsonDirectKind::UNION) {
        state.tags->SetInvalid(row);
      }
      for (auto child : node.children) {
        Null(child, row);
      }
      return;
    case JsonDirectKind::RECORD:
      state.record->DropFrom(row);
      state.validity->SetInvalid(row);
      for (auto child : node.children) {
        Null(child, row);
      }
      return;
    case JsonDirectKind::RECORD_DOMAIN:
      Null(node.child, row);
      return;
    case JsonDirectKind::NAMED:
      state.validity->SetInvalid(row);
      Null(node.child, row);
      return;
    case JsonDirectKind::GEOMETRY:
      state.validity->SetInvalid(row);
      FlatVector::ValidityMutable(*state.strings).SetInvalid(row);
      return;
    case JsonDirectKind::ARRAY:
      state.validity->SetInvalid(row);
      for (idx_t i = 0; i < node.size; i++) {
        Null(node.child, row * node.size + i);
      }
      return;
    case JsonDirectKind::RECORD_LIST:
      state.record->DropFrom(row);
      [[fallthrough]];
    case JsonDirectKind::LIST:
    case JsonDirectKind::MAP:
      if (state.validity->RowIsValid(row)) {
        const auto first =
          reinterpret_cast<const list_entry_t*>(state.data)[row].offset;
        const auto end = std::min(state.list_size + 1, state.list_capacity);
        for (auto element = first; element < end; element++) {
          Null(node.child, element);
          if (node.key != DConstants::INVALID_INDEX) {
            Null(node.key, element);
          }
        }
        state.list_size = first;
        state.validity->SetInvalid(row);
      }
      return;
    default:
      state.validity->SetInvalid(row);
      return;
  }
}

bool JsonDirectDecoder::FinishGeometry(idx_t id, idx_t count) {
  auto& state = states[id];
  if (!state.any_object) {
    return JSONTransform::CastValues(*state.strings, *state.target, count,
                                     options, true);
  }
  auto strings = FlatVector::GetData<string_t>(*state.strings);
  auto& string_validity = FlatVector::Validity(*state.strings);
  auto results = reinterpret_cast<string_t*>(state.data);
  auto& heap = StringVector::GetStringHeap(*state.target);
  const auto& type = state.target->GetType();
  const bool geography = type.id() == LogicalTypeId::GEOGRAPHY;
  const bool limited = LimitsShapes(type);
  std::string error;
  bool success = true;
  const auto fits = [&](idx_t row) {
    auto mismatch = MismatchOf(
      type, irs::geo::SridOf(strings[row].AsView()).value_or(0), results[row]);
    if (mismatch) {
      error = std::move(*mismatch);
    }
    return !mismatch;
  };
  for (idx_t i = 0; i < count; i++) {
    if (!string_validity.RowIsValid(i)) {
      continue;
    }
    if (Geometry::TryFromString(strings[i], results[i], heap, error) &&
        (!geography || irs::geo::TryOntoGlobe(results[i], heap, error)) &&
        (!limited || fits(i))) {
      state.validity->SetValid(i);
      continue;
    }
    state.validity->SetInvalid(i);
    if (success && options.strict_cast) {
      options.error_message = error;
      options.object_index = i;
      success = false;
    }
  }
  return success;
}

bool JsonDirectDecoder::FinishAlias(idx_t id, idx_t count) {
  auto& node = nodes[id];
  auto& state = states[id];
  auto& target = *state.target;
  if (state.other_rows == 0) {
    return JSONTransform::CastValues(*state.strings, target, count, options,
                                     true);
  }
  if (state.string_rows == 0) {
    const bool success = Finish(node.child, count);
    return JSONTransform::CastValues(*state.storage, target, count, options,
                                     success);
  }
  Vector from_strings(target.GetType(), count);
  bool success = JSONTransform::CastValues(*state.strings, from_strings, count,
                                           options, true);
  const bool storage = Finish(node.child, count);
  success = JSONTransform::CastValues(*state.storage, target, count, options,
                                      storage) &&
            success;
  auto& string_validity = FlatVector::Validity(*state.strings);
  idx_t begin = 0;
  while (begin < count) {
    if (!string_validity.RowIsValid(begin)) {
      begin++;
      continue;
    }
    idx_t end = begin + 1;
    while (end < count && string_validity.RowIsValid(end)) {
      end++;
    }
    VectorOperations::Copy(from_strings, target, end, begin, begin);
    begin = end;
  }
  return success;
}

void JsonDirectDecoder::BindBase(idx_t id, optional_ptr<const Vector> base) {
  StackDepth::Check();
  auto& node = nodes[id];
  if (node.kind == JsonDirectKind::RECORD_DOMAIN) {
    BindBase(node.child, base);
    return;
  }
  if (node.kind != JsonDirectKind::RECORD) {
    return;
  }
  states[id].record->base = base;
  for (idx_t i = 0; i < node.children.size(); i++) {
    BindBase(node.children[i],
             base ? &StructVector::GetEntries(*base)[i] : nullptr);
  }
}

void JsonDirectDecoder::FinishRecord(idx_t id, idx_t count) {
  auto& node = nodes[id];
  auto& state = states[id];
  auto& record = *state.record;
  std::vector<sel_t> checked;
  for (idx_t i = 0; i < node.children.size(); i++) {
    const auto child = node.children[i];
    auto& target = *states[child].target;
    auto& [rows, base_rows] = record.members[i];
    if (target.GetType().IsDomain()) {
      checked.clear();
      checked.reserve(count);
      idx_t taken = 0;
      for (idx_t row = 0; row < count; row++) {
        if (taken < rows.size() && rows[taken] == row) {
          taken++;
        } else if (state.validity->RowIsValid(row)) {
          checked.push_back(UnsafeNumericCast<sel_t>(row));
        }
      }
      FinishDomain(child, checked, count);
    } else {
      Finish(child, count);
    }
    if (!rows.empty()) {
      CopyRows(StructVector::GetEntries(*record.base)[i],
               SelectionVector(base_rows.data(), base_rows.size()), rows,
               target);
    }
  }
  FinishLiterals(id);
}

void JsonDirectDecoder::FinishDomain(idx_t id, std::vector<sel_t>& rows,
                                     idx_t count) {
  if (rows.size() == count) {
    Finish(id, count);
    return;
  }
  auto& state = states[id];
  if (nodes[id].kind == JsonDirectKind::RECORD_DOMAIN) {
    Finish(nodes[id].child, count);
  }
  FlatVector::SetNulls(*state.target, 0, count);
  if (rows.empty()) {
    return;
  }
  auto& values = state.storage ? *state.storage : *state.strings;
  FlatVector::SetSize(values, count);
  Vector checked(values, SelectionVector(rows.data(), rows.size()),
                 rows.size());
  Vector cast(state.target->GetType(), rows.size());
  VectorOperations::Cast(*options.context, checked, cast, rows.size());
  CopyRows(cast, *FlatVector::IncrementalSelectionVector(), rows,
           *state.target);
}

void JsonDirectDecoder::FinishLiterals(idx_t id) {
  auto& state = states[id];
  const auto& rows = state.record->literals;
  if (rows.empty()) {
    return;
  }
  Vector values(state.target->GetType(), rows.size());
  VectorOperations::Cast(*options.context, *state.strings, values, rows.size());
  CopyRows(values, *FlatVector::IncrementalSelectionVector(), rows,
           *state.target);
}

bool JsonDirectDecoder::Finish(idx_t id, idx_t count) {
  StackDepth::Check();
  auto& node = nodes[id];
  auto& state = states[id];
  switch (node.kind) {
    case JsonDirectKind::STRING:
      return JSONTransform::TransformStrings(
        *state.strings, *state.target, count, node.fitting_formats, options);
    case JsonDirectKind::TEXT:
      return JSONTransform::CastValues(*state.strings, *state.target, count,
                                       options, true);
    case JsonDirectKind::GEOMETRY:
      return FinishGeometry(id, count);
    case JsonDirectKind::NAMED:
      return FinishAlias(id, count);
    case JsonDirectKind::RECORD:
      FinishRecord(id, count);
      return true;
    case JsonDirectKind::RECORD_LIST:
      ListVector::SetListSize(*state.target, state.list_size);
      Finish(node.child, state.list_size);
      FinishLiterals(id);
      return true;
    case JsonDirectKind::RECORD_DOMAIN:
      Finish(node.child, count);
      if (count != 0) {
        VectorOperations::Cast(*options.context, *state.storage, *state.target,
                               count);
      }
      return true;
    case JsonDirectKind::RECORD_CAST:
      if (count != 0) {
        VectorOperations::Cast(*options.context, *state.strings, *state.target,
                               count);
      }
      return true;
    case JsonDirectKind::UNSUPPORTED:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Cannot read a value of type ",
                state.target->GetType().ToString(), " from a json file"));
    case JsonDirectKind::STRUCT: {
      auto& entries = StructVector::GetEntries(*state.target);
      for (auto slot : node.unprojected) {
        ConstantVector::SetNull(entries[slot], count_t(count));
      }
      bool success = true;
      for (auto child : node.children) {
        success = Finish(child, count) && success;
      }
      return success;
    }
    case JsonDirectKind::TUPLE:
    case JsonDirectKind::UNION: {
      bool success = true;
      for (auto child : node.children) {
        success = Finish(child, count) && success;
      }
      return success;
    }
    case JsonDirectKind::LIST:
    case JsonDirectKind::MAP: {
      ListVector::SetListSize(*state.target, state.list_size);
      const bool has_key = node.key != DConstants::INVALID_INDEX;
      bool success = Finish(node.child, state.list_size);
      if (has_key) {
        success = Finish(node.key, state.list_size) && success;
      }
      const auto* const entries =
        reinterpret_cast<const list_entry_t*>(state.data);
      if (!success) {
        options.object_index =
          RowOfElement(entries, *state.validity, count, options.object_index);
      }
      if (has_key) {
        const auto& keys = MapVector::GetKeys(*state.target);
        NullMapsWithNullKeys(entries, FlatVector::Validity(keys),
                             state.list_size, *state.validity, count);
      }
      return success;
    }
    case JsonDirectKind::ARRAY:
      if (Finish(node.child, count * node.size)) {
        return true;
      }
      options.object_index =
        node.size == 0 ? 0 : options.object_index / node.size;
      return false;
    default:
      return true;
  }
}

}  // namespace duckdb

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

#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/formats/json/scan.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/function/scalar/json/executors.hpp"
#include "server/function/scalar/json/geojson.hpp"
#include "server/function/scalar/json/transform.hpp"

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

JSONStructureNode::JSONStructureNode() : count(0), null_count(0) {}

JSONStructureNode::JSONStructureNode(const char* key_ptr, const size_t key_len)
  : JSONStructureNode() {
  key = std::make_unique<std::string>(key_ptr, key_len);
}

static void SwapJSONStructureNode(JSONStructureNode& a,
                                  JSONStructureNode& b) noexcept {
  std::swap(a.key, b.key);
  std::swap(a.initialized, b.initialized);
  std::swap(a.descriptions, b.descriptions);
  std::swap(a.count, b.count);
  std::swap(a.null_count, b.null_count);
}

JSONStructureNode::JSONStructureNode(JSONStructureNode&& other) noexcept {
  SwapJSONStructureNode(*this, other);
}

static void DetachChildren(JSONStructureNode& node,
                           std::vector<JSONStructureNode>& pending) {
  for (auto& description : node.descriptions) {
    irs::containers::ReserveMore(pending, description.children.size());
    for (auto& child : description.children) {
      pending.push_back(std::move(child));
    }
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
  std::vector<JSONStructureNode> pending;
  DetachChildren(*this, pending);
  while (!pending.empty()) {
    auto node = std::move(pending.back());
    pending.pop_back();
    DetachChildren(node, pending);
  }
}

JSONStructureDescription& JSONStructureNode::GetOrCreateDescription(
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

bool JSONStructureNode::ContainsVarchar() const {
  StackDepth::Check();
  if (descriptions.size() != 1) {
    // We can't refine types if we have more than 1 description (yet), defaults
    // to JSON type for now
    return false;
  }
  auto& description = descriptions[0];
  if (description.type == LogicalTypeId::VARCHAR) {
    return true;
  }
  for (auto& child : description.children) {
    if (child.ContainsVarchar()) {
      return true;
    }
  }

  return false;
}

void JSONStructureNode::InitializeCandidateTypes(
  const idx_t max_depth, const bool convert_strings_to_integers,
  const bool user_specified_timestamp_format, const idx_t depth) {
  StackDepth::Check();
  if (depth >= max_depth) {
    return;
  }
  if (descriptions.size() != 1) {
    // We can't refine types if we have more than 1 description (yet), defaults
    // to JSON type for now
    return;
  }
  auto& description = descriptions[0];
  if (description.type == LogicalTypeId::VARCHAR && !initialized) {
    // We loop through the candidate types and format templates from back to
    // front. TIMESTAMP_TZ is only a candidate when the user did not pass
    // timestamp_format=; never infer that from the date-format map (auto-detect
    // can also converge on a single format). Trial order puts TIMESTAMP_TZ
    // before TIMESTAMP so back-to-front tries TZ first (issue #14919).
    if (convert_strings_to_integers) {
      if (user_specified_timestamp_format) {
        description.candidate_types = {
          LogicalTypeId::UUID, LogicalTypeId::BIGINT, LogicalTypeId::TIMESTAMP,
          LogicalTypeId::DATE, LogicalTypeId::TIME};
      } else {
        description.candidate_types = {
          LogicalTypeId::UUID,      LogicalTypeId::BIGINT,
          LogicalTypeId::TIMESTAMP, LogicalTypeId::TIMESTAMP_TZ,
          LogicalTypeId::DATE,      LogicalTypeId::TIME};
      }
    } else if (user_specified_timestamp_format) {
      description.candidate_types = {LogicalTypeId::UUID,
                                     LogicalTypeId::TIMESTAMP,
                                     LogicalTypeId::DATE, LogicalTypeId::TIME};
    } else {
      description.candidate_types = {
        LogicalTypeId::UUID, LogicalTypeId::TIMESTAMP,
        LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::DATE, LogicalTypeId::TIME};
    }
    initialized = true;
  } else {
    for (auto& child : description.children) {
      child.InitializeCandidateTypes(max_depth, convert_strings_to_integers,
                                     user_specified_timestamp_format,
                                     depth + 1);
    }
  }
}

void JSONStructureNode::RefineCandidateTypes(
  const JSONNode* vals[], const idx_t val_count, Vector& string_vector,
  ArenaAllocator& allocator, const DateFormatMap& date_format_map,
  const bool user_specified_timestamp_format) {
  StackDepth::Check();
  if (descriptions.size() != 1) {
    // We can't refine types if we have more than 1 description (yet), defaults
    // to JSON type for now
    return;
  }
  if (!ContainsVarchar()) {
    return;
  }
  auto& description = descriptions[0];
  switch (description.type) {
    case LogicalTypeId::LIST:
      return RefineCandidateTypesArray(vals, val_count, string_vector,
                                       allocator, date_format_map,
                                       user_specified_timestamp_format);
    case LogicalTypeId::STRUCT:
      return RefineCandidateTypesObject(vals, val_count, string_vector,
                                        allocator, date_format_map,
                                        user_specified_timestamp_format);
    case LogicalTypeId::VARCHAR:
      return RefineCandidateTypesString(vals, val_count, string_vector,
                                        date_format_map,
                                        user_specified_timestamp_format);
    default:
      return;
  }
}

void JSONStructureNode::RefineCandidateTypesArray(
  const JSONNode* vals[], const idx_t val_count, Vector& string_vector,
  ArenaAllocator& allocator, const DateFormatMap& date_format_map,
  const bool user_specified_timestamp_format) {
  D_ASSERT(descriptions.size() == 1 &&
           descriptions[0].type == LogicalTypeId::LIST);
  auto& desc = descriptions[0];
  D_ASSERT(desc.children.size() == 1);
  auto& child = desc.children[0];

  idx_t total_list_size = 0;
  for (idx_t i = 0; i < val_count; i++) {
    if (vals[i] && vals[i]->type != JSONValueType::JSON_NULL) {
      D_ASSERT(vals[i]->type == JSONValueType::ARRAY);
      total_list_size += vals[i]->size;
    }
  }

  idx_t offset = 0;
  auto child_vals =
    reinterpret_cast<const JSONNode**>(allocator.AllocateAligned(
      std::max<idx_t>(total_list_size, 1) * sizeof(const JSONNode*)));

  for (idx_t i = 0; i < val_count; i++) {
    if (vals[i] && vals[i]->type != JSONValueType::JSON_NULL) {
      for (auto& child_val : vals[i]->Elements()) {
        child_vals[offset++] = &child_val;
      }
    }
  }
  child.RefineCandidateTypes(child_vals, total_list_size, string_vector,
                             allocator, date_format_map,
                             user_specified_timestamp_format);
}

void JSONStructureNode::RefineCandidateTypesObject(
  const JSONNode* vals[], const idx_t val_count, Vector& string_vector,
  ArenaAllocator& allocator, const DateFormatMap& date_format_map,
  const bool user_specified_timestamp_format) {
  D_ASSERT(descriptions.size() == 1 &&
           descriptions[0].type == LogicalTypeId::STRUCT);
  auto& desc = descriptions[0];

  const idx_t child_count = desc.children.size();
  std::vector<const JSONNode**> child_vals;
  child_vals.reserve(child_count);
  for (idx_t child_idx = 0; child_idx < child_count; child_idx++) {
    child_vals.emplace_back(
      reinterpret_cast<const JSONNode**>(allocator.AllocateAligned(
        std::max<idx_t>(val_count, 1) * sizeof(const JSONNode*))));
  }

  const auto found_keys = reinterpret_cast<bool*>(
    allocator.AllocateAligned(sizeof(bool) * std::max<idx_t>(child_count, 1)));

  for (idx_t i = 0; i < val_count; i++) {
    if (vals[i] && vals[i]->type != JSONValueType::JSON_NULL) {
      idx_t found_key_count = 0;
      memset(found_keys, false, child_count);

      D_ASSERT(vals[i]->type == JSONValueType::OBJECT);
      idx_t next = 0;
      for (auto& child_key : vals[i]->Keys()) {
        const auto found = desc.FindChild(child_key.str, child_key.size, next);
        D_ASSERT(found.IsValid());
        const auto child_idx = found.GetIndex();
        next = child_idx + 1;
        child_vals[child_idx][i] = &child_key + 1;
        found_key_count += !found_keys[child_idx];
        found_keys[child_idx] = true;
      }

      if (found_key_count != child_count) {
        // Set child val to nullptr so recursion doesn't break
        for (idx_t child_idx = 0; child_idx < child_count; child_idx++) {
          if (!found_keys[child_idx]) {
            child_vals[child_idx][i] = nullptr;
          }
        }
      }
    } else {
      for (idx_t child_idx = 0; child_idx < child_count; child_idx++) {
        child_vals[child_idx][i] = nullptr;
      }
    }
  }

  for (idx_t child_idx = 0; child_idx < child_count; child_idx++) {
    desc.children[child_idx].RefineCandidateTypes(
      child_vals[child_idx], val_count, string_vector, allocator,
      date_format_map, user_specified_timestamp_format);
  }
}

void JSONStructureNode::RefineCandidateTypesString(
  const JSONNode* vals[], const idx_t val_count, Vector& string_vector,
  const DateFormatMap& date_format_map,
  const bool user_specified_timestamp_format) {
  D_ASSERT(descriptions.size() == 1 &&
           descriptions[0].type == LogicalTypeId::VARCHAR);
  if (descriptions[0].candidate_types.empty()) {
    return;
  }
  if (val_count > STANDARD_VECTOR_SIZE) {
    string_vector.Initialize(VectorDataInitialization::UNINITIALIZED,
                             val_count);
  }
  auto strings = FlatVector::GetDataMutable<string_t>(string_vector);
  auto& validity = FlatVector::ValidityMutable(string_vector);
  validity.SetAllValid(val_count);
  for (idx_t i = 0; i < val_count; i++) {
    const auto val = vals[i];
    if (!val || val->type != JSONValueType::STRING) {
      validity.SetInvalid(i);
      continue;
    }
    strings[i] = string_t(val->str, val->size);
  }
  EliminateCandidateTypes(val_count, string_vector, date_format_map,
                          user_specified_timestamp_format);
}

// Single commutative transition table, shared by per-vector refinement and
// parallel merges, so thread scheduling cannot change the detected type.
// UNKNOWN is the identity, MIXED is sticky.
static TimestampOffsetState MergeTimestampOffsetState(
  const TimestampOffsetState a, const TimestampOffsetState b) {
  if (a == TimestampOffsetState::UNKNOWN) {
    return b;
  }
  if (b == TimestampOffsetState::UNKNOWN) {
    return a;
  }
  if (a != b) {
    return TimestampOffsetState::MIXED;
  }
  return a;
}

// Update the sticky offset state from this vector's non-null strings.
// MIXED -> VARCHAR: neither TIMESTAMPTZ (would invent session TZ for naive
// values) nor TIMESTAMP (would drop offsets) is safe.
static void UpdateTimestampOffsetState(JSONStructureDescription& description,
                                       const Vector& string_vector,
                                       const idx_t count) {
  const auto strings = FlatVector::GetData<string_t>(string_vector);
  const auto& validity = FlatVector::Validity(string_vector);
  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      continue;  // nulls leave the state unchanged
    }
    timestamp_t ts;
    bool has_offset = false;
    string_t tz(nullptr, 0);
    auto res = Timestamp::TryConvertTimestampTZ(
      strings[i].GetData(), strings[i].GetSize(), ts, true, has_offset, tz);
    if (res != TimestampCastResult::SUCCESS &&
        res != TimestampCastResult::STRICT_UTC) {
      continue;  // not a timestamp string -- other candidates handle it
    }
    if (!ts.IsFinite() ||
        Date::IsSpecialText(strings[i].GetData(), strings[i].GetSize())) {
      continue;
    }
    description.timestamp_offset_state = MergeTimestampOffsetState(
      description.timestamp_offset_state,
      has_offset ? TimestampOffsetState::WITH_OFFSET
                 : TimestampOffsetState::WITHOUT_OFFSET);
    if (description.timestamp_offset_state == TimestampOffsetState::MIXED) {
      return;
    }
  }
}

static bool StringsParse(const LogicalType& type, Vector& string_vector,
                         Vector& result_vector, const idx_t count) {
  if (!HasValueParser(type)) {
    std::string error_message;
    return VectorOperations::DefaultTryCast(string_vector, result_vector, count,
                                            &error_message, true);
  }
  static const StrpTimeFormat NO_FORMAT;
  const auto strings = FlatVector::GetData<string_t>(string_vector);
  const auto& validity = FlatVector::Validity(string_vector);
  for (idx_t i = 0; i < count; i++) {
    if (!validity.RowIsValid(i)) {
      continue;
    }
    const auto& value = strings[i];
    const ValueParseContext context{&NO_FORMAT, &NO_FORMAT,
                                    value.GetData() + value.GetSize(), '.'};
    if (!ValueParses(type, value.GetData(), value.GetSize(), context)) {
      return false;
    }
  }
  return true;
}

void JSONStructureNode::EliminateCandidateTypes(
  const idx_t vec_count, Vector& string_vector,
  const DateFormatMap& date_format_map,
  const bool user_specified_timestamp_format) {
  D_ASSERT(descriptions.size() == 1 &&
           descriptions[0].type == LogicalTypeId::VARCHAR);
  auto& description = descriptions[0];
  auto& candidate_types = description.candidate_types;

  // Monotonic across vectors: once MIXED, refuse to guess.
  if (!user_specified_timestamp_format) {
    UpdateTimestampOffsetState(description, string_vector, vec_count);
    if (description.timestamp_offset_state == TimestampOffsetState::MIXED) {
      candidate_types.clear();
      return;
    }
  }

  while (true) {
    if (candidate_types.empty()) {
      return;
    }
    const auto type = candidate_types.back();
    Vector result_vector(type, vec_count);
    if (type == LogicalTypeId::TIMESTAMP_TZ) {
      // Defense in depth: InitializeCandidateTypes already omits TZ when the
      // user set timestamp_format=.
      if (user_specified_timestamp_format) {
        candidate_types.pop_back();
        continue;
      }
      // Only accept TIMESTAMPTZ when every non-null value seen so far carries
      // an offset/Z. UNKNOWN (e.g., null-only vectors) and WITHOUT_OFFSET drop
      // TZ and try TIMESTAMP (etc.).
      if (description.timestamp_offset_state !=
          TimestampOffsetState::WITH_OFFSET) {
        candidate_types.pop_back();
        continue;
      }
      std::string error_message;
      if (!VectorOperations::DefaultTryCast(string_vector, result_vector,
                                            vec_count, &error_message, true)) {
        candidate_types.pop_back();
      } else {
        return;
      }
    } else if (date_format_map.HasFormats(type)) {
      if (EliminateCandidateFormats(vec_count, string_vector, result_vector,
                                    date_format_map)) {
        return;
      } else {
        candidate_types.pop_back();
        description.fitting_formats = description.EVERY_FORMAT;
      }
    } else if (!StringsParse(type, string_vector, result_vector, vec_count)) {
      candidate_types.pop_back();
    } else {
      return;
    }
  }
}

template<typename OP, typename T>
bool TryParse(const Vector& string_vector, const StrpTimeFormat& format,
              const idx_t count) {
  const auto strings = FlatVector::GetData<string_t>(string_vector);
  const auto& validity = FlatVector::Validity(string_vector);

  T result;
  std::string error_message;
  if (validity.CannotHaveNull()) {
    for (idx_t i = 0; i < count; i++) {
      if (!OP::template Operation<T>(format, strings[i], result,
                                     error_message)) {
        return false;
      }
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      if (validity.RowIsValid(i)) {
        if (!OP::template Operation<T>(format, strings[i], result,
                                       error_message)) {
          return false;
        }
      }
    }
  }
  return true;
}

bool JSONStructureNode::EliminateCandidateFormats(
  const idx_t vec_count, Vector& string_vector, const Vector& result_vector,
  const DateFormatMap& date_format_map) {
  D_ASSERT(descriptions.size() == 1 &&
           descriptions[0].type == LogicalTypeId::VARCHAR);

  const auto type = result_vector.GetType().id();
  uint32_t fitting = 0;
  for (const auto& candidate : date_format_map.GetFormats(type)) {
    const auto& format = candidate.format;
    const auto success = [&]() -> bool {
      switch (type) {
        case LogicalTypeId::DATE:
          return TryParse<TryParseDate, date_t>(string_vector, format,
                                                vec_count);
        case LogicalTypeId::TIMESTAMP:
          return TryParse<TryParseTimeStamp, timestamp_t>(string_vector, format,
                                                          vec_count);
        default:
          throw InternalException("No date/timestamp formats for %s",
                                  magic_enum::enum_name(type));
      }
    }();
    if (success) {
      fitting |= candidate.bit;
    }
  }
  if (fitting == 0) {
    return false;
  }
  descriptions[0].fitting_formats &= fitting;
  return true;
}

JSONStructureDescription::JSONStructureDescription(const LogicalTypeId type_p)
  : type(type_p) {}

static void SwapJSONStructureDescription(JSONStructureDescription& a,
                                         JSONStructureDescription& b) noexcept {
  std::swap(a.type, b.type);
  std::swap(a.key_map, b.key_map);
  std::swap(a.children, b.children);
  std::swap(a.candidate_types, b.candidate_types);
  std::swap(a.timestamp_offset_state, b.timestamp_offset_state);
  std::swap(a.fitting_formats, b.fitting_formats);
}

JSONStructureDescription::JSONStructureDescription(
  JSONStructureDescription&& other) noexcept {
  SwapJSONStructureDescription(*this, other);
}

JSONStructureNode& JSONStructureDescription::GetOrCreateChild() {
  D_ASSERT(type == LogicalTypeId::LIST);
  if (children.empty()) {
    children.emplace_back();
  }
  D_ASSERT(children.size() == 1);
  return children.back();
}

JSONStructureNode& JSONStructureDescription::GetOrCreateChild(
  const char* key_ptr, const size_t key_size) {
  return children[GetOrCreateChildIndex(key_ptr, key_size, children.size())];
}

optional_idx JSONStructureDescription::FindChild(const char* key_ptr,
                                                 const size_t key_size,
                                                 const idx_t hint) const {
  if (hint < children.size()) {
    const auto& key = *children[hint].key;
    if (key.size() == key_size && memcmp(key.data(), key_ptr, key_size) == 0) {
      return hint;
    }
  }
  const auto it = key_map.find(JSONKey{key_ptr, key_size});
  if (it == key_map.end()) {
    return optional_idx();
  }
  return it->second;
}

idx_t JSONStructureDescription::GetOrCreateChildIndex(const char* key_ptr,
                                                      const size_t key_size,
                                                      const idx_t hint) {
  const auto found = FindChild(key_ptr, key_size, hint);
  if (found.IsValid()) {
    return found.GetIndex();
  }
  children.emplace_back(key_ptr, key_size);
  const auto& persistent_key_string = *children.back().key;
  key_map.emplace(
    JSONKey{persistent_key_string.c_str(), persistent_key_string.length()},
    children.size() - 1);
  return children.size() - 1;
}

static void ExtractStructureArray(const JSONNode& arr, JSONStructureNode& node,
                                  const bool detect_geojson) {
  D_ASSERT(arr.type == JSONValueType::ARRAY);
  auto& description = node.GetOrCreateDescription(LogicalTypeId::LIST);
  auto& child = description.GetOrCreateChild();

  for (auto& val : arr.Elements()) {
    JSONStructure::ExtractStructure(val, child, detect_geojson);
  }
}

static void ExtractStructureObject(const JSONNode& obj, JSONStructureNode& node,
                                   const bool detect_geojson) {
  D_ASSERT(obj.type == JSONValueType::OBJECT);
  auto& description = node.GetOrCreateDescription(LogicalTypeId::STRUCT);
  idx_t next = 0;
  for (auto& key : obj.Keys()) {
    D_ASSERT(key.type == JSONValueType::STRING);
    const auto child =
      description.GetOrCreateChildIndex(key.str, key.size, next);
    next = child + 1;
    JSONStructure::ExtractStructure(*(&key + 1), description.children[child],
                                    detect_geojson);
  }
}

static void ExtractStructureVal(const JSONNode& val, JSONStructureNode& node) {
  D_ASSERT(!val.IsContainer());
  node.GetOrCreateDescription(JSONCommon::ValTypeToLogicalTypeId(val));
}

void JSONStructure::ExtractStructure(const JSONNode& val,
                                     JSONStructureNode& node,
                                     const bool detect_geojson) {
  StackDepth::Check();
  node.count++;
  if (val.type == JSONValueType::JSON_NULL) {
    node.null_count++;
  }

  switch (val.type) {
    case JSONValueType::ARRAY:
      return ExtractStructureArray(val, node, detect_geojson);
    case JSONValueType::OBJECT:
      // A GeoJSON geometry is a leaf: it becomes GEOMETRY rather than a struct
      // of type/coordinates. Detecting it here (rather than on the finished
      // tree) means geometries of different kinds still merge into one type.
      if (detect_geojson && JSONGeometry::IsGeoJSONGeometry(&val)) {
        node.GetOrCreateDescription(LogicalTypeId::GEOMETRY);
        return;
      }
      return ExtractStructureObject(val, node, detect_geojson);
    default:
      return ExtractStructureVal(val, node);
  }
}

JSONStructureNode ExtractStructureInternal(const JSONNode& val) {
  JSONStructureNode node;
  JSONStructure::ExtractStructure(val, node, false);
  return node;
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
  const auto structure = ExtractStructureInternal(*val);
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
      merged_desc.GetOrCreateChild(key.c_str(), key.length());
    JSONStructure::MergeNodes(merged_child, struct_child, ignores_case);
  }
}

static void MergeNodeVal(JSONStructureNode& merged,
                         const JSONStructureDescription& child_desc,
                         const bool node_initialized) {
  D_ASSERT(child_desc.type != LogicalTypeId::LIST &&
           child_desc.type != LogicalTypeId::STRUCT);
  auto& merged_desc = merged.GetOrCreateDescription(child_desc.type);
  if (merged_desc.type != LogicalTypeId::VARCHAR || !node_initialized ||
      merged.descriptions.size() != 1) {
    return;
  }
  // Sticky offset state across parallel auto-detect tasks
  merged_desc.timestamp_offset_state = MergeTimestampOffsetState(
    merged_desc.timestamp_offset_state, child_desc.timestamp_offset_state);
  if (merged_desc.timestamp_offset_state == TimestampOffsetState::MIXED) {
    merged_desc.candidate_types.clear();  // mixed offset/plain -> VARCHAR
    merged.initialized = true;
    return;
  }
  if (!merged.initialized) {
    merged_desc.candidate_types = child_desc.candidate_types;
  } else if (merged_desc.candidate_types.empty() !=
               child_desc.candidate_types
                 .empty()  // both empty or neither empty
             ||
             (!merged_desc.candidate_types.empty() &&
              merged_desc.candidate_types.back() !=
                child_desc.candidate_types.back())) {  // non-empty: check type
    merged_desc.candidate_types.clear();  // Not the same, default to VARCHAR
  }
  merged_desc.fitting_formats &= child_desc.fitting_formats;

  merged.initialized = true;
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
        MergeNodeVal(merged, child_desc, node.initialized);
        break;
    }
  }
}

static void AddDateLeaves(const JSONStructureNode& node,
                          DateFormatMap& formats) {
  StackDepth::Check();
  if (node.descriptions.size() != 1) {
    return;
  }
  const auto& desc = node.descriptions.front();
  if (!desc.candidate_types.empty()) {
    formats.AddLeaf(desc.candidate_types.back(), desc.fitting_formats);
  }
  for (const auto& child : desc.children) {
    AddDateLeaves(child, formats);
  }
}

void JSONStructure::PreferFittingFormats(const JSONStructureNode& node,
                                         DateFormatMap& formats) {
  AddDateLeaves(node, formats);
  formats.PreferFittingFormats();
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

      identifier_map_t<const LogicalType*> merged_child_types_map;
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
  D_ASSERT(node.descriptions.size() == 1);
  auto& desc = node.descriptions[0];
  JSONStructureNode merged;
  for (const auto& child : desc.children) {
    JSONStructure::MergeNodes(merged, child);
  }
  return JSONStructure::StructureToType(
    context, merged, max_depth, field_appearance_threshold,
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
  auto& desc = node.descriptions[0];
  if (desc.candidate_types.empty()) {
    return LogicalTypeId::VARCHAR;
  }
  return desc.candidate_types.back();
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

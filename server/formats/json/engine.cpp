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

#include "server/formats/json/engine.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <bit>
#include <cmath>

#include "absl/cleanup/cleanup.h"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/bits/csv_simd.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/json/raw_reader.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "server/formats/csv/reader/options.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {
namespace {

constexpr idx_t JSON_READ_BYTES = 8 * 1024 * 1024;
constexpr idx_t JSON_TAIL_BYTES = 64 * 1024;
constexpr idx_t JSON_PADDING = RowWindow::PADDING;
static_assert(JSON_PADDING >= JSONTreeParser::PADDING);

void SkipWhitespace(const char* data, idx_t& offset, idx_t size) {
  offset = JsonSkipSpace(data, size, offset);
}

const char* NextNewline(const char* ptr, idx_t size) {
  return const_char_ptr_cast(memchr(ptr, '\n', size));
}

idx_t JsonValueEnd(const char* data, idx_t size) {
  return *data == '"' ? JsonStringEnd(data, size)
                      : JsonContainerEnd(data, size);
}

const char* NextJSON(const char* ptr, idx_t size) {
  const char* const end = ptr + size;
  switch (*ptr) {
    case '{':
    case '[':
    case '"': {
      const auto value_end = JsonValueEnd(ptr, size);
      ptr = value_end == DConstants::INVALID_INDEX ? end : ptr + value_end;
      break;
    }
    default:
      while (ptr != end) {
        switch (*ptr++) {
          case ',':
          case ']':
            ptr--;
            break;
          default:
            continue;
        }
        break;
      }
  }
  return ptr == end ? nullptr : ptr;
}

bool SkipJSONValue(const char* data, idx_t size, idx_t& pos) {
  if (pos >= size) {
    return false;
  }
  if (data[pos] == '"' || data[pos] == '{' || data[pos] == '[') {
    const auto end = JsonValueEnd(data + pos, size - pos);
    if (end == DConstants::INVALID_INDEX) {
      return false;
    }
    pos += end;
    return true;
  }
  while (pos < size && data[pos] != ',' && data[pos] != '}' &&
         !IsJsonSpace(data[pos])) {
    pos++;
  }
  return true;
}

bool FindFeatureCollectionArray(const char* data, idx_t size,
                                idx_t& features_offset) {
  idx_t pos = 0;
  SkipWhitespace(data, pos, size);
  if (pos >= size || data[pos] != '{') {
    return false;
  }
  pos++;
  while (pos < size) {
    SkipWhitespace(data, pos, size);
    if (pos >= size || data[pos] == '}') {
      return false;
    }
    if (data[pos] == ',') {
      pos++;
      continue;
    }
    if (data[pos] != '"') {
      return false;
    }
    const auto key_end = JsonStringEnd(data + pos, size - pos);
    if (key_end == DConstants::INVALID_INDEX) {
      return false;
    }
    const auto key_start = pos + 1;
    const auto key_size = key_end - 2;
    pos += key_end;
    SkipWhitespace(data, pos, size);
    if (pos >= size || data[pos] != ':') {
      return false;
    }
    pos++;
    SkipWhitespace(data, pos, size);
    if (pos >= size) {
      return false;
    }
    if (key_size == 8 && memcmp(data + key_start, "features", 8) == 0) {
      if (data[pos] != '[') {
        return false;
      }
      features_offset = pos;
      return true;
    }
    if (key_size == 4 && memcmp(data + key_start, "type", 4) == 0) {
      static constexpr auto FEATURE_COLLECTION = "\"FeatureCollection\"";
      static constexpr idx_t FEATURE_COLLECTION_SIZE = 19;
      if (pos + FEATURE_COLLECTION_SIZE > size ||
          memcmp(data + pos, FEATURE_COLLECTION, FEATURE_COLLECTION_SIZE) !=
            0) {
        return false;
      }
    }
    if (!SkipJSONValue(data, size, pos)) {
      return false;
    }
  }
  return false;
}

bool IsEmptyOrRecordsArray(const JSONNode& array) {
  return array.size == 0 || array.First()->type == JSONValueType::OBJECT;
}

const char* UnitName(JSONFormat format) {
  return format == JSONFormat::NEWLINE_DELIMITED ? "line" : "record/value";
}

bool ParseJsonPath(const Value& key, std::vector<std::string>& path) {
  if (key.IsNull()) {
    return false;
  }
  std::string text;
  idx_t len;
  if (JSONReadFunctionData::CheckPath(key, text, len) !=
        JSONCommon::JSONPathType::REGULAR ||
      len == 0 || text[0] != '$') {
    return false;
  }
  for (auto& element : JSONCommon::ParsePathElements(text.c_str(), len)) {
    if (element.type != JSONPathElementType::KEY || element.key.empty()) {
      return false;
    }
    path.push_back(std::move(element.key));
  }
  return !path.empty();
}

bool ParseMemberName(const Value& key, std::vector<std::string>& path) {
  const auto& name = StringValue::Get(key);
  int64_t element;
  if (name.empty() || absl::SimpleAtoi(name, &element)) {
    return false;
  }
  path.push_back(name);
  return true;
}

bool PathOf(const Expression& expr, std::vector<std::string>& path,
            bool& text) {
  if (ExpressionFilter::IsSimpleFilterColumnRef(expr)) {
    return expr.GetReturnType().id() == LogicalTypeId::STRUCT;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  auto& children = function.GetChildren();
  const auto* key = children.size() != 2
                      ? nullptr
                      : BoundConstantExpression::TryGetNotNull(
                          *children[1], LogicalTypeId::VARCHAR);
  if (!key) {
    return false;
  }
  auto& name = function.Function().GetName();
  if (name == "struct_extract") {
    if (!PathOf(*children[0], path, text) || text) {
      return false;
    }
    const auto& field = StringValue::Get(*key);
    path.push_back(field);
    return absl::c_count_if(
             StructType::GetChildTypes(children[0]->GetReturnType()),
             [&](const auto& child) {
               return absl::EqualsIgnoreCase(child.first.GetIdentifierName(),
                                             field);
             }) == 1;
  }
  const bool is_member = name == "json_extract_path_text";
  if (!is_member && name != "json_extract_string" && name != "->>") {
    return false;
  }
  if (!ExpressionFilter::IsSimpleFilterColumnRef(*children[0]) ||
      !children[0]->GetReturnType().IsJSONType()) {
    return false;
  }
  text = true;
  return is_member ? ParseMemberName(*key, path) : ParseJsonPath(*key, path);
}

LogicalTypeId WalkLeaf(const LogicalType& type) {
  if (type.IsNamed()) {
    return LogicalTypeId::INVALID;
  }
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
      return LogicalTypeId::BIGINT;
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::VARCHAR:
      return type.id();
    default:
      return LogicalTypeId::INVALID;
  }
}

bool WalkLeafType(const LogicalType& type) {
  return WalkLeaf(type) != LogicalTypeId::INVALID;
}

void FinishWalk(JsonPathPredicate& predicate, const LogicalType& leaf_type) {
  predicate.leaf = WalkLeaf(leaf_type);
  D_ASSERT(predicate.leaf != LogicalTypeId::INVALID);
  if (predicate.leaf == LogicalTypeId::BIGINT) {
    predicate.lower = Value::MinimumValue(leaf_type).GetValue<int64_t>();
    predicate.upper = Value::MaximumValue(leaf_type).GetValue<int64_t>();
  }
  for (auto& constant : predicate.constants) {
    if (constant.IsNull()) {
      continue;
    }
    constant = constant.DefaultCastAs(LogicalType(predicate.leaf));
    switch (predicate.leaf) {
      case LogicalTypeId::VARCHAR:
        predicate.texts.push_back(StringValue::Get(constant));
        break;
      case LogicalTypeId::BOOLEAN:
        predicate.booleans.push_back(BooleanValue::Get(constant));
        break;
      case LogicalTypeId::BIGINT:
        predicate.integers.push_back(BigIntValue::Get(constant));
        break;
      default:
        predicate.reals.push_back(DoubleValue::Get(constant));
        break;
    }
  }
  predicate.never =
    predicate.check == JsonPathCheck::COMPARE &&
    (predicate.constants.empty() || predicate.constants[0].IsNull());
  if (predicate.check == JsonPathCheck::IN_LIST) {
    const auto less = [](const auto& left, const auto& right) {
      return LessThan::Operation(left, right);
    };
    absl::c_sort(predicate.integers, less);
    absl::c_sort(predicate.reals, less);
    absl::c_sort(predicate.booleans);
    absl::c_sort(
      predicate.texts, [](const std::string& left, const std::string& right) {
        return LessThan::Operation(
          string_t(left.data(), UnsafeNumericCast<uint32_t>(left.size())),
          string_t(right.data(), UnsafeNumericCast<uint32_t>(right.size())));
      });
  }
}

bool CollectWalk(const Expression& expr, idx_t column,
                 std::vector<JsonPathPredicate>& out) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION: {
      if (expr.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
        return false;
      }
      bool any = false;
      for (auto& child :
           downCast<BoundConjunctionExpression>(expr).GetChildren()) {
        any = CollectWalk(*child, column, out) || any;
      }
      return any;
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& op = downCast<BoundOperatorExpression>(expr);
      auto& children = op.GetChildren();
      const auto type = op.GetExpressionType();
      JsonPathPredicate predicate{column, {}, false, JsonPathCheck::IS_NULL};
      if (children.empty() ||
          !PathOf(*children[0], predicate.path, predicate.text) ||
          predicate.path.empty() ||
          !WalkLeafType(children[0]->GetReturnType())) {
        return false;
      }
      if (type == ExpressionType::OPERATOR_IS_NULL ||
          type == ExpressionType::OPERATOR_IS_NOT_NULL) {
        predicate.check = type == ExpressionType::OPERATOR_IS_NULL
                            ? JsonPathCheck::IS_NULL
                            : JsonPathCheck::IS_NOT_NULL;
      } else if (type == ExpressionType::COMPARE_IN) {
        predicate.check = JsonPathCheck::IN_LIST;
        for (idx_t i = 1; i < children.size(); i++) {
          const auto* value = BoundConstantExpression::TryGet(*children[i]);
          if (!value) {
            return false;
          }
          predicate.constants.push_back(*value);
        }
      } else {
        return false;
      }
      FinishWalk(predicate, children[0]->GetReturnType());
      out.push_back(std::move(predicate));
      return true;
    }
    case ExpressionClass::BOUND_FUNCTION: {
      auto& function = downCast<BoundFunctionExpression>(expr);
      if (!BoundComparisonExpression::IsComparison(function) ||
          ComparisonAcceptsNulls(function.GetExpressionType())) {
        return false;
      }
      const auto [input, constant, type] =
        BoundComparisonExpression::ConstantOnTheRight(function);
      const auto* value = BoundConstantExpression::TryGet(constant);
      if (!value || !WalkLeafType(input.GetReturnType())) {
        return false;
      }
      JsonPathPredicate predicate{
        column, {}, false, JsonPathCheck::COMPARE, type};
      if (!PathOf(input, predicate.path, predicate.text) ||
          predicate.path.empty()) {
        return false;
      }
      predicate.constants.push_back(*value);
      FinishWalk(predicate, input.GetReturnType());
      out.push_back(std::move(predicate));
      return true;
    }
    default:
      return false;
  }
}

template<typename T>
idx_t LeafConstantCount(const JsonPathPredicate& predicate) {
  if constexpr (std::is_same_v<T, string_t>) {
    return predicate.texts.size();
  } else if constexpr (std::is_same_v<T, bool>) {
    return predicate.booleans.size();
  } else if constexpr (std::is_same_v<T, int64_t>) {
    return predicate.integers.size();
  } else {
    return predicate.reals.size();
  }
}

template<typename T>
T LeafConstant(const JsonPathPredicate& predicate, idx_t index) {
  if constexpr (std::is_same_v<T, string_t>) {
    const auto& text = predicate.texts[index];
    return string_t(text.data(), UnsafeNumericCast<uint32_t>(text.size()));
  } else if constexpr (std::is_same_v<T, bool>) {
    return predicate.booleans[index] != 0;
  } else if constexpr (std::is_same_v<T, int64_t>) {
    return predicate.integers[index];
  } else {
    return predicate.reals[index];
  }
}

template<typename T>
bool CompareLeaf(const T& leaf, const JsonPathPredicate& predicate) {
  if (predicate.check == JsonPathCheck::IN_LIST) {
    const auto count = LeafConstantCount<T>(predicate);
    const auto index = irs::PartitionIndex(0, count, [&](size_t i) {
      return LessThan::Operation(LeafConstant<T>(predicate, i), leaf);
    });
    return index < count &&
           Equals::Operation(leaf, LeafConstant<T>(predicate, index));
  }
  if (predicate.never) {
    return false;
  }
  const T value = LeafConstant<T>(predicate, 0);
  switch (predicate.compare) {
    case ExpressionType::COMPARE_EQUAL:
      return Equals::Operation(leaf, value);
    case ExpressionType::COMPARE_NOTEQUAL:
      return NotEquals::Operation(leaf, value);
    case ExpressionType::COMPARE_LESSTHAN:
      return LessThan::Operation(leaf, value);
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return LessThanEquals::Operation(leaf, value);
    case ExpressionType::COMPARE_GREATERTHAN:
      return GreaterThan::Operation(leaf, value);
    default:
      return GreaterThanEquals::Operation(leaf, value);
  }
}

std::optional<bool> FollowsBrokenLine(const char* data, idx_t size,
                                      bool complete, JSONTreeParser& parser) {
  idx_t offset = 0;
  SkipWhitespace(data, offset, size);
  if (offset == size) {
    return complete ? std::optional<bool>(true) : std::nullopt;
  }
  const auto line_end = NextNewline(data + offset, size - offset);
  if (!line_end && !complete) {
    return std::nullopt;
  }
  JSONParseError error;
  const auto root = parser.Parse(
    data + offset, line_end ? line_end - data - offset : size - offset, error);
  return root && root->type == JSONValueType::OBJECT;
}

}  // namespace

bool JsonDetectFormat(const char* data, idx_t size, bool complete,
                      bool ignore_errors, JSONTreeParser& parser,
                      JSONFormat& format, JSONRecordType& record_type) {
  auto line_end = NextNewline(data, size);
  if (line_end) {
    idx_t line_size = line_end - data;
    SkipWhitespace(data, line_size, size);
    JSONParseError error;
    auto root = parser.Parse(data, line_size, error);
    if (root) {
      if (root->type == JSONValueType::ARRAY && line_size == size) {
        record_type = IsEmptyOrRecordsArray(*root) ? JSONRecordType::RECORDS
                                                   : JSONRecordType::VALUES;
        format = JSONFormat::ARRAY;
        return complete;
      }
      record_type = root->type == JSONValueType::OBJECT
                      ? JSONRecordType::RECORDS
                      : JSONRecordType::VALUES;
      format = JSONFormat::NEWLINE_DELIMITED;
      return true;
    }
  }
  const bool decided = complete || line_end;
  idx_t offset = 0;
  SkipWhitespace(data, offset, size);
  auto remaining = size - offset;
  if (remaining == 0 || data[offset] == '{') {
    record_type = JSONRecordType::RECORDS;
    JSONParseError error;
    idx_t read_size = 0;
    const auto record_end =
      ignore_errors ? NextNewline(data + offset, remaining) : nullptr;
    if (record_end &&
        !parser.ParsePrefix(data + offset, remaining, read_size, error)) {
      const auto by_line = FollowsBrokenLine(
        record_end, data + size - record_end, complete, parser);
      if (!by_line) {
        return false;
      }
      if (*by_line) {
        format = JSONFormat::NEWLINE_DELIMITED;
        return true;
      }
    }
    format = JSONFormat::UNSTRUCTURED;
    return complete || (decided && remaining > 0);
  }
  if (data[offset] != '[') {
    record_type = JSONRecordType::VALUES;
    format = JSONFormat::UNSTRUCTURED;
    return decided;
  }
  JSONParseError error;
  idx_t read_size = 0;
  auto root = parser.ParsePrefix(data + offset, remaining, read_size, error);
  if (root) {
    offset += read_size;
    SkipWhitespace(data, offset, size);
    if (offset != size) {
      record_type = JSONRecordType::VALUES;
      format = JSONFormat::UNSTRUCTURED;
      return decided;
    }
    record_type = IsEmptyOrRecordsArray(*root) ? JSONRecordType::RECORDS
                                               : JSONRecordType::VALUES;
    format = JSONFormat::ARRAY;
    return complete;
  }
  offset++;
  SkipWhitespace(data, offset, size);
  record_type = offset == size || data[offset] == '{' ? JSONRecordType::RECORDS
                                                      : JSONRecordType::VALUES;
  format = JSONFormat::ARRAY;
  return complete;
}

static std::shared_ptr<CSVBufferManager> OpenJsonFile(
  ClientContext& context, const OpenFileInfo& file,
  FileCompressionType compression) {
  CSVReaderOptions options;
  options.compression = std::move(compression);
  return CSVBufferManager::Open(context, options, file);
}

JsonSource::JsonSource(ClientContext& context, const OpenFileInfo& file_p,
                       FileCompressionType compression)
  : ScanFile(context, file_p,
             OpenJsonFile(context, file_p, std::move(compression))) {}

JsonScanGlobal::JsonScanGlobal(ClientContext& context_p,
                               const JSONScanData& bind_p,
                               std::shared_ptr<JsonSource> source_p,
                               JsonScanColumns columns_p, bool parallel)
  : context(context_p),
    bind(bind_p),
    options(bind_p.options),
    source(std::move(source_p)),
    columns(std::move(columns_p)),
    read_flags(bind_p.options.strict ? JSONCommon::STRICT_READ_FLAG
                                     : JSONCommon::READ_FLAG) {
  if (options.utf8_validation != Utf8Validation::STRICT_UTF8) {
    read_flags = read_flags | JSONReadFlags::ALLOW_INVALID_UNICODE;
  }
  for (auto& type : columns.types) {
    if (JSONTransform::ReadsRawNumbers(type)) {
      read_flags = read_flags | JSONReadFlags::NUMBER_AS_RAW;
      break;
    }
  }
  format = options.format;
  source->Rewind();
  if (format == JSONFormat::AUTO_DETECT) {
    Detect();
  }
  idx_t range_bytes = DConstants::INVALID_INDEX;
  const bool split_values = (format == JSONFormat::ARRAY && !features_prefix) ||
                            format == JSONFormat::UNSTRUCTURED;
  stream_bytes = RowInput::StreamBytes(source->HostStream());
  if (format == JSONFormat::NEWLINE_DELIMITED && parallel && source->Stream()) {
    range_bytes = stream_bytes;
  } else if ((format == JSONFormat::NEWLINE_DELIMITED || split_values) &&
             parallel && !source->Stream()) {
    range_bytes = RowRanges::RangeBytes(source->Size(),
                                        TaskScheduler::QueryThreads(context));
  }
  ranges =
    std::make_unique<RowRanges>(BufferAllocator::Get(context), source->Rows(),
                                0, source->Size(), range_bytes);
  ranges->path = source->Path();
  parallel_values = split_values && ranges->RangeCount() > 1;
  if (parallel_values) {
    JsonRangeStart first;
    if (format == JSONFormat::UNSTRUCTURED) {
      first.origin = JsonRangeOrigin::OUTSIDE;
    }
    chain.Assign(ranges->RangeCount(), first);
  }
  validate_only =
    options.type == JSONScanType::READ_JSON_OBJECTS ||
    (columns.names.empty() && options.type == JSONScanType::READ_JSON);
  PlanDirect();
}

void JsonScanGlobal::PlanDirect() {
  direct = options.type == JSONScanType::READ_JSON && !columns.names.empty();
  if (!direct) {
    return;
  }
  const idx_t column_count = columns.names.size();
  features = !columns.feature_columns.empty();
  filtered.assign(column_count, false);
  for (auto& filter : columns.filters) {
    if (filter.name.IsValid()) {
      filtered[filter.name.GetIndex()] = true;
    }
  }
  pass_skips.assign(3 * column_count, false);
  for (idx_t i = 0; i < column_count; i++) {
    pass_skips[static_cast<idx_t>(JsonDirectPass::FILTERS) * column_count + i] =
      !filtered[i];
    pass_skips[static_cast<idx_t>(JsonDirectPass::OTHERS) * column_count + i] =
      filtered[i];
  }
  key_names.resize(column_count);
  for (idx_t i = 0; i < column_count; i++) {
    const auto position = columns.column_indices[i].GetPrimaryIndex();
    if (features) {
      const auto& feature = columns.feature_columns[i];
      key_names[i] = feature.key;
      (feature.from_properties ? property_keys : keys)
        .Add(feature.key, position, i);
      has_properties = has_properties || feature.from_properties;
    } else {
      key_names[i] = columns.names[i];
      keys.Add(columns.names[i], position, i);
    }
  }
  if (bind.names_differ_only_in_case) {
    for (idx_t i = 0; i < bind.key_names.size(); i++) {
      if (features) {
        const auto& feature = bind.feature_columns[i];
        (feature.from_properties ? property_keys : keys)
          .AddUnread(feature.key, i);
      } else {
        keys.AddUnread(bind.key_names[i], i);
      }
    }
  }
  walked.assign(column_count, false);
  if (options.record_type == JSONRecordType::RECORDS && !features) {
    for (auto& filter : columns.filters) {
      if (!filter.name.IsValid()) {
        continue;
      }
      auto& expression_filter =
        ExpressionFilter::GetExpressionFilter(filter.filter.get(), "read_json");
      if (CollectWalk(*expression_filter.expr, filter.name.GetIndex(), walk)) {
        walked[filter.name.GetIndex()] = true;
      }
    }
  }
  column_walk.assign(column_count, std::vector<idx_t>());
  walk_steps.resize(walk.size());
  for (idx_t i = 0; i < walk.size(); i++) {
    column_walk[walk[i].column].push_back(i);
    irs::containers::ReserveMore(walk_steps[i], walk[i].path.size());
    for (const auto& key : walk[i].path) {
      walk_steps[i].push_back(JSONPathStep::Key(key, !walk[i].text));
    }
  }
  JsonPlanOptions plan;
  plan.rendering = options.rendering != ValueRendering::NATIVE;
  plan.names_differ_only_in_case = bind.names_differ_only_in_case;
  plan.date_format_map = columns.transform_options.date_format_map;
  const optional_ptr<const JSONStructureNode> sampled =
    plan.date_format_map ? plan.date_format_map->sampled.get() : nullptr;
  column_nodes.assign(column_count, DConstants::INVALID_INDEX);
  for (idx_t i = 0; i < column_count; i++) {
    const auto index =
      columns.column_indices.empty() ? nullptr : &columns.column_indices[i];
    auto value = sampled;
    if (value && options.record_type != JSONRecordType::VALUES) {
      if (features && columns.feature_columns[i].from_properties) {
        value = value->Member("properties");
      }
      value = value ? value->Member(key_names[i]) : nullptr;
    }
    column_nodes[i] = PlanJsonNode(nodes, columns.types[i], index, plan, value);
  }
}

bool JsonWalkPushdown(const Expression& expr) {
  std::vector<JsonPathPredicate> predicates;
  if (!CollectWalk(expr, 0, predicates)) {
    return false;
  }
  for (auto& predicate : predicates) {
    if (!predicate.text) {
      return false;
    }
  }
  return expr.GetExpressionClass() != ExpressionClass::BOUND_CONJUNCTION;
}

void JsonScanGlobal::Detect() {
  const idx_t limit = std::min(options.maximum_object_size * 2, source->Size());
  auto& allocator = BufferAllocator::Get(context);
  JSONTreeParser parser(read_flags, allocator);
  parser.SetUtf8Replacement(Utf8Replacement(options.utf8_validation));
  idx_t want = std::min(RowWindow::PIECE, limit);
  auto detect = allocator.Allocate(want + JSON_PADDING);
  idx_t read = 0;
  while (true) {
    auto data = char_ptr_cast(detect.get());
    read += source->Rows().ReadFully(data + read, want - read, read);
    if (read == 0) {
      format = JSONFormat::NEWLINE_DELIMITED;
      return;
    }
    const bool complete = read < want || want == limit;
    idx_t features_offset;
    if (options.geojson.value_or(false) &&
        FindFeatureCollectionArray(data, read, features_offset)) {
      features_prefix = true;
      format = JSONFormat::ARRAY;
      return;
    }
    JSONRecordType record_type;
    if ((complete || !options.geojson.value_or(false)) &&
        JsonDetectFormat(data, read, complete, options.ignore_errors, parser,
                         format, record_type)) {
      return;
    }
    want = format == JSONFormat::ARRAY ? limit : std::min(want * 2, limit);
    detect.Reallocate(want + JSON_PADDING);
  }
}

idx_t JsonScanGlobal::MaxThreads() const {
  if (ranges->Intake() && bind.max_threads.IsValid()) {
    return bind.max_threads.GetIndex();
  }
  return ranges->MaxThreads(context);
}

void JsonScanGlobal::Publish(idx_t range, JsonRangeOrigin origin,
                             const JsonRangeEntry& entry) {
  chain.Publish(range, static_cast<uint8_t>(origin), entry,
                ranges->RangeCount());
}

JsonRangeStart JsonScanGlobal::StartState(idx_t range) {
  return chain.StartState(
    range, ranges->RangeCount(),
    [&](idx_t missing, const JsonRangeStart& start) {
      RowBytes bytes;
      const idx_t begin = ranges->RangeBegin(missing);
      ranges->ReadInto(bytes, begin, ranges->RangeEnd(missing) - begin);
      return JsonRangeTransfer(bytes.data, bytes.size, start.origin,
                               missing == 0);
    });
}

bool JsonScanGlobal::Claim(idx_t& unit, idx_t& begin) {
  if (errors.Failed()) {
    return false;
  }
  if (!ranges->Claim(unit)) {
    return false;
  }
  begin = ranges->RangeBegin(unit, std::numeric_limits<idx_t>::max());
  return true;
}

static void ThrowJsonError(const std::string& message, idx_t line) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
    ERR_MSG(absl::StrReplaceAll(message, {{"{line}", absl::StrCat(line)}})));
}

void JsonScanGlobal::Finish(idx_t unit, idx_t records) {
  ranges->Finish(unit);
  errors.Finish(unit, records, ThrowJsonError);
}

void JsonScanGlobal::AddError(idx_t unit, idx_t record, std::string message) {
  errors.Fail(unit, record, std::move(message), ThrowJsonError);
}

void JsonScanGlobal::ThrowObjectSizeError(idx_t object_size) const {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("\"maximum_object_size\" of ", options.maximum_object_size,
            " bytes exceeded while reading file \"", source->Path(), "\" (>",
            object_size, " bytes).\n Try increasing \"maximum_object_size\"."));
}

JsonScan::JsonScan(JsonScanGlobal& global_p)
  : global(global_p),
    options(global_p.options),
    window(*global_p.ranges),
    arena(BufferAllocator::Get(global_p.context)),
    parser(global_p.read_flags, BufferAllocator::Get(global_p.context)),
    writer(JSONCommon::WRITE_FLAG),
    transform_options(global_p.columns.transform_options),
    direct_memory(BufferAllocator::Get(global_p.context)),
    decoder(global_p.nodes, transform_options, parser, writer) {
  transform_options.parameters.context = &global.context;
  parser.SetUtf8Replacement(Utf8Replacement(options.utf8_validation));
  pushed_filters.Initialize(global.context, global.columns.filter_set);
  if (global.direct) {
    direct_parser.set_allocator(&direct_memory.callbacks);
    walk_parser.set_allocator(&direct_memory.callbacks);
    candidates.Initialize(STANDARD_VECTOR_SIZE);
    direct_found.Resize(global.columns.names.size());
  }
  walk_trees.resize(global.column_walk.size());
  for (idx_t column = 0; column < global.column_walk.size(); column++) {
    const auto& predicates = global.column_walk[column];
    auto& trees = walk_trees[column];
    for (idx_t path = 0; path < predicates.size(); path++) {
      const auto& path_steps = global.walk_steps[predicates[path]];
      bool added = false;
      for (auto& walk : trees) {
        if (walk.tree.Add(path_steps, walk.predicates.size())) {
          walk.predicates.push_back(path);
          added = true;
          break;
        }
      }
      if (!added) {
        trees.emplace_back();
        trees.back().tree.Add(path_steps, 0);
        trees.back().predicates.push_back(path);
      }
    }
    walk_leaves.resize(std::max<idx_t>(walk_leaves.size(), predicates.size()));
  }
}

JsonScan::~JsonScan() {
  if (claimed && !loaded && global.ranges->Intake()) {
    global.ranges->FailIntake();
  }
}

bool JsonScan::Park(TableFunctionInput& input) {
  return claimed && !loaded && !intake && global.ranges->Intake() &&
         global.ranges->Park(unit, input);
}

bool JsonScan::Claim() {
  claimed = false;
  done = false;
  stopped = false;
  unit_records = 0;
  if (!global.Claim(unit, begin)) {
    return false;
  }
  loaded = false;
  claimed = true;
  return true;
}

void JsonScan::Load(optional_ptr<TableFunctionInput> input) {
  auto& ranges = *global.ranges;
  if (ranges.Intake()) {
    if (!intake) {
      intake.emplace(window);
      if (!intake->Read(unit, global.stream_bytes)) {
        intake.reset();
        claimed = false;
        return;
      }
    }
    const auto turn = intake->Claim(input);
    if (turn == RowTurn::PARKED) {
      return;
    }
    absl::Cleanup done_intake = [this] { intake.reset(); };
    if (turn == RowTurn::ENDED) {
      claimed = false;
      return;
    }
    const auto& claim = intake->claim;
    begin = claim.begin;
    first = begin == 0;
    data = window.bytes->data;
    size = window.bytes->size;
    file_offset = window.bytes->offset;
    cursor = begin - file_offset;
    count = 0;
    RowSearch search;
    search.searched_to = claim.resumed ? claim.search.searched_to : begin;
    limit = CutRecords(search.searched_to);
    if (limit == DConstants::INVALID_INDEX) {
      intake->CarryOn(search);
      global.Finish(unit, 0);
      claimed = false;
      return;
    }
    intake->Cut(limit);
    Begin();
    return;
  }
  first = begin == 0;
  limit = ranges.RangeEnd(unit, std::numeric_limits<idx_t>::max());
  if (global.parallel_values) {
    LoadValueRange();
    Begin();
    return;
  }
  const idx_t from = first ? 0 : begin - 1;
  window.Start(from, !sample);
  file_offset = from;
  cursor = 0;
  count = 0;
  ReadWindow(from, std::min(limit - from, JSON_READ_BYTES));
  if (!first) {
    while (true) {
      auto newline = NextNewline(data + cursor, size - cursor);
      if (newline) {
        cursor = NumericCast<idx_t>(newline - data) + 1;
        break;
      }
      cursor = size;
      if (file_offset + size >= limit || !ReadMore()) {
        done = true;
        break;
      }
    }
  }
  Begin();
}

void JsonScan::LoadValueRange() {
  auto& ranges = *global.ranges;
  const bool array = global.format == JSONFormat::ARRAY;
  const bool publish = unit + 1 < ranges.RangeCount();
  window.Start(begin, !sample);
  file_offset = begin;
  cursor = 0;
  count = 0;
  idx_t span;
  const auto load = [&] {
    ReadWindow(begin, limit - begin);
    while (file_offset + size < limit && ReadMore()) {
    }
    span = std::min(size, limit - file_offset);
    if (publish && first && array) {
      global.Publish(
        unit, JsonRangeOrigin::BEFORE_ARRAY,
        JsonRangeTransfer(data, span, JsonRangeOrigin::BEFORE_ARRAY, true));
    } else if (publish) {
      JsonRangeEntry outside;
      JsonRangeEntry string;
      JsonRangeTransfers(data, span, outside, string);
      global.Publish(unit, JsonRangeOrigin::OUTSIDE, outside);
      global.Publish(unit, JsonRangeOrigin::STRING, string);
    }
  };
  if (publish) {
    global.chain.Speculate(unit, load);
  } else {
    load();
  }
  if (first) {
    return;
  }
  const auto start = global.StartState(unit);
  const idx_t found = array ? JsonArraySeparator(data, span, start)
                            : JsonValueStart(data, span, start);
  if (found == DConstants::INVALID_INDEX) {
    cursor = span;
    done = true;
  } else {
    cursor = array ? found + 1 : found;
    after_comma = array;
  }
}

void JsonScan::Begin() {
  if (first) {
    after_comma = false;
    Fill(3);
    cursor += StringUtil::ByteOrderMarkSize(
      std::string_view(data, size).substr(cursor));
    if (global.format == JSONFormat::ARRAY) {
      SkipArrayStart();
    }
  }
  line_start = file_offset + cursor;
  loaded = true;
}

bool JsonScan::ReadMore(bool may_idle) {
  if (Last()) {
    return false;
  }
  if (may_idle && window.Waits()) {
    idle = true;
    return false;
  }
  const idx_t keep = count != 0 ? std::min(starts[0], cursor) : cursor;
  if (may_idle && window.Stitches(file_offset + keep)) {
    idle = true;
    return false;
  }
  const idx_t rest = limit > window.read_to
                       ? std::min(limit - window.read_to, JSON_READ_BYTES)
                       : JSON_TAIL_BYTES;
  return ReadWindow(file_offset + keep, std::max(rest, size - cursor));
}

bool JsonScan::ReadWindow(idx_t keep, idx_t piece) {
  const idx_t before = window.read_to;
  window.Read(keep, piece);
  auto& bytes = *window.bytes;
  const idx_t shift = bytes.offset - file_offset;
  data = bytes.data;
  size = bytes.size;
  file_offset = bytes.offset;
  if (shift != 0) {
    cursor -= shift;
    for (idx_t i = 0; i < count; i++) {
      starts[i] -= shift;
    }
  }
  if (!global.source->Stream()) {
    global.source->Consume(window.read_to - before);
  }
  return window.read_to != before;
}

idx_t JsonScan::CutRecords(idx_t& searched_to) {
  const idx_t from = std::max(searched_to, begin);
  const idx_t end = window.Parted() ? window.PartsEnd() : file_offset + size;
  idx_t last = DConstants::INVALID_INDEX;
  if (window.Parted()) {
    last = window.FindLast('\n', from);
  } else {
    const auto found =
      FindLast(std::string_view(data + (from - file_offset), end - from), '\n');
    if (found != std::string_view::npos) {
      last = from + found;
    }
  }
  if (last != DConstants::INVALID_INDEX) {
    return last + 1;
  }
  if (end >= global.ranges->Size()) {
    return end;
  }
  const idx_t record = end - begin;
  if (record > options.maximum_object_size) {
    global.ThrowObjectSizeError(record);
  }
  searched_to = end;
  return DConstants::INVALID_INDEX;
}

void JsonScan::Fill(idx_t bytes) {
  while (size - cursor < bytes && ReadMore()) {
  }
}

void JsonScan::SkipBlank() {
  while (true) {
    SkipWhitespace(data, cursor, size);
    if (cursor < size || !ReadMore()) {
      return;
    }
  }
}

void JsonScan::SkipArrayStart() {
  SkipBlank();
  if (cursor == size) {
    return;
  }
  if (global.features_prefix) {
    Fill(global.BufferCapacity());
    idx_t features_offset;
    if (!FindFeatureCollectionArray(data + cursor, size - cursor,
                                    features_offset)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Expected a GeoJSON FeatureCollection in file \"",
                              global.source->Path(), "\""));
    }
    cursor += features_offset;
  }
  if (data[cursor] != '[') {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG(
        "Expected top-level JSON array with format='array', but first "
        "character is '",
        std::string_view(data + cursor, 1), "' in file \"",
        global.source->Path(),
        "\".\n Try setting format='auto' or format='newline_delimited'."));
  }
  cursor++;
  SkipBlank();
  if (cursor >= size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Missing closing brace ']' in JSON array with "
                            "format='array' in file \"",
                            global.source->Path(), "\""));
  }
  if (data[cursor] == ']') {
    cursor++;
    SkipBlank();
    if (cursor != size && !global.features_prefix) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Empty array with trailing data when parsing "
                              "JSON array with format='array' in file \"",
                              global.source->Path(), "\""));
    }
    cursor = size;
    done = true;
  }
}

bool JsonScan::FrameRecord(idx_t& record_end, bool may_idle) {
  while (true) {
    const idx_t remaining = size - cursor;
    const char* start = data + cursor;
    const char* end = remaining == 0 ? nullptr
                      : global.format == JSONFormat::NEWLINE_DELIMITED
                        ? NextNewline(start, remaining)
                        : NextJSON(start, remaining);
    if (end) {
      record_end = NumericCast<idx_t>(end - data);
      return true;
    }
    if (Last()) {
      record_end = size;
      return remaining != 0;
    }
    if (remaining > options.maximum_object_size) {
      global.ThrowObjectSizeError(remaining);
    }
    if (!ReadMore(may_idle)) {
      if (idle) {
        return false;
      }
      record_end = size;
      return remaining != 0;
    }
  }
}

void JsonScan::SkipSpace(bool may_idle) {
  while (true) {
    while (cursor < size && IsJsonSpace(data[cursor])) {
      if (data[cursor++] == '\n') {
        line_start = file_offset + cursor;
        if (line_start >= limit &&
            global.format == JSONFormat::NEWLINE_DELIMITED) {
          return;
        }
      }
    }
    if (cursor < size || !ReadMore(may_idle)) {
      return;
    }
  }
}

bool JsonScan::EndArray() {
  if (cursor >= size || data[cursor] != ']') {
    return false;
  }
  after_comma = false;
  if (global.features_prefix) {
    cursor = size;
    done = true;
    return true;
  }
  if (global.parallel_values) {
    limit = std::numeric_limits<idx_t>::max();
  }
  cursor++;
  return true;
}

bool JsonScan::EndArrayAfterComma() {
  return HasFlag(global.read_flags, JSONReadFlags::ALLOW_TRAILING_COMMAS) &&
         EndArray();
}

bool JsonScan::AfterArrayRecord(idx_t record_size) {
  SkipSpace();
  if (cursor < size && data[cursor] == ',') {
    if (global.parallel_values && file_offset + cursor >= limit) {
      done = true;
      return true;
    }
    cursor++;
    after_comma = true;
    return true;
  }
  if (EndArray()) {
    return true;
  }
  JSONParseError error;
  error.has_error = true;
  error.message = "unexpected character";
  error.position = record_size;
  ParseError(unit_records, error, "");
  return false;
}

void JsonScan::ResetBatch() {
  count = 0;
  batch_bytes = 0;
  arena.Reset();
  parser.Clear();
}

bool JsonScan::NextRecords() {
  ResetBatch();
  idle = false;
  const idx_t batch_start = file_offset + cursor;
  while (count < STANDARD_VECTOR_SIZE && !done) {
    SkipSpace(count != 0);
    if (idle) {
      break;
    }
    if (after_comma && cursor < size && data[cursor] == ']' &&
        EndArrayAfterComma()) {
      continue;
    }
    if ((line_start >= limit &&
         global.format == JSONFormat::NEWLINE_DELIMITED) ||
        cursor == size ||
        (global.parallel_values && global.format == JSONFormat::UNSTRUCTURED &&
         file_offset + cursor >= limit)) {
      done = true;
      break;
    }
    idx_t record_end;
    if (!FrameRecord(record_end, count != 0)) {
      done = !idle;
      break;
    }
    const idx_t begin = cursor;
    const idx_t json_size = record_end - begin;
    const bool parsed =
      sample ? ParseSampled(begin, json_size)
             : global.direct || Parse(count, unit_records, data + begin,
                                      json_size, size + JSON_PADDING - begin);
    if (!parsed) {
      stopped = true;
      return false;
    }
    lengths[count] = json_size;
    starts[count] = begin;
    sizes[count] =
      TrimJSONToken(std::string_view(data + begin, json_size)).size();
    count++;
    unit_records++;
    cursor = record_end;
    if (global.format == JSONFormat::ARRAY && !AfterArrayRecord(json_size)) {
      stopped = true;
      return false;
    }
  }
  if (sample && count != 0) {
    SkipSpace(true);
  }
  batch_bytes = file_offset + cursor - batch_start;
  return count != 0;
}

bool JsonScan::ParseBatch() {
  parser.Clear();
  for (idx_t i = 0; i < count; i++) {
    if (!Parse(i, unit_records - count + i, data + starts[i], lengths[i],
               size + JSON_PADDING - starts[i])) {
      stopped = true;
      return false;
    }
  }
  return true;
}

bool JsonScan::Parse(idx_t index, idx_t record, const char* json, idx_t len,
                     idx_t readable) {
  JSONParseError error;
  if (global.validate_only && !sample) {
    if (parser.Validate(json, len, readable, error)) {
      roots[index] = 0;
      return true;
    }
  } else {
    auto root = parser.ParseAppend(json, len, readable, error);
    if (root.IsValid()) {
      roots[index] = root.GetIndex();
      return true;
    }
  }
  if (!IgnoreParseError(record, error)) {
    return false;
  }
  roots[index] = DConstants::INVALID_INDEX;
  return true;
}

bool JsonScan::ParseSampled(idx_t begin, idx_t json_size) {
  const char* const json = data + begin;
  const idx_t readable = size + JSON_PADDING - begin;
  if (sample->Full()) {
    JSONParseError error;
    return parser.Validate(json, json_size, readable, error) ||
           IgnoreParseError(unit_records, error);
  }
  if (sample->Add(json, json_size, readable, file_offset + begin)) {
    return true;
  }
  if (!Parse(count, unit_records, json, json_size, readable)) {
    return false;
  }
  if (roots[count] != DConstants::INVALID_INDEX) {
    sample->Add(*parser.Node(roots[count]));
  }
  return true;
}

bool JsonScan::IgnoreParseError(idx_t record, const JSONParseError& error) {
  bool can_ignore = options.ignore_errors;
  std::string extra;
  if (global.format != JSONFormat::NEWLINE_DELIMITED) {
    can_ignore = false;
    extra = options.ignore_errors ? "Parse errors cannot be ignored for JSON "
                                    "formats other than 'newline_delimited'"
                                  : "";
  }
  if (!can_ignore) {
    if (extra.empty() &&
        (error.message == "unexpected end of data" ||
         error.message == "unexpected content after document")) {
      extra = "Try auto-detecting the JSON format";
    }
    ParseError(record, error, extra);
    return false;
  }
  return true;
}

void JsonScan::ParseError(idx_t record, const JSONParseError& error,
                          const std::string& extra) {
  global.AddError(
    unit, record,
    absl::StrCat("Malformed JSON in file \"", global.source->Path(),
                 "\", at byte ", error.position + 1, " in ",
                 UnitName(global.format), " {line}: ", error.message,
                 extra.empty() ? "." : ". ", extra));
  stopped = true;
}

void JsonScan::TransformError(idx_t record, const std::string& message) {
  global.AddError(
    unit, record,
    absl::StrCat("JSON transform error in file \"", global.source->Path(),
                 "\", in ", UnitName(global.format), " {line}: ", message));
  stopped = true;
}

idx_t JsonScan::Scan(DataChunk& output,
                     optional_ptr<TableFunctionInput> input) {
  absl::Cleanup fail = [&] { global.ranges->FailIntake(); };
  const idx_t rows = ScanUnit(output, input);
  std::move(fail).Cancel();
  return rows;
}

idx_t JsonScan::ScanUnit(DataChunk& output,
                         optional_ptr<TableFunctionInput> input) {
  output.Reset();
  if (claimed && !loaded) {
    Load(input);
    if (!loaded) {
      return 0;
    }
  }
  while (claimed && !stopped) {
    if (!NextRecords()) {
      if (!stopped) {
        window.DropParts();
        global.Finish(unit, unit_records);
        claimed = false;
      }
      return 0;
    }
    const auto rows = options.type == JSONScanType::READ_JSON_OBJECTS
                        ? DecodeObjects(output, count)
                        : Decode(output, count);
    if (stopped) {
      return 0;
    }
    if (rows != 0) {
      return rows;
    }
    output.Reset();
  }
  return 0;
}

void JsonScan::HoldWindow(Vector& vector) {
  StringVector::AddAuxiliaryData(
    vector, std::make_unique<RowBytesHolder>(window.bytes));
  if (direct_base != data) {
    StringVector::AddAuxiliaryData(
      vector, std::make_unique<RowBytesHolder>(direct_clean));
  }
}

idx_t JsonScan::Sample(JSONStructureSample& sample_p, idx_t& bytes) {
  sample = sample_p;
  if (!claimed && !Claim()) {
    return 0;
  }
  if (!loaded) {
    Load();
  }
  if (!claimed || stopped || !NextRecords()) {
    return 0;
  }
  sample->JudgeTexts(data, file_offset);
  bytes = batch_bytes;
  return count;
}

void JsonScan::FillRowNumbers(DataChunk& output, idx_t rows) {
  if (global.columns.file_row_number == DConstants::INVALID_INDEX) {
    return;
  }
  auto numbers = FlatVector::Writer<int64_t>(
    output.data[global.columns.file_row_number], rows);
  for (idx_t i = 0; i < rows; i++) {
    numbers.WriteValue(NumericCast<int64_t>(file_offset + starts[i]));
  }
}

idx_t JsonScan::ApplyFilters(DataChunk& output, idx_t rows,
                             bool filtered_columns_only,
                             optional_idx candidate_count) {
  for (auto& filter : global.columns.filters) {
    FlatVector::SetSize(output.data[filter.output_column], count_t(rows));
  }
  const bool narrowed =
    candidate_count.IsValid() && candidate_count.GetIndex() != rows;
  const auto approved = narrowed
                          ? pushed_filters.Scan(output, rows, &candidates,
                                                candidate_count.GetIndex())
                          : pushed_filters.Scan(output, rows);
  if (approved != rows && !filtered_columns_only) {
    pushed_filters.SliceRest(output, approved);
  }
  return approved;
}

static bool WalkLeafFits(const JSONPathLeaf& leaf,
                         const JsonPathPredicate& predicate) {
  switch (predicate.leaf) {
    case LogicalTypeId::VARCHAR:
      return leaf.kind == JSONPathLeafKind::STRING;
    case LogicalTypeId::BOOLEAN:
      return leaf.kind == JSONPathLeafKind::BOOLEAN;
    case LogicalTypeId::BIGINT:
      return leaf.kind == JSONPathLeafKind::NUMBER && leaf.integral &&
             leaf.integer >= predicate.lower && leaf.integer <= predicate.upper;
    default:
      return leaf.kind == JSONPathLeafKind::NUMBER;
  }
}

bool JsonScan::WalkRejects(idx_t column,
                           simdjson::ondemand::document& document) {
  const auto& predicates = global.column_walk[column];
  auto& trees = walk_trees[column];
  for (idx_t i = 0; i < trees.size(); i++) {
    if (i > 0) {
      document.rewind();
    }
    const auto& walk = trees[i];
    if (JSONReader::Match<JSONPathOutput::LEAF>(parser, document, walk.tree,
                                                walk_matches)) {
      return false;
    }
    for (idx_t path = 0; path < walk.predicates.size(); path++) {
      walk_leaves[walk.predicates[path]] = walk_matches.values[path];
    }
  }
  for (idx_t path = 0; path < predicates.size(); path++) {
    const auto& predicate = global.walk[predicates[path]];
    const auto& leaf = walk_leaves[path];
    const bool null = leaf.kind == JSONPathLeafKind::MISSING;
    if (!null && !WalkLeafFits(leaf, predicate)) {
      return false;
    }
    const auto text_leaf = leaf.text;
    const bool bool_leaf = leaf.boolean;
    const int64_t integer_leaf = leaf.integer;
    const double double_leaf = leaf.real;
    switch (predicate.check) {
      case JsonPathCheck::IS_NULL:
        if (!null) {
          return true;
        }
        break;
      case JsonPathCheck::IS_NOT_NULL:
        if (null) {
          return true;
        }
        break;
      default: {
        if (null) {
          return true;
        }
        const auto kept = [&] -> bool {
          switch (predicate.leaf) {
            case LogicalTypeId::VARCHAR:
              return CompareLeaf(
                string_t(text_leaf.data(),
                         UnsafeNumericCast<uint32_t>(text_leaf.size())),
                predicate);
            case LogicalTypeId::BOOLEAN:
              return CompareLeaf(bool_leaf, predicate);
            case LogicalTypeId::BIGINT:
              return CompareLeaf(integer_leaf, predicate);
            default:
              return CompareLeaf(double_leaf, predicate);
          }
        }();
        if (!kept) {
          return true;
        }
        break;
      }
    }
  }
  return false;
}

void JsonScan::RecordSpan(idx_t record, const char*& json, idx_t& len,
                          idx_t& readable) const {
  if (options.record_type == JSONRecordType::VALUES) {
    const idx_t begin = wrapped_starts[record];
    if (begin == DConstants::INVALID_INDEX) {
      json = data + starts[record];
      len = lengths[record];
      readable = size + JSON_PADDING - starts[record];
      return;
    }
    json = direct_base + begin;
    len = lengths[record] + 2;
    readable = direct_size + JSON_PADDING - begin;
    return;
  }
  const idx_t begin = starts[record] - direct_offset;
  json = direct_base + begin;
  len = lengths[record];
  readable = direct_size + JSON_PADDING - begin;
}

JsonRecordResult JsonScan::DecodeStatus(JsonDecodeStatus status) {
  switch (status) {
    case JsonDecodeStatus::DECODED:
      return JsonRecordResult::DECODED;
    case JsonDecodeStatus::CONVERSION:
      return JsonRecordResult::CONVERSION;
    default:
      return JsonRecordResult::SYNTAX;
  }
}

JsonRecordResult JsonScan::NonObjectRecord(const char* json, idx_t len,
                                           idx_t readable, idx_t row,
                                           JsonDirectPass pass,
                                           std::span<Vector* const> vectors) {
  JSONParseError error;
  if (!parser.Validate(json, len, readable, error)) {
    return JsonRecordResult::SYNTAX;
  }
  NullRow(row, pass, vectors);
  if (pass == JsonDirectPass::OTHERS || !transform_options.strict_cast) {
    return JsonRecordResult::DECODED;
  }
  auto node = decoder.ErrorNode(std::string_view(json, len));
  if (!node || node->type == JSONValueType::JSON_NULL) {
    return JsonRecordResult::DECODED;
  }
  decoder.Fail(absl::StrCat("Expected OBJECT, but got ",
                            JSONCommon::ValTypeToString(*node), ": ",
                            JSONCommon::ValToString(*node, 50)));
  return DecodeStatus(decoder.Failure());
}

JsonRecordResult JsonScan::DirectProperties(simdjson::ondemand::value& value,
                                            idx_t row, JsonDirectPass pass,
                                            std::span<Vector* const> vectors,
                                            uint8_t* found) {
  namespace ondemand = simdjson::ondemand;
  const uint8_t* skips = global.PassSkips(pass);
  ondemand::json_type type;
  if (value.type().get(type)) {
    return JsonRecordResult::SYNTAX;
  }
  if (type != ondemand::json_type::object) {
    JsonShape shape;
    if (!decoder.Shape(value, shape)) {
      return JsonRecordResult::SYNTAX;
    }
    if (shape == JsonShape::NULL_VALUE) {
      return JsonRecordResult::DECODED;
    }
    if (pass == JsonDirectPass::OTHERS || !transform_options.strict_cast) {
      return decoder.Accepts(value) ? JsonRecordResult::DECODED
                                    : JsonRecordResult::SYNTAX;
    }
    decoder.FailExpected("OBJECT", value);
    return DecodeStatus(decoder.Failure());
  }
  ondemand::object object;
  if (value.get_object().get(object)) {
    return JsonRecordResult::SYNTAX;
  }
  const bool duplicate_error =
    pass != JsonDirectPass::OTHERS && direct_duplicate_error;
  auto pending = JsonObjectError::NONE;
  std::string_view pending_key;
  const auto end = decoder.Fields<true, false>(
    object, global.property_keys, property_hints, found, false, duplicate_error,
    pending, pending_key,
    [](ondemand::field&, std::string_view) { return JsonFieldIntercept::NONE; },
    [](ondemand::field&) { return true; },
    [&](idx_t column) {
      return skips[column] || !vectors[column] ||
             decoder.Forget(global.column_nodes[column], row);
    },
    [&](idx_t column, ondemand::field& field) {
      if (skips[column] || !vectors[column]) {
        return true;
      }
      auto child = std::move(field).value();
      return decoder.Decode(global.column_nodes[column], child, row);
    });
  if (end == JsonFieldsEnd::SYNTAX) {
    return JsonRecordResult::SYNTAX;
  }
  if (end == JsonFieldsEnd::TWO_SPELLINGS) {
    return JsonRecordResult::TWO_SPELLINGS;
  }
  if (end == JsonFieldsEnd::STOPPED) {
    return DecodeStatus(decoder.Failure());
  }
  if (pending != JsonObjectError::NONE) {
    decoder.Fail(
      JsonObjectErrorMessage(pending, decoder.ErrorValue(value), pending_key));
    return DecodeStatus(decoder.Failure());
  }
  return JsonRecordResult::DECODED;
}

JsonRecordResult JsonScan::DirectRecord(const char* json, idx_t len,
                                        idx_t readable, idx_t row,
                                        JsonDirectPass pass,
                                        std::span<Vector* const> vectors) {
  namespace ondemand = simdjson::ondemand;
  decoder.document_end = json + len;
  decoder.readable_end = json + readable;
  if (options.record_type == JSONRecordType::VALUES) {
    if (global.PassSkips(pass)[0] || !vectors[0]) {
      return JsonRecordResult::DECODED;
    }
    return DecodeStatus(decoder.DecodeWrapped(global.column_nodes[0],
                                              direct_parser, &direct_memory,
                                              json, len, readable, row));
  }
  ondemand::document document;
  ondemand::object object;
  JsonRecordResult opened;
  if (!OpenRecord(json, len, readable, document, object, opened)) {
    return opened != JsonRecordResult::DECODED
             ? opened
             : NonObjectRecord(json, len, readable, row, pass, vectors);
  }
  memset(direct_found.Data(), 0, vectors.size());
  const auto result =
    global.has_properties
      ? CheckedFields(document, object, json, len, readable, row, pass, vectors)
      : DirectFields<false>(document, object, json, len, readable, row, pass,
                            vectors);
  if (ABSL_PREDICT_TRUE(result < JsonRecordResult::RETRY)) {
    return result;
  }
  return DirectRecordAgain(result, document, object, json, len, readable, row,
                           pass, vectors);
}

JsonRecordResult JsonScan::DirectRecordAgain(
  JsonRecordResult result, simdjson::ondemand::document& document,
  simdjson::ondemand::object& object, const char* json, idx_t len,
  idx_t readable, idx_t row, JsonDirectPass pass,
  std::span<Vector* const> vectors) {
  if (result == JsonRecordResult::RETRY) {
    document.rewind();
    if (document.get_object().get(object)) {
      return JsonRecordResult::SYNTAX;
    }
    memset(direct_found.Data(), 0, vectors.size());
    result =
      CheckedFields(document, object, json, len, readable, row, pass, vectors);
    if (result < JsonRecordResult::RETRY) {
      return result;
    }
  }
  document.rewind();
  if (document.get_object().get(object) ||
      !FindTwoSpellings(object, vectors.size())) {
    return result;
  }
  document.rewind();
  if (document.get_object().get(object)) {
    return JsonRecordResult::SYNTAX;
  }
  NullRow(row, pass, vectors);
  return CheckedFields(document, object, json, len, readable, row, pass,
                       vectors);
}

bool JsonScan::FindTwoSpellings(simdjson::ondemand::object& object,
                                idx_t column_count) {
  auto found = direct_found.Data();
  return decoder.FindTwoSpellings(
    object, global.keys, found, column_count,
    [&](simdjson::ondemand::field& field) {
      simdjson::ondemand::object properties;
      if (!global.has_properties || field.escaped_key() != "properties" ||
          std::move(field).value().get_object().get(properties)) {
        return false;
      }
      decoder.NoteSpellings(properties, global.property_keys, found,
                            [](simdjson::ondemand::field&) { return false; });
      return true;
    });
}

JsonRecordResult JsonScan::ContainerValue(const char* json, idx_t len,
                                          idx_t readable, idx_t row,
                                          JsonDirectPass pass,
                                          std::span<Vector* const> vectors) {
  if (global.PassSkips(pass)[0] || !vectors[0]) {
    return JsonRecordResult::DECODED;
  }
  return DecodeStatus(decoder.DecodeContainer(global.column_nodes[0],
                                              direct_parser, &direct_memory,
                                              json, len, readable, row));
}

JsonRecordResult JsonScan::CheckedFields(simdjson::ondemand::document& document,
                                         simdjson::ondemand::object& object,
                                         const char* json, idx_t len,
                                         idx_t readable, idx_t row,
                                         JsonDirectPass pass,
                                         std::span<Vector* const> vectors) {
  return DirectFields<true>(document, object, json, len, readable, row, pass,
                            vectors);
}

bool JsonScan::OpenRecord(const char* json, idx_t len, idx_t readable,
                          simdjson::ondemand::document& document,
                          simdjson::ondemand::object& object,
                          JsonRecordResult& result) {
  namespace ondemand = simdjson::ondemand;
  result = JsonRecordResult::SYNTAX;
  auto code = ReserveJSONParser(direct_parser, len);
  if (!code) {
    code = direct_parser.iterate(json, len, readable).get(document);
  }
  ThrowAllocation(code, &direct_memory);
  ondemand::json_type type;
  if (code || document.type().get(type)) {
    return false;
  }
  if (type != ondemand::json_type::object) {
    result = JsonRecordResult::DECODED;
    return false;
  }
  return !document.get_object().get(object);
}

template<bool CHECKS>
JsonRecordResult JsonScan::DirectFields(simdjson::ondemand::document& document,
                                        simdjson::ondemand::object& object,
                                        const char* json, idx_t len,
                                        idx_t readable, idx_t row,
                                        JsonDirectPass pass,
                                        std::span<Vector* const> vectors) {
  namespace ondemand = simdjson::ondemand;
  const idx_t column_count = vectors.size();
  const uint8_t* skips = global.PassSkips(pass);
  auto found = direct_found.Data();
  const bool unknown_error =
    pass != JsonDirectPass::OTHERS && direct_unknown_error;
  const bool duplicate_error =
    pass != JsonDirectPass::OTHERS && direct_duplicate_error;
  const bool walking = pass == JsonDirectPass::FILTERS && !global.walk.empty();
  bool properties = CHECKS && global.has_properties;
  auto rejected_by = DConstants::INVALID_INDEX;
  bool passed_over = false;
  auto pending = JsonObjectError::NONE;
  std::string_view pending_key;
  auto stopped = JsonRecordResult::DECODED;
  const auto end = decoder.Fields<CHECKS, !CHECKS>(
    object, global.keys, key_hints, found, unknown_error, duplicate_error,
    pending, pending_key,
    [&](ondemand::field& field, std::string_view escaped) {
      if constexpr (CHECKS) {
        if (properties && escaped == "properties") {
          properties = false;
          auto value = std::move(field).value();
          stopped = DirectProperties(value, row, pass, vectors, found);
          return stopped == JsonRecordResult::DECODED
                   ? JsonFieldIntercept::NEXT
                   : JsonFieldIntercept::STOP;
        }
      }
      return JsonFieldIntercept::NONE;
    },
    [](ondemand::field&) { return true; },
    [&](idx_t column) {
      if (skips[column] || !vectors[column]) {
        return true;
      }
      if (rejected_by == column) {
        rejected_by = DConstants::INVALID_INDEX;
        return !passed_over;
      }
      return rejected_by != DConstants::INVALID_INDEX ||
             decoder.Forget(global.column_nodes[column], row);
    },
    [&](idx_t column, ondemand::field& field) {
      if (skips[column] || !vectors[column]) {
        return true;
      }
      if (ABSL_PREDICT_FALSE(rejected_by != DConstants::INVALID_INDEX)) {
        passed_over = true;
        return true;
      }
      auto value = std::move(field).value();
      if (walking && global.walked[column]) {
        std::string_view raw;
        if (value.raw_json().get(raw)) {
          stopped = JsonRecordResult::SYNTAX;
          return false;
        }
        raw = TrimJSONToken(raw);
        const auto raw_readable =
          NumericCast<idx_t>(json + readable - raw.data());
        ondemand::document walked;
        auto code = ReserveJSONParser(walk_parser, raw.size());
        if (!code) {
          code = walk_parser.iterate(raw.data(), raw.size(), raw_readable)
                   .get(walked);
        }
        ThrowAllocation(code, &direct_memory);
        if (!code && WalkRejects(column, walked)) {
          rejected_by = column;
          return true;
        }
        JsonDecodeStatus status;
        if (!code && JsonContainerStart(raw.data(), raw.size()) < raw.size()) {
          walked.rewind();
          status = decoder.DecodeIterated(
            global.column_nodes[column], walked, walk_parser, &direct_memory,
            raw.data(), raw.size(), raw_readable, row);
        } else {
          status = decoder.DecodeDocument(
            global.column_nodes[column], walk_parser, &direct_memory,
            raw.data(), raw.size(), raw_readable, row);
        }
        if (status != JsonDecodeStatus::DECODED) {
          stopped = DecodeStatus(status);
          return false;
        }
        return true;
      }
      if (!decoder.Decode(global.column_nodes[column], value, row)) {
        stopped = DecodeStatus(decoder.Failure());
        return false;
      }
      return true;
    });
  switch (end) {
    case JsonFieldsEnd::STOPPED:
      return stopped;
    case JsonFieldsEnd::SYNTAX:
      return JsonRecordResult::SYNTAX;
    case JsonFieldsEnd::RETRY:
      return JsonRecordResult::RETRY;
    case JsonFieldsEnd::TWO_SPELLINGS:
      return JsonRecordResult::TWO_SPELLINGS;
    default:
      break;
  }
  if (!document.at_end()) {
    return JsonRecordResult::SYNTAX;
  }
  if (pending == JsonObjectError::NONE && pass != JsonDirectPass::OTHERS &&
      transform_options.error_missing_key) {
    for (idx_t column = 0; column < column_count; column++) {
      if (!found[column]) {
        if constexpr (!CHECKS) {
          return JsonRecordResult::RETRY;
        } else {
          pending = JsonObjectError::MISSING;
          pending_key = global.key_names[column];
          break;
        }
      }
    }
  }
  if (pending != JsonObjectError::NONE) {
    decoder.Fail(JsonObjectErrorMessage(
      pending, decoder.ErrorText(std::string_view(json, len)), pending_key));
    return DecodeStatus(decoder.Failure());
  }
  if (rejected_by != DConstants::INVALID_INDEX) {
    NullRow(row, pass, vectors);
    return JsonRecordResult::REJECTED;
  }
  return JsonRecordResult::DECODED;
}

JsonRecordResult JsonScan::Redecode(std::string_view text, idx_t row,
                                    JsonDirectPass pass,
                                    std::span<Vector* const> vectors) {
  auto bytes = std::make_shared<RowBytes>();
  bytes->owned = Allocator::DefaultAllocator().Allocate(
    text.size() + 2 + JSONTreeParser::PADDING);
  auto out = char_ptr_cast(bytes->owned.get());
  idx_t len = text.size();
  if (options.record_type == JSONRecordType::VALUES) {
    len = WrapJSONScalar(out, text.data(), len);
  } else {
    CopyPaddedJSON(out, text.data(), len);
  }
  return DecodeOwned(std::move(bytes), len, row, pass, vectors);
}

JsonRecordResult JsonScan::Rewrite(const char* json, idx_t len, idx_t row,
                                   JsonDirectPass pass,
                                   std::span<Vector* const> vectors,
                                   JSONParseError& error, bool& parsed) {
  auto bytes = std::make_shared<RowBytes>();
  idx_t size;
  parsed = JSONRewritePadded(parser, writer, json, len,
                             options.record_type == JSONRecordType::VALUES,
                             bytes->owned, size, error);
  if (!parsed) {
    return JsonRecordResult::SYNTAX;
  }
  return DecodeOwned(std::move(bytes), size, row, pass, vectors);
}

JsonRecordResult JsonScan::DecodeOwned(const std::shared_ptr<RowBytes>& bytes,
                                       idx_t len, idx_t row,
                                       JsonDirectPass pass,
                                       std::span<Vector* const> vectors) {
  auto out = char_ptr_cast(bytes->owned.get());
  bytes->data = out;
  bytes->size = len;
  bytes->capacity = len;
  HoldBytes(bytes);
  NullRow(row, pass, vectors);
  return DirectRecord(out, len, len + JSONTreeParser::PADDING, row, pass,
                      vectors);
}

JsonRecordResult JsonScan::DecodeRecord(idx_t record, idx_t row,
                                        JsonDirectPass pass,
                                        std::span<Vector* const> vectors) {
  const char* json;
  idx_t len;
  idx_t readable;
  RecordSpan(record, json, len, readable);
  const bool in_place = options.record_type == JSONRecordType::VALUES &&
                        wrapped_starts[record] == DConstants::INVALID_INDEX;
  const auto result =
    in_place ? ContainerValue(json, len, readable, row, pass, vectors)
             : DirectRecord(json, len, readable, row, pass, vectors);
  if (ABSL_PREDICT_TRUE(result == JsonRecordResult::DECODED ||
                        result == JsonRecordResult::REJECTED)) {
    return result;
  }
  return FailedRecord(record, row, pass, vectors, result);
}

JsonRecordResult JsonScan::FailedRecord(idx_t record, idx_t row,
                                        JsonDirectPass pass,
                                        std::span<Vector* const> vectors,
                                        JsonRecordResult result) {
  if (result == JsonRecordResult::SYNTAX) {
    JSONParseError error;
    bool parsed;
    result = Rewrite(data + starts[record], lengths[record], row, pass, vectors,
                     error, parsed);
    if (!parsed) {
      NullRow(row, pass, vectors);
      return IgnoreParseError(unit_records - count + record, error)
               ? JsonRecordResult::DECODED
               : JsonRecordResult::SYNTAX;
    }
    if (result == JsonRecordResult::SYNTAX) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("JSON that parses does not decode: ",
                std::string_view(data + starts[record], lengths[record])));
    }
  }
  if (result == JsonRecordResult::CONVERSION) {
    ConversionError(record);
  }
  return result;
}

void JsonScan::ConversionError(idx_t record) {
  const auto message = transform_options.error_message;
  if (!ParseBatch()) {
    return;
  }
  const std::string hint =
    options.auto_detect ? "\nTry increasing 'sample_size', reducing "
                          "'maximum_depth', specifying 'columns', 'format' or "
                          "'records' manually, setting 'ignore_errors' to "
                          "true, or setting 'union_by_name' to true when "
                          "reading multiple files with a different structure."
                        : "\nTry setting 'auto_detect' to true, specifying "
                          "'format' or 'records' manually, or setting "
                          "'ignore_errors' to true.";
  TransformError(unit_records - count + record, message + hint);
}

void JsonScan::NullRow(idx_t row, JsonDirectPass pass,
                       std::span<Vector* const> vectors) {
  const uint8_t* skips = global.PassSkips(pass);
  for (idx_t column = 0; column < vectors.size(); column++) {
    if (!vectors[column] || skips[column]) {
      continue;
    }
    decoder.Null(global.column_nodes[column], row);
  }
}

bool JsonScan::FinishDirect(idx_t rows, JsonDirectPass pass,
                            std::span<Vector* const> vectors, bool remap) {
  const uint8_t* skips = global.PassSkips(pass);
  bool success = true;
  for (idx_t column = 0; column < vectors.size(); column++) {
    if (!vectors[column] || skips[column]) {
      continue;
    }
    success = decoder.Finish(global.column_nodes[column], rows) && success;
  }
  if (success) {
    return true;
  }
  idx_t record =
    transform_options.object_index < rows ? transform_options.object_index : 0;
  if (remap) {
    record = pushed_filters.Rows().get_index(record);
  }
  ConversionError(record);
  return false;
}

void JsonScan::CollectStringTargets(idx_t id) {
  const auto& node = global.nodes[id];
  switch (node.kind) {
    case JsonDirectKind::STRUCT:
    case JsonDirectKind::TUPLE:
    case JsonDirectKind::UNION:
      for (auto child : node.children) {
        CollectStringTargets(child);
      }
      return;
    case JsonDirectKind::MAP:
      if (node.fast == JsonDirectFast::STRING) {
        string_targets.push_back(&MapVector::GetKeys(decoder.Target(id)));
      }
      CollectStringTargets(node.child);
      return;
    case JsonDirectKind::LIST:
    case JsonDirectKind::ARRAY:
      CollectStringTargets(node.child);
      return;
    case JsonDirectKind::VALUE:
      if (node.fast == JsonDirectFast::STRING) {
        string_targets.push_back(&decoder.Target(id));
      }
      return;
    default:
      return;
  }
}

void JsonScan::HoldBytes(const std::shared_ptr<RowBytes>& bytes) {
  for (auto target : string_targets) {
    StringVector::AddAuxiliaryData(*target,
                                   std::make_unique<RowBytesHolder>(bytes));
  }
}

void JsonScan::BindDirect(std::span<Vector* const> vectors) {
  string_targets.clear();
  for (idx_t column = 0; column < vectors.size(); column++) {
    decoder.Bind(global.column_nodes[column], *vectors[column],
                 STANDARD_VECTOR_SIZE);
    CollectStringTargets(global.column_nodes[column]);
  }
  direct_unknown_error = transform_options.error_unknown_key &&
                         options.record_type == JSONRecordType::RECORDS &&
                         !global.features;
  direct_duplicate_error = transform_options.error_duplicate_key;
}

void JsonScan::PrepareDirect(idx_t rows) {
  direct_base = data;
  direct_offset = 0;
  direct_size = size;
  if (rows == 0) {
    return;
  }
  const bool commas =
    parser.Lenient() &&
    HasFlag(global.read_flags, JSONReadFlags::ALLOW_TRAILING_COMMAS);
  if (options.record_type == JSONRecordType::VALUES) {
    idx_t total = 0;
    for (idx_t i = 0; i < rows; i++) {
      if (!commas &&
          JsonContainerStart(data + starts[i], lengths[i]) < lengths[i]) {
        wrapped_starts[i] = DConstants::INVALID_INDEX;
        continue;
      }
      wrapped_starts[i] = total;
      total += lengths[i] + 2;
    }
    if (total == 0) {
      return;
    }
    auto bytes = direct_clean && direct_clean.use_count() == 1
                   ? direct_clean
                   : std::make_shared<RowBytes>();
    if (bytes->owned.GetSize() < total + JSON_PADDING) {
      bytes->owned =
        Allocator::DefaultAllocator().Allocate(total + JSON_PADDING);
    }
    auto out = char_ptr_cast(bytes->owned.get());
    const idx_t offset = total;
    for (idx_t i = 0; i < rows; i++) {
      const idx_t begin = wrapped_starts[i];
      if (begin == DConstants::INVALID_INDEX) {
        continue;
      }
      out[begin] = '[';
      if (commas) {
        CopyWithoutJSONTrailingCommas(data + starts[i], lengths[i],
                                      out + begin + 1, direct_commas);
      } else {
        memcpy(out + begin + 1, data + starts[i], lengths[i]);
      }
      out[begin + lengths[i] + 1] = ']';
    }
    memset(out + offset, 0, JSON_PADDING);
    direct_clean = std::move(bytes);
    direct_clean->data = out;
    direct_clean->size = offset;
    direct_clean->capacity = offset;
    direct_base = out;
    direct_size = offset;
    return;
  }
  if (!commas) {
    return;
  }
  const idx_t span_begin = starts[0];
  const idx_t span = starts[rows - 1] + lengths[rows - 1] - span_begin;
  auto clean_bytes = direct_clean && direct_clean.use_count() == 1
                       ? direct_clean
                       : std::make_shared<RowBytes>();
  if (clean_bytes->owned.GetSize() < span + JSON_PADDING) {
    clean_bytes->owned =
      Allocator::DefaultAllocator().Allocate(span + JSON_PADDING);
  }
  auto clean = char_ptr_cast(clean_bytes->owned.get());
  bool found = false;
  const idx_t step = options.ignore_errors ? 1 : rows;
  for (idx_t first = 0; first < rows; first += step) {
    const idx_t following = first + step;
    const idx_t begin = starts[first];
    const idx_t end = starts[following - 1] + lengths[following - 1];
    found |= CopyWithoutJSONTrailingCommas(
      data + begin, end - begin, clean + begin - span_begin, direct_commas);
    memcpy(clean + end - span_begin, data + end,
           following < rows ? starts[following] - end : 0);
  }
  if (!found) {
    return;
  }
  memset(clean + span, 0, JSON_PADDING);
  direct_clean = std::move(clean_bytes);
  direct_clean->data = clean;
  direct_clean->size = span;
  direct_clean->capacity = span;
  direct_base = clean;
  direct_offset = span_begin;
  direct_size = span;
}

bool JsonScan::DecodeDirect(DataChunk& output, idx_t& rows) {
  PrepareDirect(rows);
  auto& columns = global.columns;
  std::vector<Vector*> vectors;
  vectors.reserve(columns.names.size());
  for (auto i : columns.column_ids) {
    vectors.push_back(&output.data[i]);
  }
  BindDirect(vectors);
  for (auto target : string_targets) {
    HoldWindow(*target);
  }
  bool late = options.record_type == JSONRecordType::RECORDS &&
              !global.features && !columns.filters.empty() &&
              !options.ignore_errors;
  for (auto& filter : columns.filters) {
    late = late && filter.name.IsValid();
  }
  if (!late) {
    for (idx_t row = 0; row < rows; row++) {
      const auto result = DecodeRecord(row, row, JsonDirectPass::ALL, vectors);
      if (result == JsonRecordResult::SYNTAX ||
          result == JsonRecordResult::CONVERSION) {
        return false;
      }
    }
    if (!FinishDirect(rows, JsonDirectPass::ALL, vectors, false)) {
      return false;
    }
    FillRowNumbers(output, rows);
    if (!columns.filters.empty()) {
      rows = ApplyFilters(output, rows, false);
    }
    output.SetChildCardinality(rows);
    return true;
  }
  idx_t candidate_count = 0;
  for (idx_t row = 0; row < rows; row++) {
    const auto result =
      DecodeRecord(row, row, JsonDirectPass::FILTERS, vectors);
    if (result == JsonRecordResult::SYNTAX ||
        result == JsonRecordResult::CONVERSION) {
      return false;
    }
    if (result == JsonRecordResult::DECODED) {
      candidates.set_index(candidate_count++, row);
    }
  }
  if (!FinishDirect(rows, JsonDirectPass::FILTERS, vectors, false)) {
    return false;
  }
  const auto approved = ApplyFilters(output, rows, true, candidate_count);
  for (idx_t i = 0; i < approved; i++) {
    const auto record =
      approved == rows ? i : pushed_filters.Rows().get_index(i);
    const auto result =
      DecodeRecord(record, i, JsonDirectPass::OTHERS, vectors);
    if (result == JsonRecordResult::SYNTAX ||
        result == JsonRecordResult::CONVERSION) {
      return false;
    }
  }
  if (!FinishDirect(approved, JsonDirectPass::OTHERS, vectors,
                    approved != rows)) {
    return false;
  }
  if (approved != rows) {
    for (idx_t i = 0; i < approved; i++) {
      const auto record = pushed_filters.Rows().get_index(i);
      starts[i] = starts[record];
      sizes[i] = sizes[record];
    }
  }
  rows = approved;
  FillRowNumbers(output, rows);
  output.SetChildCardinality(rows);
  return true;
}

idx_t JsonScan::Decode(DataChunk& output, idx_t rows) {
  if (global.direct) {
    return DecodeDirect(output, rows) ? rows : 0;
  }
  FillRowNumbers(output, rows);
  if (!global.columns.filters.empty()) {
    rows = ApplyFilters(output, rows, false);
  }
  output.SetChildCardinality(rows);
  return rows;
}

idx_t JsonScan::DecodeObjects(DataChunk& output, idx_t rows) {
  auto& columns = global.columns;
  if (!columns.names.empty()) {
    HoldWindow(output.data[columns.column_ids[0]]);
    auto strings =
      FlatVector::Writer<string_t>(output.data[columns.column_ids[0]], rows);
    for (idx_t i = 0; i < rows; i++) {
      if (roots[i] != DConstants::INVALID_INDEX) {
        strings.WriteStringRef(
          string_t(data + starts[i], UnsafeNumericCast<uint32_t>(sizes[i])));
      } else {
        strings.WriteNull();
      }
    }
  }
  FillRowNumbers(output, rows);
  if (!columns.filters.empty()) {
    rows = ApplyFilters(output, rows, false);
  }
  output.SetChildCardinality(rows);
  return rows;
}

idx_t JsonScan::Lookup(std::span<const int64_t> offsets,
                       std::span<idx_t> survivors, DataChunk& output) {
  auto& columns = global.columns;
  ResetBatch();
  if (!row_lookup) {
    row_lookup = std::make_unique<RowLookup>(*global.ranges);
  }
  auto& lookup = *row_lookup;
  lookup_segments.clear();
  const bool decode = global.direct && !columns.column_ids.empty();
  std::vector<Vector*> vectors;
  if (decode) {
    vectors.reserve(columns.column_ids.size());
    for (auto column : columns.column_ids) {
      vectors.push_back(&output.data[column]);
    }
    BindDirect(vectors);
  }
  bool failed = false;
  std::string failure;
  idx_t found = 0;
  for (idx_t i = 0; i < offsets.size(); i++) {
    if (offsets[i] < 0) {
      continue;
    }
    const auto offset = UnsafeNumericCast<idx_t>(offsets[i]);
    idx_t record_end;
    const auto position = lookup.Record(
      offset, record_end, [&](const char* start, idx_t available) {
        const char* end = global.format == JSONFormat::NEWLINE_DELIMITED
                            ? NextNewline(start, available)
                            : NextJSON(start, available);
        if (end) {
          return optional_idx(NumericCast<idx_t>(end - start));
        }
        return available > options.maximum_object_size ? optional_idx(available)
                                                       : optional_idx();
      });
    if (!position.IsValid() || record_end == position.GetIndex()) {
      continue;
    }
    const idx_t begin = position.GetIndex();
    const char* start = lookup.At(begin);
    const idx_t len = record_end - begin;
    const idx_t readable =
      lookup.bytes->offset + lookup.bytes->size - begin + JSON_PADDING;
    JSONParseError error;
    bool parsed = true;
    auto result = JsonRecordResult::DECODED;
    if (decode && !failed) {
      if (options.record_type != JSONRecordType::VALUES) {
        result = DirectRecord(start, len, readable, found, JsonDirectPass::ALL,
                              vectors);
      } else if (JsonContainerStart(start, len) < len) {
        result = ContainerValue(start, len, readable, found,
                                JsonDirectPass::ALL, vectors);
      } else {
        result = Redecode(std::string_view(start, len), found,
                          JsonDirectPass::ALL, vectors);
      }
      if (result == JsonRecordResult::SYNTAX) {
        result = Rewrite(start, len, found, JsonDirectPass::ALL, vectors, error,
                         parsed);
        if (parsed && result == JsonRecordResult::SYNTAX) {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("JSON that parses does not decode: ",
                                  std::string_view(start, len)));
        }
      }
    } else {
      parsed = parser.Validate(start, len, readable, error);
    }
    if (!parsed) {
      if (decode && !failed) {
        NullRow(found, JsonDirectPass::ALL, vectors);
      }
      if (options.ignore_errors &&
          global.format == JSONFormat::NEWLINE_DELIMITED) {
        continue;
      }
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("Malformed JSON in file \"", global.source->Path(),
                "\", at byte ", error.position + 1, " in ",
                UnitName(global.format), " at file offset ", offset, ": ",
                error.message));
    }
    if (result == JsonRecordResult::CONVERSION) {
      failed = true;
      failure = transform_options.error_message;
    }
    lookup.Pin(lookup_segments);
    lookup_records[found] = start;
    sizes[found] = TrimJSONToken(std::string_view(start, len)).size();
    survivors[found] = i;
    found++;
  }
  if (failed) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("JSON transform error in file \"",
                            global.source->Path(), "\": ", failure));
  }
  if (columns.file_row_number != DConstants::INVALID_INDEX) {
    auto numbers =
      FlatVector::Writer<int64_t>(output.data[columns.file_row_number], found);
    for (idx_t r = 0; r < found; r++) {
      numbers.WriteValue(offsets[survivors[r]]);
    }
  }
  if (!columns.column_ids.empty() && found != 0) {
    if (options.type == JSONScanType::READ_JSON_OBJECTS) {
      auto& vector = output.data[columns.column_ids[0]];
      for (auto& segment : lookup_segments) {
        StringVector::AddAuxiliaryData(
          vector, std::make_unique<RowBytesHolder>(segment));
      }
      auto strings = FlatVector::Writer<string_t>(vector, found);
      for (idx_t r = 0; r < found; r++) {
        strings.WriteStringRef(
          string_t(lookup_records[r], UnsafeNumericCast<uint32_t>(sizes[r])));
      }
    } else if (decode) {
      for (auto& segment : lookup_segments) {
        HoldBytes(segment);
      }
      bool success = true;
      for (idx_t column = 0; column < vectors.size(); column++) {
        success = decoder.Finish(global.column_nodes[column], found) && success;
      }
      if (!success) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
          ERR_MSG("JSON transform error in file \"", global.source->Path(),
                  "\": ", transform_options.error_message));
      }
    }
  }
  if (!columns.filters.empty() && found != 0) {
    const auto approved = ApplyFilters(output, found, false);
    if (approved != found) {
      pushed_filters.Remap(survivors, approved);
      found = approved;
    }
  }
  output.SetCardinalityUnsafe(found);
  return found;
}

}  // namespace duckdb

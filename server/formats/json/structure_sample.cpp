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

#include "server/formats/json/structure_sample.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <array>

#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/json/raw_reader.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/formats/arena_span.hpp"
#include "server/formats/values/parsers.hpp"
#include "server/function/scalar/date/civil_read.hpp"
#include "server/function/scalar/json/geojson.hpp"

namespace duckdb {
namespace {

namespace civil = irs::civil;

bool ReadsAll(const civil::PlansBySize& plans,
              std::span<const std::string_view> texts) {
  civil::RowReader reader;
  std::array<const char*, civil::kMaxRows> batch;
  while (!texts.empty()) {
    const auto size = texts.front().size();
    const auto* const plan = plans.ForText(size);
    if (!plan) {
      return false;
    }
    const auto rows = std::min(batch.size(), texts.size());
    bool same_size = true;
    for (idx_t i = 0; i < rows; i++) {
      batch[i] = texts[i].data();
      same_size &= texts[i].size() == size;
    }
    if (same_size) {
      reader.Read(*plan, {batch.data(), rows});
      if (reader.AnyIrregular()) {
        return false;
      }
    } else if (!absl::c_all_of(texts.first(rows), [&](std::string_view text) {
                 timestamp_t value;
                 return plans.Read(text, value);
               })) {
      return false;
    }
    texts = texts.subspan(rows);
  }
  return true;
}

TimestampOffsetState OffsetOf(std::string_view text, bool strict = false) {
  using enum TimestampOffsetState;
  timestamp_t value;
  bool has_offset = false;
  string_t zone(nullptr, 0);
  if (Timestamp::TryConvertTimestampTZ(text.data(), text.size(), value, true,
                                       has_offset, zone, nullptr, strict) !=
        TimestampCastResult::SUCCESS ||
      !value.IsFinite() || Date::IsSpecialText(text.data(), text.size())) {
    return UNKNOWN;
  }
  return has_offset ? WITH_OFFSET : WITHOUT_OFFSET;
}

template<typename T>
uint32_t FittingFormats(const std::vector<JSONDateFormat>& formats,
                        std::span<const std::string_view> texts) {
  uint32_t fitting = 0;
  for (const auto& candidate : formats) {
    const bool fits = ReadsAll(candidate.format.Plans(), texts) ||
                      absl::c_all_of(texts, [&](std::string_view text) {
                        T value;
                        return candidate.format.TryParse(text, value);
                      });
    if (fits) {
      fitting |= candidate.bit;
    }
  }
  return fitting;
}

}  // namespace

template<bool UNDO>
class JSONStructureSample::Visitor {
 public:
  Visitor(JSONStructureSample& sample, const char* json, idx_t size,
          idx_t position)
    : sample(sample),
      json(json),
      size(size),
      position(position),
      node(&sample.root) {
    sample.frames.clear();
  }

  void Walk(const JSONNode& value) {
    StackDepth::Check();
    switch (value.type) {
      case JSONValueType::ARRAY:
        on_array_start();
        for (const auto& element : value.Elements()) {
          Walk(element);
        }
        on_array_end(value.size);
        return;
      case JSONValueType::OBJECT:
        if (sample.geojson && JSONGeometry::IsGeoJSONGeometry(&value)) {
          Count(LogicalTypeId::GEOMETRY);
          return;
        }
        on_object_start();
        for (const auto& key : value.Keys()) {
          on_key(key.GetString());
          Walk(*(&key + 1));
        }
        on_object_end(value.size);
        return;
      case JSONValueType::STRING:
        on_string(value.GetString());
        return;
      case JSONValueType::JSON_NULL:
        on_null();
        return;
      default:
        Count(JSONCommon::ValTypeToLogicalTypeId(value));
    }
  }

  simdjson_inline simdjson::error_code on_object_start() {
    return Open(Count(LogicalTypeId::STRUCT), 0);
  }
  simdjson_inline simdjson::error_code on_object_end(uint32_t) {
    return Close();
  }
  simdjson_inline simdjson::error_code on_array_start() {
    auto& list = Count(LogicalTypeId::LIST);
    node = &list.GetOrCreateChild();
    return Open(list, 1);
  }
  simdjson_inline simdjson::error_code on_array_end(uint32_t) {
    return Close();
  }
  simdjson_inline simdjson::error_code on_key(std::string_view key) {
    const auto child = open.container->GetOrCreateChildIndex(key, open.next);
    open.next = child + 1;
    node = &open.container->children[child];
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_string(std::string_view text) {
    auto& description = Count(LogicalTypeId::VARCHAR);
    if (description.text_type == LogicalTypeId::VARCHAR) {
      return simdjson::SUCCESS;
    }
    if constexpr (UNDO) {
      sample.leaves[description.leaf].sampled.pop_back();
    } else if (description.leaf != description.NO_LEAF ||
               sample.AddLeaf(description, text)) {
      Collect(description, text);
    }
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_int64(int64_t, const char*) {
    Count(LogicalTypeId::BIGINT);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_uint64(uint64_t, const char*) {
    Count(LogicalTypeId::UBIGINT);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_double(double, const char*) {
    Count(LogicalTypeId::DOUBLE);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_big_integer(const char*) {
    Count(LogicalTypeId::DOUBLE);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_bool(bool) {
    Count(LogicalTypeId::BOOLEAN);
    return simdjson::SUCCESS;
  }
  simdjson_inline simdjson::error_code on_null() {
    Count(LogicalTypeId::SQLNULL);
    node->null_count += STEP;
    return simdjson::SUCCESS;
  }

 private:
  static constexpr idx_t STEP = UNDO ? ~idx_t(0) : 1;

  simdjson_inline JSONStructureDescription& Count(LogicalTypeId type) {
    node->count += STEP;
    return node->GetOrCreateDescription(type);
  }

  simdjson_inline simdjson::error_code Open(JSONStructureDescription& container,
                                            idx_t next) {
    sample.frames.push_back(open);
    open = {&container, next};
    return simdjson::SUCCESS;
  }

  simdjson_inline simdjson::error_code Close() {
    open = sample.frames.back();
    sample.frames.pop_back();
    if (open.container) {
      node = &open.container->children[open.next - 1];
    }
    return simdjson::SUCCESS;
  }

  simdjson_inline void Collect(JSONStructureDescription& description,
                               std::string_view text) {
    auto& leaf = sample.leaves[description.leaf];
    if (leaf.candidates == 0) {
      description.text_type = LogicalTypeId::VARCHAR;
      return;
    }
    const bool in_file = text.data() >= json && text.data() < json + size;
    if (json && !in_file) {
      text = CopyToArena(sample.copies, text);
    }
    if (leaf.sampled.empty()) {
      sample.touched.push_back(description.leaf);
    }
    leaf.sampled.emplace_back(in_file ? position + (text.data() - json)
                                      : reinterpret_cast<uint64_t>(text.data()),
                              NumericCast<uint32_t>(text.size()), in_file);
    if (leaf.sampled.size() == civil::kMaxRows) {
      sample.full.push_back(description.leaf);
    }
  }

  JSONStructureSample& sample;
  const char* const json;
  const idx_t size;
  const idx_t position;
  JSONStructureNode* node;
  Frame open;
};

JSONStructureSample::JSONStructureSample(JSONStructureNode& root,
                                         Allocator& allocator,
                                         const JSONReaderOptions& options,
                                         const DateFormatMap& formats)
  : root(root),
    options(options),
    formats(formats),
    geojson(options.geojson.value_or(false)),
    checks_first(options.ignore_errors ||
                 options.utf8_validation != Utf8Validation::STRICT_UTF8),
    buffers(allocator),
    copies(allocator),
    frames{allocator},
    leaves{allocator},
    touched{allocator},
    full{allocator},
    texts{allocator} {
  parser.set_allocator(&buffers.callbacks);
  candidate_types = {LogicalTypeId::UUID,      LogicalTypeId::BIGINT,
                     LogicalTypeId::TIMESTAMP, LogicalTypeId::TIMESTAMP_TZ,
                     LogicalTypeId::DATE,      LogicalTypeId::TIME};
  if (!options.convert_strings_to_integers) {
    std::erase(candidate_types, LogicalTypeId::BIGINT);
  }
  if (!options.timestamp_format.empty()) {
    std::erase(candidate_types, LogicalTypeId::TIMESTAMP_TZ);
  }
  if (!options.auto_detect || !options.date_format.empty() ||
      !options.timestamp_format.empty()) {
    return;
  }
  for (const auto type : {LogicalTypeId::DATE, LogicalTypeId::TIMESTAMP}) {
    for (const auto& candidate : formats.GetFormats(type)) {
      const auto& specifier = candidate.format.format_specifier;
      if (specifier.starts_with("%Y-%m-%d")) {
        usual_formats.emplace_back(
          specifier.ends_with('Z') ? LogicalTypeId::TIMESTAMP_TZ : type,
          &candidate.format);
      }
    }
  }
}

void JSONStructureSample::StartFile() {
  records = 0;
  trees = 0;
}

bool JSONStructureSample::Add(const char* json, idx_t size, idx_t readable,
                              idx_t position) {
  static constexpr idx_t RECORDS_PER_TREE = 8;
  const bool walks = !geojson && trees * RECORDS_PER_TREE <= records;
  records++;
  if (!walks) {
    return false;
  }
  if (!full.empty()) {
    Thin(json, position);
  }
  const simdjson::padded_string_view record(json, size, readable);
  buffers.ThrowIfFailed(ReserveJSONParser(parser, size));
  Visitor<false> visitor(*this, json, size, position);
  if (checks_first) {
    simdjson::ondemand::document document;
    auto code = parser.iterate(record).get(document);
    if (!code) {
      code = document.validate();
    }
    if (!code) {
      code = document.visit(visitor);
    }
    buffers.ThrowIfFailed(code);
    return !code;
  }
  const auto code = parser.visit(record, visitor);
  buffers.ThrowIfFailed(code);
  if (!code) {
    return true;
  }
  Visitor<true> undo(*this, json, size, position);
  static_cast<void>(parser.visit(record, undo));
  return false;
}

void JSONStructureSample::Add(const JSONNode& record) {
  trees++;
  Visitor<false>(*this, nullptr, 0, 0).Walk(record);
}

bool JSONStructureSample::AddLeaf(JSONStructureDescription& description,
                                  std::string_view text) {
  if (frames.size() >= options.max_depth || !HasType(text)) {
    description.text_type = LogicalTypeId::VARCHAR;
    return false;
  }
  description.leaf = leaves.size();
  leaves.push_back({.sampled{leaves.get_allocator()},
                    .earlier{leaves.get_allocator()},
                    .candidates = candidate_types.size()});
  return true;
}

void JSONStructureSample::JudgeTexts(const char* json, idx_t position) {
  for (const auto i : touched) {
    auto& leaf = leaves[i];
    if (!leaf.sampled.empty()) {
      Locate(leaf, json, position);
      Judge(leaf);
      leaf.sampled.clear();
    }
  }
  touched.clear();
  full.clear();
  copies.Reset();
}

void JSONStructureSample::Thin(const char* json, idx_t position) {
  for (const auto i : full) {
    auto& leaf = leaves[i];
    if (leaf.sampled.size() >= civil::kMaxRows) {
      Locate(leaf, json, position);
      if (UsualType(texts) != LogicalTypeId::INVALID) {
        leaf.sampled.resize(1);
      }
    }
  }
  full.clear();
}

void JSONStructureSample::Locate(const Leaf& leaf, const char* json,
                                 idx_t position) {
  texts.clear();
  texts.reserve(leaf.sampled.size());
  for (const auto& text : leaf.sampled) {
    texts.emplace_back(text.in_file
                         ? json + static_cast<int64_t>(text.at - position)
                         : reinterpret_cast<const char*>(text.at),
                       text.size);
  }
}

void JSONStructureSample::Judge(Leaf& leaf) const {
  const bool first = leaf.earlier.empty();
  const auto before = leaf.candidates;
  const auto current = candidate_types[before - 1];
  if (!first && current != LogicalTypeId::DATE &&
      !LogicalType::IsTimestamp(current) && Fit(current, texts) != 0) {
    return;
  }

  const auto usual = UsualType(texts);
  const idx_t left =
    absl::c_find(candidate_types, usual) - candidate_types.begin() + 1;
  const bool known = left <= before;
  if (known) {
    leaf.candidates = left;
    leaf.offset = leaf.offset | (usual == LogicalTypeId::TIMESTAMP_TZ
                                   ? TimestampOffsetState::WITH_OFFSET
                                   : TimestampOffsetState::WITHOUT_OFFSET);
  } else if (options.timestamp_format.empty()) {
    for (const auto text : texts) {
      leaf.offset = leaf.offset | OffsetOf(text);
      if (leaf.offset == TimestampOffsetState::MIXED) {
        break;
      }
    }
  }
  if (leaf.offset == TimestampOffsetState::MIXED) {
    leaf.candidates = 0;
    return;
  }

  const std::string_view earlier = leaf.earlier;
  for (; leaf.candidates != 0; leaf.candidates--) {
    const auto type = candidate_types[leaf.candidates - 1];
    if (type == LogicalTypeId::TIMESTAMP_TZ &&
        leaf.offset != TimestampOffsetState::WITH_OFFSET) {
      continue;
    }
    const auto fitting = known && type == usual
                           ? JSONStructureDescription::EVERY_FORMAT
                           : Fit(type, texts);
    if (fitting == 0) {
      continue;
    }
    if (!first && leaf.candidates != before) {
      leaf.fitting_formats = Fit(type, {&earlier, 1});
      if (leaf.fitting_formats == 0) {
        continue;
      }
    }
    leaf.fitting_formats &= fitting;
    break;
  }
  if (first && leaf.candidates != 0) {
    leaf.earlier = texts.front();
  }
}

void JSONStructureSample::Finish(JSONStructureNode& node) {
  StackDepth::Check();
  for (auto& description : node.descriptions) {
    if (description.leaf != description.NO_LEAF) {
      const auto& leaf = leaves[description.leaf];
      description.text_type = leaf.earlier.empty() || leaf.candidates == 0
                                ? LogicalTypeId::VARCHAR
                                : candidate_types[leaf.candidates - 1];
      description.timestamp_offset_state = leaf.offset;
      description.fitting_formats = leaf.fitting_formats;
      description.leaf = description.NO_LEAF;
    }
    for (auto& child : description.children) {
      Finish(child);
    }
  }
}

bool JSONStructureSample::HasType(std::string_view text) const {
  if (!usual_formats.empty()) {
    if (UsualType({&text, 1}) != LogicalTypeId::INVALID) {
      return true;
    }
    const char first = text.empty() ? 'x' : absl::ascii_tolower(text.front());
    if (text.size() != UUID::STRING_SIZE && absl::ascii_isalpha(first) &&
        first != 'e' && first != 'i') {
      return false;
    }
  }
  return absl::c_any_of(candidate_types, [&](LogicalTypeId type) {
    return Fit(type, {&text, 1}) != 0 &&
           (type != LogicalTypeId::TIMESTAMP_TZ ||
            OffsetOf(text) != TimestampOffsetState::WITHOUT_OFFSET);
  });
}

LogicalTypeId JSONStructureSample::UsualType(
  std::span<const std::string_view> values) const {
  const auto usual = absl::c_find_if(usual_formats, [&](const auto& candidate) {
    timestamp_t value;
    return candidate.format->Plans().Read(values.front(), value);
  });
  if (usual != usual_formats.end() &&
      ReadsAll(usual->format->Plans(), values.subspan(1))) {
    return usual->type;
  }
  const bool zoned =
    !usual_formats.empty() && absl::c_all_of(values, [](std::string_view text) {
      return OffsetOf(text, true) == TimestampOffsetState::WITH_OFFSET;
    });
  return zoned ? LogicalTypeId::TIMESTAMP_TZ : LogicalTypeId::INVALID;
}

uint32_t JSONStructureSample::Fit(
  LogicalTypeId type, std::span<const std::string_view> values) const {
  if (formats.HasFormats(type)) {
    const auto& candidates = formats.GetFormats(type);
    return type == LogicalTypeId::DATE
             ? FittingFormats<date_t>(candidates, values)
             : FittingFormats<timestamp_t>(candidates, values);
  }
  static const StrpTimeFormat NO_FORMAT;
  const bool fits = absl::c_all_of(values, [&](std::string_view text) {
    if (type == LogicalTypeId::TIMESTAMP_TZ) {
      timestamp_tz_t value;
      return TryCast::Operation(string_t(text), value, true);
    }
    if (type == LogicalTypeId::UUID) {
      hugeint_t value;
      return UUID::FromString(text, value, true);
    }
    const ValueParseContext context{&NO_FORMAT, &NO_FORMAT,
                                    text.data() + text.size(), '.'};
    return ValueParses(type, text.data(), text.size(), context);
  });
  return fits ? JSONStructureDescription::EVERY_FORMAT : 0;
}

}  // namespace duckdb

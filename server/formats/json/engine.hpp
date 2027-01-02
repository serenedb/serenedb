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

#pragma once

#include <absl/base/optimization.h>
#include <absl/synchronization/mutex.h>

#include <span>

#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "server/formats/json/direct.hpp"
#include "server/formats/json/scan.hpp"
#include "server/formats/json/source.hpp"
#include "server/formats/json/structure_sample.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/formats/rows/chain.hpp"
#include "server/formats/rows/range_lines.hpp"
#include "server/function/scalar/json/transform.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

enum class JsonDirectPass : uint8_t {
  ALL,
  FILTERS,
  OTHERS,
};

enum class JsonPathCheck : uint8_t {
  COMPARE,
  IN_LIST,
  IS_NULL,
  IS_NOT_NULL,
};

struct JsonPathPredicate {
  idx_t column;
  std::vector<std::string> path;
  bool text;
  JsonPathCheck check;
  ExpressionType compare = ExpressionType::INVALID;
  LogicalTypeId leaf = LogicalTypeId::INVALID;
  bool never = false;
  std::vector<Value> constants;
  int64_t lower = 0;
  int64_t upper = 0;
  std::vector<int64_t> integers;
  std::vector<double> reals;
  std::vector<uint8_t> booleans;
  std::vector<std::string> texts;
};

struct JsonWalkTree {
  JSONPathTree tree;
  std::vector<idx_t> predicates;
};

enum class JsonRecordResult : uint8_t {
  DECODED,
  REJECTED,
  SYNTAX,
  RETRY,
  CONVERSION,
  TWO_SPELLINGS,
};

struct JsonScanFilter {
  idx_t output_column;
  optional_idx name;
  std::reference_wrapper<const TableFilter> filter;
};

struct JsonScanColumns {
  std::vector<std::string> names;
  std::vector<LogicalType> types;
  std::vector<column_t> column_ids;
  std::vector<ColumnIndex> column_indices;
  std::vector<JSONFeatureColumn> feature_columns;
  idx_t file_row_number = DConstants::INVALID_INDEX;
  std::vector<JsonScanFilter> filters;
  optional_ptr<const TableFilterSet> filter_set;
  JSONTransformOptions transform_options;
};

class JsonScanGlobal {
 public:
  JsonScanGlobal(ClientContext& context, const JSONScanData& bind,
                 std::shared_ptr<JsonSource> source, JsonScanColumns columns,
                 bool parallel);

  idx_t MaxThreads() const;
  double Progress() const { return source->Progress(); }
  bool Claim(idx_t& unit, idx_t& begin);
  void Finish(idx_t unit, idx_t records);
  void AddError(idx_t unit, idx_t record, std::string message);
  [[noreturn]] void ThrowObjectSizeError(idx_t object_size) const;
  idx_t BufferCapacity() const { return options.maximum_object_size * 2; }
  void Publish(idx_t range, JsonRangeOrigin origin,
               const JsonRangeEntry& entry);
  JsonRangeStart StartState(idx_t range);
  const uint8_t* PassSkips(JsonDirectPass pass) const {
    return pass_skips.data() + static_cast<idx_t>(pass) * columns.names.size();
  }

 public:
  ClientContext& context;
  const JSONScanData& bind;
  const JSONReaderOptions& options;
  std::shared_ptr<JsonSource> source;
  JsonScanColumns columns;
  JSONFormat format = JSONFormat::AUTO_DETECT;
  bool features_prefix = false;
  bool parallel_values = false;
  idx_t stream_bytes = 0;
  std::unique_ptr<RowRanges> ranges;
  ABSL_CACHELINE_ALIGNED
  RowChain<JsonRangeStart, JsonRangeEntry, JSON_RANGE_ORIGINS> chain;
  ABSL_CACHELINE_ALIGNED JSONReadFlags read_flags;
  bool validate_only = false;
  bool direct = false;
  bool features = false;
  bool has_properties = false;
  std::vector<bool> filtered;
  std::vector<uint8_t> pass_skips;
  std::vector<JsonPathPredicate> walk;
  std::vector<bool> walked;
  std::vector<std::vector<idx_t>> column_walk;
  std::vector<std::vector<JSONPathStep>> walk_steps;
  JsonKeyMap keys;
  JsonKeyMap property_keys;
  std::vector<std::string> key_names;
  std::vector<JsonDirectNode> nodes;
  std::vector<idx_t> column_nodes;

 private:
  void Detect();
  void PlanDirect();

 private:
  RangeErrors<std::string> errors;
};

class JsonScan {
 public:
  explicit JsonScan(JsonScanGlobal& global);
  void UseFilterOrder(optional_ptr<AdaptiveFilter> order) {
    pushed_filters.UseOrder(order);
  }
  bool Park(TableFunctionInput& input) { return intake.Park(input); }

  bool Claim();
  bool Claimed() const { return claimed; }
  void Release() { claimed = false; }
  idx_t Scan(DataChunk& output,
             optional_ptr<TableFunctionInput> input = nullptr);
  idx_t Sample(JSONStructureSample& sample, idx_t& bytes);
  idx_t Lookup(std::span<const int64_t> offsets, std::span<idx_t> survivors,
               DataChunk& output);

 private:
  idx_t ScanUnit(DataChunk& output, optional_ptr<TableFunctionInput> input);
  void Load(optional_ptr<TableFunctionInput> input = nullptr);
  void LoadValueRange();
  idx_t CutRecords(idx_t& searched_to);
  void Begin();
  bool Last() const { return window.read_to >= global.ranges->Size(); }
  bool ReadMore(bool may_idle = false);
  bool ReadWindow(idx_t keep, idx_t piece);
  void Fill(idx_t bytes);
  void SkipBlank();
  void HoldWindow(Vector& vector);
  void HoldBytes(const std::shared_ptr<RowBytes>& bytes);
  void CollectStringTargets(idx_t id);
  void BindDirect(std::span<Vector* const> vectors);
  bool NextRecords();
  void SkipSpace(bool may_idle = false);
  bool FrameRecord(idx_t& record_end, bool may_idle);
  bool EndArray();
  [[gnu::noinline]] bool EndArrayAfterComma();
  bool AfterArrayRecord(idx_t record_size);
  void SkipArrayStart();
  bool Parse(idx_t index, idx_t record, const char* data, idx_t size,
             idx_t readable);
  bool ParseSampled(idx_t begin, idx_t json_size);
  bool ParseBatch();
  void PrepareDirect(idx_t rows);
  bool DecodeDirect(DataChunk& output, idx_t& rows);
  [[gnu::always_inline]] void RecordSpan(idx_t record, const char*& json,
                                         idx_t& len, idx_t& readable) const;
  JsonRecordResult DirectRecord(const char* json, idx_t len, idx_t readable,
                                idx_t row, JsonDirectPass pass,
                                std::span<Vector* const> vectors);
  JsonRecordResult ContainerValue(const char* json, idx_t len, idx_t readable,
                                  idx_t row, JsonDirectPass pass,
                                  std::span<Vector* const> vectors);
  [[gnu::noinline]] JsonRecordResult DirectRecordAgain(
    JsonRecordResult result, simdjson::ondemand::document& document,
    simdjson::ondemand::object& object, const char* json, idx_t len,
    idx_t readable, idx_t row, JsonDirectPass pass,
    std::span<Vector* const> vectors);
  bool FindTwoSpellings(simdjson::ondemand::object& object, idx_t column_count);
  [[gnu::noinline]] JsonRecordResult CheckedFields(
    simdjson::ondemand::document& document, simdjson::ondemand::object& object,
    const char* json, idx_t len, idx_t readable, idx_t row, JsonDirectPass pass,
    std::span<Vector* const> vectors);
  template<bool CHECKS>
  [[gnu::always_inline]] JsonRecordResult DirectFields(
    simdjson::ondemand::document& document, simdjson::ondemand::object& object,
    const char* json, idx_t len, idx_t readable, idx_t row, JsonDirectPass pass,
    std::span<Vector* const> vectors);
  JsonRecordResult DirectProperties(simdjson::ondemand::value& value, idx_t row,
                                    JsonDirectPass pass,
                                    std::span<Vector* const> vectors,
                                    uint8_t* found);
  JsonRecordResult NonObjectRecord(const char* json, idx_t len, idx_t readable,
                                   idx_t row, JsonDirectPass pass,
                                   std::span<Vector* const> vectors);
  JsonRecordResult DecodeStatus(JsonDecodeStatus status);
  JsonRecordResult Redecode(std::string_view text, idx_t row,
                            JsonDirectPass pass,
                            std::span<Vector* const> vectors);
  JsonRecordResult Rewrite(const char* json, idx_t len, idx_t row,
                           JsonDirectPass pass,
                           std::span<Vector* const> vectors,
                           JSONParseError& error, bool& parsed);
  JsonRecordResult DecodeOwned(const std::shared_ptr<RowBytes>& bytes,
                               idx_t content, idx_t row, JsonDirectPass pass,
                               std::span<Vector* const> vectors);
  [[gnu::always_inline]] JsonRecordResult DecodeRecord(
    idx_t record, idx_t row, JsonDirectPass pass,
    std::span<Vector* const> vectors);
  [[gnu::noinline]] JsonRecordResult FailedRecord(
    idx_t record, idx_t row, JsonDirectPass pass,
    std::span<Vector* const> vectors, JsonRecordResult result);
  [[gnu::always_inline]] bool OpenRecord(const char* json, idx_t len,
                                         idx_t readable,
                                         simdjson::ondemand::document& document,
                                         simdjson::ondemand::object& object,
                                         JsonRecordResult& result);
  bool WalkRejects(idx_t column, simdjson::ondemand::document& document);
  void NullRow(idx_t row, JsonDirectPass pass,
               std::span<Vector* const> vectors);
  bool FinishDirect(idx_t rows, JsonDirectPass pass,
                    std::span<Vector* const> vectors, bool remap);
  bool IgnoreParseError(idx_t record, const JSONParseError& error);
  void ConversionError(idx_t record);
  idx_t Decode(DataChunk& output, idx_t count);
  idx_t DecodeObjects(DataChunk& output, idx_t count);
  idx_t ApplyFilters(DataChunk& output, idx_t count, bool filtered_columns_only,
                     optional_idx candidate_count = optional_idx());
  void FillRowNumbers(DataChunk& output, idx_t count);
  void ParseError(idx_t record, const JSONParseError& error,
                  const std::string& extra);
  void TransformError(idx_t record, const std::string& message);
  void ResetBatch();

 private:
  JsonScanGlobal& global;
  const JSONReaderOptions& options;
  RowWindow window;
  const char* data = nullptr;
  idx_t size = 0;
  const char* direct_base = nullptr;
  idx_t direct_offset = 0;
  idx_t direct_size = 0;
  std::shared_ptr<RowBytes> direct_clean;
  irs::TrackedVector<idx_t> direct_commas;
  idx_t cursor = 0;
  idx_t line_start = 0;
  idx_t limit = 0;
  idx_t file_offset = 0;
  idx_t unit = 0;
  idx_t begin = 0;
  idx_t unit_records = 0;
  optional_ptr<JSONStructureSample> sample;
  bool first = false;
  bool done = false;
  bool stopped = false;
  bool idle = false;
  bool after_comma = false;
  bool claimed = false;
  bool loaded = false;
  RowIntake intake;
  ArenaAllocator arena;
  JSONTreeParser parser;
  JSONStringWriter writer;
  JSONTransformOptions transform_options;
  PushedFilters pushed_filters;
  idx_t count = 0;
  idx_t batch_bytes = 0;
  idx_t starts[STANDARD_VECTOR_SIZE];
  idx_t wrapped_starts[STANDARD_VECTOR_SIZE];
  const char* lookup_records[STANDARD_VECTOR_SIZE];
  std::unique_ptr<RowLookup> row_lookup;
  irs::TrackedVector<std::shared_ptr<RowBytes>> lookup_segments;
  idx_t sizes[STANDARD_VECTOR_SIZE];
  idx_t lengths[STANDARD_VECTOR_SIZE];
  idx_t roots[STANDARD_VECTOR_SIZE];
  JSONParserBuffers direct_memory;
  simdjson::ondemand::parser direct_parser;
  simdjson::ondemand::parser walk_parser;
  std::vector<std::vector<JsonWalkTree>> walk_trees;
  JSONPathMatches<JSONPathLeaf> walk_matches;
  std::vector<JSONPathLeaf> walk_leaves;
  SelectionVector candidates;
  JsonFlags direct_found;
  irs::TrackedVector<JsonKeyHint> key_hints;
  irs::TrackedVector<JsonKeyHint> property_hints;
  std::vector<Vector*> string_targets;
  JsonDirectDecoder decoder;
  bool direct_unknown_error = false;
  bool direct_duplicate_error = false;
};

bool JsonDetectFormat(const char* data, idx_t size, bool complete,
                      bool ignore_errors, JSONTreeParser& parser,
                      JSONFormat& format, JSONRecordType& record_type);
bool JsonWalkPushdown(const Expression& expr);

}  // namespace duckdb

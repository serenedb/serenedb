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

#pragma once

#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/json/raw_reader.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/builtin/loader.hpp"

namespace duckdb {

class ClientContext;
struct CastLocalStateParameters;
struct JSONScanInfo;
class BuiltinFunctions;

// Scalar function stuff
struct JSONReadFunctionData : public FunctionData {
 public:
  JSONReadFunctionData(bool constant, std::string path_p, idx_t len,
                       JSONCommon::JSONPathType path_type);
  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other_p) const override;
  static JSONCommon::JSONPathType CheckPath(const Value& path_val,
                                            std::string& path, idx_t& len);
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);

 public:
  const bool constant;
  const JSONCommon::JSONPathType path_type;
  const std::string path;
  const idx_t len;
  JSONPath parsed;
  JSONPathTree tree;
};

struct JSONReadManyFunctionData : public FunctionData {
 public:
  JSONReadManyFunctionData(std::vector<std::string> paths_p,
                           std::vector<idx_t> lens_p);
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<JSONReadManyFunctionData>(paths, lens);
  }
  bool Equals(const FunctionData& other_p) const override;
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);

 public:
  const std::vector<std::string> paths;
  const std::vector<idx_t> lens;
  std::vector<JSONPath> parsed;
  JSONPathTree tree;
};

struct JSONFunctionLocalState : public FunctionLocalState {
 public:
  explicit JSONFunctionLocalState(
    Allocator& allocator, JSONReadFlags read_flags = JSONCommon::READ_FLAG);
  explicit JSONFunctionLocalState(ClientContext& context);
  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    return std::make_unique<JSONFunctionLocalState>(state.GetContext());
  }
  static std::unique_ptr<FunctionLocalState> InitCastLocalState(
    CastLocalStateParameters& parameters);
  static JSONFunctionLocalState& ResetAndGet(ExpressionState& state);

 public:
  const TimestampTzZone* Zone(ClientContext& context);
  ArenaAllocator& Results(Vector& strings);
  const JSONPathTree& RowTree(const string_t& path, bool integral);
  const JSONPathTree& RootTree();
  static JSONFunctionLocalState& ResetForComparison(ExpressionState& state) {
    auto& local = ResetAndGet(state);
    const auto flags = local.parser.Flags() | JSONReadFlags::NUMBER_AS_RAW |
                       JSONReadFlags::NORMALIZE_NUMBERS;
    local.parser.SetFlags(flags);
    local.second_parser.SetFlags(flags);
    return local;
  }
  template<JSONPathOutput OUTPUT>
  JSONPathMatches<typename JSONPathValue<OUTPUT>::T>& Matches() {
    return std::get<JSONPathMatches<typename JSONPathValue<OUTPUT>::T>>(
      matches);
  }

  std::shared_ptr<ArenaAllocator> results;
  ArenaAllocator arena;
  JSONTreeParser parser;
  JSONTreeParser second_parser;
  JSONStringWriter writer;
  std::tuple<JSONPathMatches<string_t>, JSONPathMatches<bool>,
             JSONPathMatches<uint64_t>, JSONPathMatches<JSONValueType>,
             JSONPathMatches<list_entry_t>>
    matches;
  JSONPath row_path;
  JSONPathTree row_tree;

 private:
  std::shared_ptr<const TimestampTzZone> zone;
  bool zone_ready = false;
};

class JSONFunctions {
 public:
  static std::vector<ScalarFunctionSet> GetScalarFunctions();
  static std::vector<PragmaFunctionSet> GetPragmaFunctions();
  static std::vector<TableFunctionSet> GetTableFunctions();
  static TableFunction GetJSONTableFunction(
    Identifier name, std::shared_ptr<JSONScanInfo> function_info);
  static CopyFunction GetJSONCopyFunction();
  static ScalarFunction GetJSONCopyToJSONFunction();
  static CopyFunction GetGeoJSONCopyFunction();
  static LogicalType GetJSONCopyPayloadType(const LogicalType& type);
  static std::unique_ptr<FunctionData> BindJSONCopyFormats(
    ClientContext& context, const std::string& date_format,
    const std::string& timestamp_format);
  static std::unique_ptr<FunctionData> BindGeoJSONCopy(
    ClientContext& context, const LogicalType& payload_type,
    optional_ptr<const std::string> geometry_column,
    optional_ptr<const std::string> id_column, bool write_bbox,
    const std::string& date_format, const std::string& timestamp_format);
  static void WriteJSONCopyRows(ClientContext& context,
                                const FunctionData& formats,
                                JSONFunctionLocalState& lstate, Vector& payload,
                                idx_t count, std::string_view separator,
                                message::Buffer& out);
  static void WriteGeoJSONCopyRows(ClientContext& context,
                                   const FunctionData& geojson,
                                   JSONFunctionLocalState& lstate,
                                   Vector& payload, idx_t count,
                                   std::string_view separator,
                                   message::Buffer& out);
  static void RegisterSimpleCastFunctions(BuiltinFunctions& loader);
  static void RegisterJSONCreateCastFunctions(BuiltinFunctions& loader);
  static void RegisterJSONTransformCastFunctions(BuiltinFunctions& loader);

 private:
  // Scalar functions
  static ScalarFunctionSet GetExtractFunction();
  static ScalarFunctionSet GetExtractStringFunction();

  static ScalarFunctionSet GetArrayFunction();
  static ScalarFunctionSet GetObjectFunction();
  static ScalarFunctionSet GetToJSONFunction();
  static ScalarFunctionSet GetArrayToJSONFunction();
  static ScalarFunctionSet GetRowToJSONFunction();
  static ScalarFunctionSet GetMergePatchFunction();
  static ScalarFunctionSet GetMergePatchDiffFunction();
  static ScalarFunctionSet GetDeepMergeFunction();

  static ScalarFunctionSet GetStructureFunction();
  static ScalarFunctionSet GetTransformFunction();
  static ScalarFunctionSet GetTransformStrictFunction();

  static ScalarFunctionSet GetAsGeoJSONFunction();
  static ScalarFunctionSet GetGeomFromGeoJSONFunction();

  static ScalarFunctionSet GetArrayLengthFunction();
  static ScalarFunctionSet GetContainsFunction();
  static ScalarFunctionSet GetExistsFunction();
  static ScalarFunctionSet GetKeysFunction();
  static ScalarFunctionSet GetTypeFunction();
  static ScalarFunctionSet GetValidFunction();
  static ScalarFunctionSet GetValueFunction();
  static ScalarFunctionSet GetSerializeSqlFunction();
  static ScalarFunctionSet GetDeserializeSqlFunction();
  static ScalarFunctionSet GetSerializePlanFunction();

  static ScalarFunctionSet GetPrettyPrintFunction();
  static ScalarFunctionSet GetNormalizeFunction();
  static ScalarFunctionSet GetStripNullsFunction();
  static ScalarFunctionSet GetInsertFunction();
  static ScalarFunctionSet GetRemoveFunction();
  static ScalarFunctionSet GetReplaceFunction();
  static ScalarFunctionSet GetSetFunction();

  static PragmaFunctionSet GetExecuteJsonSerializedSqlPragmaFunction();

  template<typename FUNCTION_INFO>
  static void AddAliases(const std::vector<std::string>& names,
                         FUNCTION_INFO fun,
                         std::vector<FUNCTION_INFO>& functions) {
    for (auto& name : names) {
      fun.name = Identifier(name);
      functions.push_back(fun);
    }
  }

 private:
  // Table functions
  static TableFunctionSet GetReadJSONObjectsFunction();
  static TableFunctionSet GetReadNDJSONObjectsFunction();
  static TableFunctionSet GetReadJSONObjectsAutoFunction();

  static TableFunctionSet GetReadJSONFunction();
  static TableFunctionSet GetReadNDJSONFunction();
  static TableFunctionSet GetReadJSONAutoFunction();
  static TableFunctionSet GetReadNDJSONAutoFunction();
  static TableFunction GetReadSingleJSONFileTableFunction(
    std::shared_ptr<JSONScanInfo> function_info);
  static TableFunctionSet GetReadSingleJSONFileFunction();

  static TableFunctionSet GetJSONEachFunction();
  static TableFunctionSet GetJSONTreeFunction();

  static TableFunctionSet GetExecuteJsonSerializedSqlFunction();
};

}  // namespace duckdb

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

#include "server/function/scalar/json/functions.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {

using JSONPathType = JSONCommon::JSONPathType;

JSONPathType JSONReadFunctionData::CheckPath(const Value& path_val,
                                             std::string& path, idx_t& len) {
  if (path_val.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("JSON path cannot be NULL"));
  }
  const auto path_str_val = path_val.DefaultCastAs(LogicalType::VARCHAR);
  auto path_str = path_str_val.GetValueUnsafe<string_t>();
  len = path_str.GetSize();
  const auto ptr = path_str.GetData();
  JSONPathType path_type = JSONPathType::REGULAR;
  // Copy over string to the bind data
  if (len != 0) {
    const auto text = path_str.AsView();
    switch (GetJSONPathForm(ptr, len, path_val.type().IsIntegral())) {
      case JSONPathForm::INDEX:
        path = absl::StrCat("$[", text, "]");
        break;
      case JSONPathForm::KEY:
        path = absl::StrCat(
          "$.\"", absl::StrReplaceAll(text, {{"\\", "\\\\"}, {"\"", "\\\""}}),
          "\"");
        break;
      default:
        path = text;
        break;
    }
    len = path.length();
    if (*path.c_str() == '$') {
      path_type = JSONCommon::ValidatePath(path.c_str(), len);
    }
  }
  return path_type;
}

JSONReadFunctionData::JSONReadFunctionData(bool constant, std::string path_p,
                                           idx_t len, JSONPathType path_type_p)
  : constant(constant),
    path_type(path_type_p),
    path(std::move(path_p)),
    len(len) {
  if (!constant) {
    return;
  }
  JSONCommon::ParsePath(path.c_str(), len, false, parsed);
  tree.Add(parsed.steps, 0);
}

std::unique_ptr<FunctionData> JSONReadFunctionData::Copy() const {
  return std::make_unique<JSONReadFunctionData>(constant, path, len, path_type);
}

bool JSONReadFunctionData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<JSONReadFunctionData>(other_p);
  return constant == other.constant && path == other.path && len == other.len &&
         path_type == other.path_type;
}

std::unique_ptr<FunctionData> JSONReadFunctionData::Bind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  bool constant = false;
  std::string path;
  idx_t len = 0;
  JSONPathType path_type = JSONPathType::REGULAR;
  auto path_val = input.TryGetConstant(1);
  if (path_val && !path_val->IsNull()) {
    constant = true;
    path_type = CheckPath(*path_val, path, len);
  }
  if (arguments[1]->GetReturnType().IsIntegral()) {
    bound_function.GetArguments()[1] = LogicalType::BIGINT;
  } else {
    bound_function.GetArguments()[1] = LogicalType::VARCHAR;
  }
  if (path_type == JSONCommon::JSONPathType::WILDCARD) {
    bound_function.SetReturnType(
      LogicalType::LIST(bound_function.GetReturnType()));
  }
  return std::make_unique<JSONReadFunctionData>(constant, std::move(path), len,
                                                path_type);
}

JSONReadManyFunctionData::JSONReadManyFunctionData(
  std::vector<std::string> paths_p, std::vector<idx_t> lens_p)
  : paths(std::move(paths_p)), lens(std::move(lens_p)), parsed(paths.size()) {
  for (idx_t i = 0; i < paths.size(); i++) {
    JSONCommon::ParsePath(paths[i].c_str(), lens[i], false, parsed[i]);
    tree.Add(parsed[i].steps, i);
  }
}

std::unique_ptr<FunctionData> JSONReadManyFunctionData::Copy() const {
  return std::make_unique<JSONReadManyFunctionData>(paths, lens);
}

bool JSONReadManyFunctionData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<JSONReadManyFunctionData>(other_p);
  return paths == other.paths && lens == other.lens;
}

std::unique_ptr<FunctionData> JSONReadManyFunctionData::Bind(
  BindScalarFunctionInput& input) {
  D_ASSERT(input.GetBoundFunction().GetArguments().size() == 2);

  std::vector<std::string> paths;
  std::vector<idx_t> lens;
  auto paths_val = input.GetConstant(1);

  lens.reserve(ListValue::GetChildren(paths_val).size());
  paths.reserve(ListValue::GetChildren(paths_val).size());
  for (auto& path_val : ListValue::GetChildren(paths_val)) {
    paths.emplace_back("");
    lens.push_back(0);
    if (JSONReadFunctionData::CheckPath(path_val, paths.back(), lens.back()) ==
        JSONPathType::WILDCARD) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "Cannot have wildcards in JSON path when supplying multiple paths"));
    }
  }

  return std::make_unique<JSONReadManyFunctionData>(std::move(paths),
                                                    std::move(lens));
}

JSONFunctionLocalState::JSONFunctionLocalState(Allocator& allocator,
                                               JSONReadFlags read_flags)
  : results(std::make_shared<ArenaAllocator>(allocator)),
    arena(allocator),
    parser(read_flags, allocator),
    second_parser(read_flags, allocator),
    writer(JSONCommon::WRITE_FLAG) {}

ArenaAllocator& JSONFunctionLocalState::Results(Vector& strings) {
  StringVector::AddAuxiliaryData(
    strings, std::make_unique<SharedDataHolder<ArenaAllocator>>(results));
  return *results;
}

const JSONPathTree& JSONFunctionLocalState::RowTree(const string_t& path,
                                                    bool integral) {
  if (JSONCommon::ParsePath(path.GetData(), path.GetSize(), integral,
                            row_path) == JSONPathType::WILDCARD) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("JSON path cannot contain wildcards if the path is "
                            "not a constant parameter"));
  }
  row_tree.Clear();
  row_tree.Add(row_path.steps, 0);
  return row_tree;
}

const JSONPathTree& JSONFunctionLocalState::RootTree() {
  row_path.steps.clear();
  row_tree.Clear();
  row_tree.Add(row_path.steps, 0);
  return row_tree;
}

static JSONReadFlags ClientReadFlags(ClientContext& context) {
  Value strict;
  if (sdb::ConnectionContext::Get(context).TryGetCurrentSetting(
        "json_strict_paths", strict) &&
      !strict.IsNull() && strict.GetValue<bool>()) {
    return JSONCommon::READ_FLAG | JSONReadFlags::VALIDATE_PATHS;
  }
  return JSONCommon::READ_FLAG;
}

JSONFunctionLocalState::JSONFunctionLocalState(ClientContext& context)
  : JSONFunctionLocalState(BufferAllocator::Get(context),
                           ClientReadFlags(context)) {}

const TimestampTzZone* JSONFunctionLocalState::Zone(ClientContext& context) {
  if (!zone_ready) {
    zone = context.TimeZone();
    zone_ready = true;
  }
  return zone.get();
}

std::unique_ptr<FunctionLocalState> JSONFunctionLocalState::Init(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  return std::make_unique<JSONFunctionLocalState>(state.GetContext());
}

std::unique_ptr<FunctionLocalState> JSONFunctionLocalState::InitCastLocalState(
  CastLocalStateParameters& parameters) {
  return parameters.context
           ? std::make_unique<JSONFunctionLocalState>(*parameters.context)
           : std::make_unique<JSONFunctionLocalState>(
               Allocator::DefaultAllocator());
}

JSONFunctionLocalState& JSONFunctionLocalState::ResetAndGet(
  ExpressionState& state) {
  auto& lstate = downCast<JSONFunctionLocalState>(
    *ExecuteFunctionState::GetFunctionState(state));
  lstate.arena.Reset();
  lstate.results->Reset();
  return lstate;
}

std::vector<ScalarFunctionSet> JSONFunctions::GetScalarFunctions() {
  std::vector<ScalarFunctionSet> functions;

  // Extract functions
  functions.push_back(GetExtractFunction());
  AddAliases({"json_extract_string", "->>"}, GetExtractStringFunction(),
             functions);

  // Create functions
  functions.push_back(GetArrayFunction());
  functions.push_back(GetObjectFunction());
  AddAliases({"to_json", "json_quote"}, GetToJSONFunction(), functions);
  functions.push_back(ScalarFunctionSet(GetJSONCopyToJSONFunction()));
  functions.push_back(GetArrayToJSONFunction());
  functions.push_back(GetRowToJSONFunction());
  functions.push_back(GetMergePatchFunction());
  functions.push_back(GetMergePatchDiffFunction());
  functions.push_back(GetDeepMergeFunction());

  // Structure/Transform
  functions.push_back(GetStructureFunction());
  functions.push_back(GetAsGeoJSONFunction());
  functions.push_back(GetGeomFromGeoJSONFunction());
  AddAliases({"json_transform", "from_json"}, GetTransformFunction(),
             functions);
  AddAliases({"json_transform_strict", "from_json_strict"},
             GetTransformStrictFunction(), functions);

  // Other
  functions.push_back(GetArrayLengthFunction());
  functions.push_back(GetContainsFunction());
  functions.push_back(GetExistsFunction());
  functions.push_back(GetKeysFunction());
  functions.push_back(GetTypeFunction());
  functions.push_back(GetValidFunction());
  functions.push_back(GetValueFunction());
  functions.push_back(GetSerializePlanFunction());
  functions.push_back(GetSerializeSqlFunction());
  functions.push_back(GetDeserializeSqlFunction());

  functions.push_back(GetPrettyPrintFunction());
  functions.push_back(GetNormalizeFunction());
  functions.push_back(GetStripNullsFunction());
  functions.push_back(GetInsertFunction());
  functions.push_back(GetRemoveFunction());
  functions.push_back(GetReplaceFunction());
  functions.push_back(GetSetFunction());

  return functions;
}

std::vector<PragmaFunctionSet> JSONFunctions::GetPragmaFunctions() {
  std::vector<PragmaFunctionSet> functions;
  functions.push_back(GetExecuteJsonSerializedSqlPragmaFunction());
  return functions;
}

std::vector<TableFunctionSet> JSONFunctions::GetTableFunctions() {
  std::vector<TableFunctionSet> functions;

  // Reads JSON as string
  functions.push_back(GetReadJSONObjectsFunction());
  functions.push_back(GetReadNDJSONObjectsFunction());
  functions.push_back(GetReadJSONObjectsAutoFunction());

  // Read JSON as columnar data
  functions.push_back(GetReadJSONFunction());
  functions.push_back(GetReadNDJSONFunction());
  functions.push_back(GetReadJSONAutoFunction());
  functions.push_back(GetReadNDJSONAutoFunction());
  functions.push_back(GetReadSingleJSONFileFunction());

  // Table in-out
  functions.push_back(GetJSONEachFunction());
  functions.push_back(GetJSONTreeFunction());

  // Serialized plan
  functions.push_back(GetExecuteJsonSerializedSqlFunction());

  return functions;
}

static bool CastVarcharToJSON(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters) {
  auto& lstate = downCast<JSONFunctionLocalState>(*parameters.local_state);

  bool success = true;
  UnaryExecutor::Execute<string_t, string_t>(
    source, result, count, [&](string_t input) -> std::optional<string_t> {
      auto data = input.GetData();
      const auto length = input.GetSize();

      JSONParseError error;
      if (!lstate.parser.IsValid(data, length, error)) {
        if (success) {
          HandleCastError::AssignError(
            JSONCommon::FormatParseError(data, length, error), parameters,
            ERRCODE_INVALID_TEXT_REPRESENTATION);
          success = false;
        }
        return std::nullopt;
      }

      return input;
    });
  StringVector::AddHeapReference(result, source);
  return success;
}

template<bool IS_JSON>
static bool CastJSONList(Vector& source, Vector& result, idx_t count,
                         CastParameters&) {
  static constexpr std::string_view NULL_STRING = IS_JSON ? "null" : "NULL";
  static constexpr std::string_view SEPARATOR = IS_JSON ? "," : ", ";

  auto input_jsons = source.Values<VectorListType<string_t>>();
  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t r = 0; r < count; r++) {
    auto entry = input_jsons[r];
    if (!entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }
    // Compute len (start with [] and ,)
    idx_t len = 2;
    bool seen_value = false;
    for (auto child : entry.GetChildValues()) {
      if (seen_value) {
        len += SEPARATOR.size();
      }
      if (child.IsValid()) {
        len += child.GetValue().GetSize();
      } else {
        len += NULL_STRING.size();
      }
      seen_value = true;
    }

    // Allocate string
    auto& res = result_data.WriteEmptyString(len);
    auto ptr = res.GetDataWriteable();

    // Populate string
    *ptr++ = '[';
    seen_value = false;
    for (auto child : entry.GetChildValues()) {
      if (seen_value) {
        ptr = absl::c_copy(SEPARATOR, ptr);
      }
      if (child.IsValid()) {
        auto& input_json = child.GetValue();
        memcpy(ptr, input_json.GetData(), input_json.GetSize());
        ptr += input_json.GetSize();
      } else {
        ptr = absl::c_copy(NULL_STRING, ptr);
      }
      seen_value = true;
    }
    *ptr = ']';

    res.Finalize();
  }
  return true;
}

static bool StartsArrayLiteral(const string_t& input) {
  const auto data = input.GetData();
  const auto size = input.GetSize();
  const idx_t pos = JsonSkipSpace(data, size, 0);
  return pos < size && data[pos] == '{';
}

static std::optional<list_entry_t> CastArrayLiteralToJSONList(
  const string_t& input, Vector& result, JSONFunctionLocalState& lstate,
  CastParameters& parameters, bool& success) {
  const auto current_size = ListVector::GetListSize(result);
  auto& child = ListVector::GetChildMutable(result);
  idx_t end = current_size;
  std::string error_message;
  if (!VectorStringToList::SplitStringList(input, end, child, parameters)) {
    error_message = absl::StrCat("Type VARCHAR with value '", input.AsView(),
                                 "' can't be cast to the destination type ",
                                 result.GetType().ToString());
  }
  const auto elements = FlatVector::GetData<string_t>(child);
  for (idx_t i = current_size; error_message.empty() && i < end; i++) {
    JSONParseError error;
    if (!FlatVector::IsNull(child, i) &&
        !lstate.parser.IsValid(elements[i].GetData(), elements[i].GetSize(),
                               error)) {
      error_message = JSONCommon::FormatParseError(
        elements[i].GetData(), elements[i].GetSize(), error);
    }
  }
  if (!error_message.empty()) {
    for (idx_t i = current_size; i < end; i++) {
      FlatVector::SetNull(child, i, false);
    }
    if (success) {
      HandleCastError::AssignError(error_message, parameters,
                                   ERRCODE_INVALID_TEXT_REPRESENTATION);
      success = false;
    }
    return std::nullopt;
  }
  ListVector::SetListSize(result, end);
  return list_entry_t{current_size, end - current_size};
}

static bool CastVarcharToJSONList(Vector& source, Vector& result, idx_t count,
                                  CastParameters& parameters) {
  auto& lstate = downCast<JSONFunctionLocalState>(*parameters.local_state);

  bool success = true;
  StringVector::AddHeapReference(ListVector::GetChildMutable(result), source);
  UnaryExecutor::Execute<string_t, list_entry_t>(
    source, result, count,
    [&](const string_t& input) -> std::optional<list_entry_t> {
      if (StartsArrayLiteral(input)) {
        return CastArrayLiteralToJSONList(input, result, lstate, parameters,
                                          success);
      }
      // Figure out if the cast can succeed
      JSONParseError error;
      const auto doc =
        JSONCommon::ReadDocumentUnsafe(lstate.parser, input, error);
      if (!doc || doc->type != JSONValueType::ARRAY) {
        if (success) {
          if (!doc) {
            HandleCastError::AssignError(
              JSONCommon::FormatParseError(input.GetData(), input.GetSize(),
                                           error),
              parameters, ERRCODE_INVALID_TEXT_REPRESENTATION);
          } else {
            const bool truncated = input.GetSize() > 50;
            HandleCastError::AssignError(
              absl::StrCat(
                "Cannot cast to list of JSON. Input \"",
                input.AsView().substr(0, truncated ? 47 : input.GetSize()),
                truncated ? "...\"" : "\""),
              parameters, ERRCODE_INVALID_PARAMETER_VALUE);
          }
          success = false;
        }
        return std::nullopt;
      }

      auto current_size = ListVector::GetListSize(result);
      const idx_t arr_len = doc->size;
      const auto new_size = current_size + arr_len;

      // Grow list if needed
      if (ListVector::GetListCapacity(result) < new_size) {
        ListVector::Reserve(result, new_size);
      }

      // Populate list
      auto& child = ListVector::GetChildMutable(result);
      const auto result_jsons = FlatVector::GetDataMutable<string_t>(child);
      idx_t arr_idx = 0;
      for (auto& val : doc->Elements()) {
        result_jsons[current_size + arr_idx++] =
          JSONCommon::WriteVal(val, lstate.writer, child);
      }

      // Update size
      ListVector::SetListSize(result, current_size + arr_len);

      return list_entry_t{current_size, arr_len};
    });

  return success;
}

void JSONFunctions::RegisterSimpleCastFunctions(BuiltinFunctions& loader) {
  auto& casts = CastFunctionSet::Get();
  const auto json_list = LogicalType::LIST(LogicalType::JSON());

  // JSON to VARCHAR is basically free
  loader.AddCastFunction(LogicalType::JSON(), LogicalType::VARCHAR,
                         DefaultCasts::ReinterpretCast, 1);

  // VARCHAR to JSON requires a parse so it's not free. Let's make it 1 more
  // than a cast to STRUCT
  const auto varchar_to_json_cost =
    casts.ImplicitCastCost(LogicalType::SQLNULL, LogicalTypeId::STRUCT) + 1;
  BoundCastInfo varchar_to_json_info(
    CastVarcharToJSON, nullptr, JSONFunctionLocalState::InitCastLocalState);
  loader.AddCastFunction(LogicalType::VARCHAR, LogicalType::JSON(),
                         std::move(varchar_to_json_info), varchar_to_json_cost);

  // Register NULL to JSON with a different cost than NULL to VARCHAR so the
  // binder can disambiguate functions
  const auto null_to_json_cost =
    casts.ImplicitCastCost(LogicalType::SQLNULL, LogicalTypeId::VARCHAR) + 1;
  loader.AddCastFunction(LogicalType::SQLNULL, LogicalType::JSON(),
                         DefaultCasts::TryVectorNullCast, null_to_json_cost);

  // JSON[] to VARCHAR (this needs a special case otherwise the cast will escape
  // quotes)
  const auto json_list_to_varchar_cost =
    casts.ImplicitCastCost(json_list, LogicalTypeId::VARCHAR) - 1;
  loader.AddCastFunction(json_list, LogicalTypeId::VARCHAR, CastJSONList<false>,
                         json_list_to_varchar_cost);

  // JSON[] to JSON is allowed implicitly
  loader.AddCastFunction(json_list, LogicalType::JSON(), CastJSONList<true>,
                         100);

  // VARCHAR to JSON[] (also needs a special case otherwise we get a VARCHAR ->
  // VARCHAR[] cast first)
  const auto varchar_to_json_list_cost =
    casts.ImplicitCastCost(LogicalType::VARCHAR, json_list) - 1;
  BoundCastInfo varchar_to_json_list_info(
    CastVarcharToJSONList, nullptr, JSONFunctionLocalState::InitCastLocalState);
  loader.AddCastFunction(LogicalType::VARCHAR, json_list,
                         std::move(varchar_to_json_list_info),
                         varchar_to_json_list_cost);
}

}  // namespace duckdb

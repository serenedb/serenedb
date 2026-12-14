//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/message_buffer.hpp"
#include "iresearch/formats/value_text.hpp"
#include "iresearch/main/extension/extension_loader.hpp"
#include "iresearch/function/replacement_scan.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/common/json_raw_reader.hpp"
#include "iresearch/json/json_common.hpp"

namespace duckdb {

class TableRef;
class Expression;
class ClientContext;
struct ReplacementScanData;
class CastFunctionSet;
struct CastParameters;
struct CastLocalStateParameters;
struct JSONScanInfo;
class BuiltinFunctions;

// Scalar function stuff
struct JSONReadFunctionData : public FunctionData {
public:
	JSONReadFunctionData(bool constant, string path_p, idx_t len, JSONCommon::JSONPathType path_type);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
	static JSONCommon::JSONPathType CheckPath(const Value &path_val, string &path, idx_t &len);
	static unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);

public:
	const bool constant;
	const string path;
	const JSONCommon::JSONPathType path_type;
	const idx_t len;
	JSONPath parsed;
	JSONPathTree tree;
};

struct JSONReadManyFunctionData : public FunctionData {
public:
	JSONReadManyFunctionData(vector<string> paths_p, vector<idx_t> lens_p);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
	static unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);

public:
	const vector<string> paths;
	const vector<idx_t> lens;
	vector<JSONPath> parsed;
	JSONPathTree tree;
};

struct JSONFunctionLocalState : public FunctionLocalState {
public:
	explicit JSONFunctionLocalState(irs::TrackedAllocator<> allocator, JSONReadFlags read_flags = JSONCommon::READ_FLAG);
	explicit JSONFunctionLocalState(ClientContext &context);
	static unique_ptr<FunctionLocalState> Init(ExpressionState &state, const BoundFunctionExpression &expr,
	                                           FunctionData *bind_data);
	static unique_ptr<FunctionLocalState> InitCastLocalState(CastLocalStateParameters &parameters);
	static JSONFunctionLocalState &ResetAndGet(ExpressionState &state);

public:
	const TimestampTzZone *Zone(ClientContext &context);
	ArenaAllocator &Results(Vector &strings);
	const JSONPathTree &RowTree(const string_t &path, bool integral);
	const JSONPathTree &RootTree();
	template <JSONPathOutput OUTPUT>
	JSONPathMatches<typename JSONPathValue<OUTPUT>::T> &Matches() {
		return std::get<JSONPathMatches<typename JSONPathValue<OUTPUT>::T>>(matches);
	}

	shared_ptr<ArenaAllocator> results;
	ArenaAllocator arena;
	JSONTreeParser parser;
	JSONTreeParser second_parser;
	JSONStringWriter writer;
	std::tuple<JSONPathMatches<string_t>, JSONPathMatches<bool>, JSONPathMatches<uint64_t>,
	           JSONPathMatches<JSONValueType>, JSONPathMatches<list_entry_t>>
	    matches;
	JSONPath row_path;
	JSONPathTree row_tree;

private:
	shared_ptr<const TimestampTzZone> zone;
	bool zone_ready = false;
};

class JSONFunctions {
public:
	static vector<ScalarFunctionSet> GetScalarFunctions();
	static vector<PragmaFunctionSet> GetPragmaFunctions();
	static vector<TableFunctionSet> GetTableFunctions();
	static unique_ptr<TableRef> ReadJSONReplacement(ClientContext &context, ReplacementScanInput &input,
	                                                optional_ptr<ReplacementScanData> data);
	static TableFunction GetJSONTableFunction(Identifier name, shared_ptr<JSONScanInfo> function_info);
	static CopyFunction GetJSONCopyFunction();
	static ScalarFunction GetJSONCopyToJSONFunction();
	static CopyFunction GetGeoJSONCopyFunction();
	static LogicalType GetJSONCopyPayloadType(ClientContext &context, const LogicalType &type);
	static unique_ptr<FunctionData> BindJSONCopyFormats(ClientContext &context, const string &date_format,
	                                                    const string &timestamp_format);
	static unique_ptr<FunctionData> BindGeoJSONCopy(ClientContext &context, const LogicalType &payload_type,
	                                                optional_ptr<const string> geometry_column,
	                                                optional_ptr<const string> id_column, bool write_bbox,
	                                                const string &date_format, const string &timestamp_format);
	static void WriteJSONCopyRows(ClientContext &context, const FunctionData &formats, JSONFunctionLocalState &lstate,
	                              Vector &payload, idx_t count, std::string_view separator, message::Buffer &out);
	static void WriteGeoJSONCopyRows(ClientContext &context, const FunctionData &geojson,
	                                 JSONFunctionLocalState &lstate, Vector &payload, idx_t count,
	                                 std::string_view separator, message::Buffer &out);
	//! Validation callback for the json_geometry_format setting, so an invalid value is rejected by SET rather
	//! than by every subsequent conversion
	static void ValidateGeometryFormat(ClientContext &context, SetScope scope, Value &parameter);
	static void RegisterSimpleCastFunctions(ExtensionLoader &loader);
	static void RegisterJSONCreateCastFunctions(ExtensionLoader &loader);
	static void RegisterJSONTransformCastFunctions(ExtensionLoader &loader);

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

	template <class FUNCTION_INFO>
	static void AddAliases(const vector<string> &names, FUNCTION_INFO fun, vector<FUNCTION_INFO> &functions) {
		for (auto &name : names) {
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
	static TableFunction GetReadSingleJSONFileTableFunction(shared_ptr<JSONScanInfo> function_info);
	static TableFunctionSet GetReadSingleJSONFileFunction();

	static TableFunctionSet GetJSONEachFunction();
	static TableFunctionSet GetJSONTreeFunction();

	static TableFunctionSet GetExecuteJsonSerializedSqlFunction();
};

} // namespace duckdb

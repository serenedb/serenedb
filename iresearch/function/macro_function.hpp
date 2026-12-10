//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/macro_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/acl.hpp"
#include "iresearch/common/enums/sql_compatibility.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {
class Binder;
class FunctionExpression;
class MacroCatalogEntry;

class ScalarMacroFunction;

enum class MacroType : uint8_t { VOID_MACRO = 0, TABLE_MACRO = 1, SCALAR_MACRO = 2 };

struct MacroBoundArguments {
	vector<bool> bind_in_place;
	vector<unique_ptr<Expression>> positional;
	identifier_map_t<unique_ptr<Expression>> named;
};

struct MacroBindResult {
	explicit MacroBindResult(string error_p) : error(std::move(error_p)) {
	}
	explicit MacroBindResult(idx_t function_idx) : function_idx(function_idx) {
	}

	optional_idx function_idx;
	string error;
};

class MacroFunction {
public:
	explicit MacroFunction(MacroType type);

	//! The type
	MacroType type;
	//! The parameters (ColumnRefExpression)
	vector<unique_ptr<ParsedExpression>> parameters;
	//! The default values of the parameters
	InsertionOrderPreservingMap<unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> default_parameters;
	//! The types of the parameters
	vector<LogicalType> types;
	vector<LogicalType> return_types;
	vector<string> return_names;
	string parameter_modes;
	//! Whether this overload is a procedure (CALL only, not usable in SELECT/FROM)
	bool is_procedure = false;
	bool strict = false;
	bool security_definer = false;
	FunctionStability stability = FunctionStability::VOLATILE;
	vector<string> config;
	string source;
	idx_t oid = 0;
	Permissions permissions;
	Value comment;

public:
	virtual ~MacroFunction() {
	}

	void CopyProperties(MacroFunction &other) const;

	virtual unique_ptr<MacroFunction> Copy() const = 0;

	vector<LogicalType> ParameterTypes() const;
	bool HasParameterTypes(const vector<LogicalType> &parameter_types) const;
	static string ParameterTypesToString(const vector<LogicalType> &parameter_types);
	static LogicalType WithoutTypmod(const LogicalType &type, optional_ptr<ClientContext> context = nullptr);
	static bool IsVoid(const LogicalType &type);
	static bool ResultNeedsCast(const LogicalType &result, const LogicalType &declared);
	LogicalType ResultType() const;

	vector<unique_ptr<ParsedExpression>> GetPositionalParametersForSerialization(Serializer &serializer) const;
	void FinalizeDeserialization();

	static MacroBindResult BindMacroFunction(
	    Binder &binder, const MacroCatalogEntry &macro, FunctionExpression &function_expr,
	    vector<unique_ptr<ParsedExpression>> &positional_arguments,
	    InsertionOrderPreservingMap<unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> &named_arguments,
	    idx_t depth, optional_ptr<vector<DummyBinding>> lambda_bindings = nullptr,
	    optional_ptr<ExpressionBinder> argument_binder = nullptr,
	    optional_ptr<MacroBoundArguments> bound_arguments = nullptr);
	static optional_idx Cost(ClientContext &context, const MacroCatalogEntry &macro,
	                         const vector<LogicalType> &arguments);
	static unique_ptr<DummyBinding>
	CreateDummyBinding(const MacroFunction &macro_def, const Identifier &name,
	                   vector<unique_ptr<ParsedExpression>> &positional_arguments,
	                   InsertionOrderPreservingMap<unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>>
	                       &named_arguments);

	virtual string ToSQL() const;

	virtual void Serialize(Serializer &serializer) const;
	static unique_ptr<MacroFunction> Deserialize(Deserializer &deserializer);

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast macro to type - macro type mismatch");
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast macro to type - macro type mismatch");
		}
		return reinterpret_cast<const TARGET &>(*this);
	}
};

} // namespace duckdb

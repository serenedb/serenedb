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
	std::vector<bool> bind_in_place;
	std::vector<std::unique_ptr<Expression>> positional;
	identifier_map_t<std::unique_ptr<Expression>> named;
};

struct MacroBindResult {
	explicit MacroBindResult(std::string error_p) : error(std::move(error_p)) {
	}
	explicit MacroBindResult(idx_t function_idx) : function_idx(function_idx) {
	}

	optional_idx function_idx;
	std::string error;
};

class MacroFunction {
public:
	explicit MacroFunction(MacroType type);

	//! The type
	MacroType type;
	//! The parameters (ColumnRefExpression)
	std::vector<std::unique_ptr<ParsedExpression>> parameters;
	//! The default values of the parameters
	InsertionOrderPreservingMap<std::unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> default_parameters;
	//! The types of the parameters
	std::vector<LogicalType> types;
	std::vector<LogicalType> return_types;
	std::vector<std::string> return_names;
	std::string parameter_modes;
	//! Whether this overload is a procedure (CALL only, not usable in SELECT/FROM)
	bool is_procedure = false;
	bool strict = false;
	bool security_definer = false;
	FunctionStability stability = FunctionStability::VOLATILE;
	std::vector<std::string> config;
	std::string source;
	idx_t oid = 0;
	Permissions permissions;
	Value comment;

public:
	virtual ~MacroFunction() {
	}

	void CopyProperties(MacroFunction &other) const;

	virtual std::unique_ptr<MacroFunction> Copy() const = 0;

	const Identifier &ParameterName(idx_t index) const;
	optional_idx FindParameter(const Identifier &name) const;
	std::vector<LogicalType> ParameterTypes() const;
	bool HasParameterTypes(const std::vector<LogicalType> &parameter_types) const;
	static std::string ParameterTypesToString(const std::vector<LogicalType> &parameter_types);
	static LogicalType WithoutTypmod(const LogicalType &type, optional_ptr<ClientContext> context = nullptr);
	static bool IsVoid(const LogicalType &type);
	static bool ResultNeedsCast(const LogicalType &result, const LogicalType &declared);
	LogicalType ResultType() const;

	static MacroBindResult BindMacroFunction(
	    Binder &binder, const MacroCatalogEntry &macro, FunctionExpression &function_expr,
	    std::vector<std::unique_ptr<ParsedExpression>> &positional_arguments,
	    InsertionOrderPreservingMap<std::unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>> &named_arguments,
	    idx_t depth, optional_ptr<std::vector<DummyBinding>> lambda_bindings = nullptr,
	    optional_ptr<ExpressionBinder> argument_binder = nullptr,
	    optional_ptr<MacroBoundArguments> bound_arguments = nullptr);
	static optional_idx Cost(ClientContext &context, const MacroCatalogEntry &macro,
	                         const std::vector<LogicalType> &arguments);
	static std::unique_ptr<DummyBinding>
	CreateDummyBinding(const MacroFunction &macro_def, const Identifier &name,
	                   std::vector<std::unique_ptr<ParsedExpression>> &positional_arguments,
	                   InsertionOrderPreservingMap<std::unique_ptr<ParsedExpression>, Identifier, identifier_map_t<idx_t>>
	                       &named_arguments);

	virtual std::string ToSQL() const;

	virtual void Serialize(Serializer &serializer) const;
	static std::unique_ptr<MacroFunction> Deserialize(Deserializer &deserializer);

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

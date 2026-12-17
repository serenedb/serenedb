#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/parser/parsed_data/create_function_info.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/catalog/default/default_functions.hpp"

namespace duckdb {

//------------------------------------------------------------------------------
// Function Builder
//------------------------------------------------------------------------------

class ScalarFunctionBuilder;
class AggregateFunctionBuilder;
class MacroFunctionBuilder;

class FunctionBuilder {
public:
	template <class CALLBACK>
	static void RegisterScalar(BuiltinFunctions &loader, const char *name, CALLBACK &&callback);

	template <class CALLBACK>
	static void RegisterAggregate(BuiltinFunctions &loader, const char *name, CALLBACK &&callback);

	template <class CALLBACK>
	static void RegisterMacro(BuiltinFunctions &loader, const char *name, CALLBACK &&callback);

	// TODO:
	static void AddTableFunctionDocs(BuiltinFunctions &loader, const char *name, const char *desc, const char *example,
	                                 const InsertionOrderPreservingMap<std::string> &tags);

	static std::string RemoveIndentAndTrailingWhitespace(const char *str);

private:
	static void Register(BuiltinFunctions &loader, const char *name, ScalarFunctionBuilder &builder);
	static void Register(BuiltinFunctions &loader, const char *name, AggregateFunctionBuilder &builder);
	static void Register(BuiltinFunctions &loader, const char *name, MacroFunctionBuilder &builder);
};

//------------------------------------------------------------------------------
// Scalar Function Variant Builder
//------------------------------------------------------------------------------

class ScalarFunctionVariantBuilder {
	friend class ScalarFunctionBuilder;

public:
	void AddParameter(const char *name, const LogicalType &type);
	void SetReturnType(LogicalType type);
	void SetFunction(scalar_function_t fn);
	void SetInit(init_local_state_t init);
	void SetBind(bind_scalar_function_t bind);
	void SetSerialize(function_serialize_t serialize);
	void SetDeserialize(function_deserialize_t deserialize);
	void SetFilterPrune(propagate_filter_t filter_prune);
	void SetDescription(const std::string &desc);
	void SetExample(const std::string &ex);
	void CanThrowErrors();

private:
	explicit ScalarFunctionVariantBuilder() : function({}, LogicalTypeId::INVALID, nullptr) {
	}

	ScalarFunction function;
	FunctionDescription description = {};
};

inline void ScalarFunctionVariantBuilder::AddParameter(const char *name, const LogicalType &type) {
	function.GetSignature().AddParameter(Identifier(name), type);
	description.parameter_names.emplace_back(name);
	description.parameter_types.emplace_back(type);
}

inline void ScalarFunctionVariantBuilder::SetReturnType(LogicalType type) {
	function.SetReturnType(std::move(type));
}

inline void ScalarFunctionVariantBuilder::SetFunction(scalar_function_t fn) {
	function.SetFunctionCallback(fn);
}

inline void ScalarFunctionVariantBuilder::SetInit(init_local_state_t init) {
	function.SetInitStateCallback(init);
}

inline void ScalarFunctionVariantBuilder::SetBind(bind_scalar_function_t bind) {
	function.SetBindCallback(bind);
}
inline void ScalarFunctionVariantBuilder::SetSerialize(function_serialize_t serialize) {
	function.SetSerializeCallback(serialize);
}
inline void ScalarFunctionVariantBuilder::SetDeserialize(function_deserialize_t deserialize) {
	function.SetDeserializeCallback(deserialize);
}

inline void ScalarFunctionVariantBuilder::SetFilterPrune(propagate_filter_t filter_prune) {
	function.SetFilterPruneCallback(filter_prune);
}

inline void ScalarFunctionVariantBuilder::SetDescription(const std::string &desc) {
	description.description = desc;
}

inline void ScalarFunctionVariantBuilder::SetExample(const std::string &ex) {
	description.examples.emplace_back(ex);
}

inline void ScalarFunctionVariantBuilder::CanThrowErrors() {
	function.SetFallible();
}

//------------------------------------------------------------------------------
// Scalar Function Builder
//------------------------------------------------------------------------------

class ScalarFunctionBuilder {
	friend class FunctionBuilder;

public:
	template <class CALLBACK>
	void AddVariant(CALLBACK &&callback);
	void SetTag(const std::string &key, const std::string &value);
	void SetDescription(const std::string &desc);
	void SetExample(const std::string &ex);

private:
	explicit ScalarFunctionBuilder(const char *name) : set(name) {
	}

	ScalarFunctionSet set;
	std::vector<FunctionDescription> descriptions = {};
	InsertionOrderPreservingMap<std::string> tags = {};

	// If not set by a variant
	std::string default_description;
	std::string default_example;
};

inline void ScalarFunctionBuilder::SetDescription(const std::string &desc) {
	default_description = FunctionBuilder::RemoveIndentAndTrailingWhitespace(desc.c_str());
}

inline void ScalarFunctionBuilder::SetExample(const std::string &ex) {
	default_example = FunctionBuilder::RemoveIndentAndTrailingWhitespace(ex.c_str());
}

inline void ScalarFunctionBuilder::SetTag(const std::string &key, const std::string &value) {
	tags[key] = value;
}

template <class CALLBACK>
void ScalarFunctionBuilder::AddVariant(CALLBACK &&callback) {
	ScalarFunctionVariantBuilder builder;

	callback(builder);

	// A return type is required
	if (builder.function.GetReturnType().id() == LogicalTypeId::INVALID) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Return type not set in ScalarFunctionBuilder::AddVariant"));
	}

	// Add the new variant to the set
	set.AddFunction(std::move(builder.function));

	// Add the description
	descriptions.emplace_back(std::move(builder.description));
}

//------------------------------------------------------------------------------
// Macro
//------------------------------------------------------------------------------
class MacroFunctionBuilder {
	friend class FunctionBuilder;

public:
	void AddDefinition(const std::vector<std::string> &parameters, const std::string &body, const char *desc = nullptr,
	                   const char *example = nullptr) {
		macros.push_back({parameters, body, desc, example});
	}

private:
	struct MacroDef {
		std::vector<std::string> parameters;
		std::string body;
		const char *description;
		const char *example;
	};

	std::vector<MacroDef> macros;
};

//------------------------------------------------------------------------------
// Aggregate
//------------------------------------------------------------------------------

class AggregateFunctionBuilder {
	friend class FunctionBuilder;

public:
	void SetTag(const std::string &key, const std::string &value);
	void SetDescription(const std::string &desc);
	void SetExample(const std::string &ex);
	void SetFunction(const AggregateFunction &function);
	void CanThrowErrors();

private:
	explicit AggregateFunctionBuilder(const char *name) : set(name) {
	}
	std::string description;
	std::string example;
	InsertionOrderPreservingMap<std::string> tags;
	AggregateFunctionSet set;
};

inline void AggregateFunctionBuilder::SetFunction(const AggregateFunction &function) {
	set.AddFunction(function);
}

inline void AggregateFunctionBuilder::SetDescription(const std::string &desc) {
	description = desc;
}
inline void AggregateFunctionBuilder::SetExample(const std::string &ex) {
	example = ex;
}
inline void AggregateFunctionBuilder::SetTag(const std::string &key, const std::string &value) {
	tags[key] = value;
}

inline void AggregateFunctionBuilder::CanThrowErrors() {
	set.ApplyToFunctions([](AggregateFunction &function) { function.SetFallible(); });
}

//------------------------------------------------------------------------------
// Function Builder Methods
//------------------------------------------------------------------------------

template <class CALLBACK>
void FunctionBuilder::RegisterScalar(BuiltinFunctions &loader, const char *name, CALLBACK &&callback) {
	ScalarFunctionBuilder builder(name);
	callback(builder);

	Register(loader, name, builder);
}

template <class CALLBACK>
void FunctionBuilder::RegisterAggregate(BuiltinFunctions &loader, const char *name, CALLBACK &&callback) {
	AggregateFunctionBuilder builder(name);
	callback(builder);
	Register(loader, name, builder);
}

template <class CALLBACK>
void FunctionBuilder::RegisterMacro(BuiltinFunctions &loader, const char *name, CALLBACK &&callback) {
	MacroFunctionBuilder builder;
	callback(builder);
	Register(loader, name, builder);
}

} // namespace duckdb

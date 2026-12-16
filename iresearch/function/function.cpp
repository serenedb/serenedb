#include "iresearch/function/function.hpp"

#include "iresearch/common/types/hash.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/function_list.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

TypedKwarg::TypedKwarg(Identifier name_p, LogicalType type_p) : name(std::move(name_p)), type(std::move(type_p)) {
}

TypedKwargs &TypedKwargs::Add(Identifier name, LogicalType type) {
	options.emplace_back(std::move(name), std::move(type));
	return *this;
}

TypedKwargs &TypedKwargs::Alias(Identifier alias) {
	if (options.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("TypedKwargs::Alias called before any option was added"));
	}
	options.back().aliases.push_back(std::move(alias));
	return *this;
}

TypedKwargs TypedKwargs::Merge(const TypedKwargs &other) const {
	auto result = *this;
	result.options.insert(result.options.end(), other.options.begin(), other.options.end());
	return result;
}

optional_ptr<const TypedKwarg> TypedKwargs::Find(const Identifier &name) const {
	// names are matched case-insensitively, like parameter names
	for (auto &option : options) {
		if (option.name == name) {
			return option;
		}
		for (auto &alias : option.aliases) {
			if (alias == name) {
				return option;
			}
		}
	}
	return nullptr;
}

const std::vector<TypedKwarg> &TypedKwargs::GetOptions() const {
	return options;
}

void TypedKwargs::Verify() const {
	identifier_set_t names;
	for (auto &option : options) {
		if (!names.insert(option.name).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("Duplicate option name: ", SQLQuotedIdentifier::ToString(option.name)));
		}
		for (auto &alias : option.aliases) {
			if (!names.insert(alias).second) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Duplicate option name: ", SQLQuotedIdentifier::ToString(alias)));
			}
		}
	}
}

std::vector<Identifier> TypedKwargs::GetNames() const {
	std::vector<Identifier> result;
	for (auto &option : options) {
		result.push_back(option.name);
		for (auto &alias : option.aliases) {
			result.push_back(alias);
		}
	}
	return result;
}

bool FunctionProperties::operator==(const FunctionProperties &rhs) const {
	return stability == rhs.stability && null_handling == rhs.null_handling && errors == rhs.errors &&
	       collation_handling == rhs.collation_handling && capture_argument_aliases == rhs.capture_argument_aliases &&
	       requires_expression_names == rhs.requires_expression_names &&
	       requires_ordered_execution == rhs.requires_ordered_execution && parallel_unsafe == rhs.parallel_unsafe &&
	       lazy_arguments == rhs.lazy_arguments;
}

FunctionData::~FunctionData() {
}

bool FunctionData::Equals(const FunctionData *left, const FunctionData *right) {
	if (left == right) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	return left->Equals(*right);
}

TableFunctionData::~TableFunctionData() {
}

std::unique_ptr<FunctionData> TableFunctionData::Copy() const {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Copy not supported for TableFunctionData"));
}

bool TableFunctionData::Equals(const FunctionData &other) const {
	return false;
}

bool FunctionData::SupportStatementCache() const {
	return true;
}

bool FunctionData::ReadsParametersAtExecution() const {
	return false;
}

bool FunctionData::RegistersDataVersions() const {
	return false;
}

bool FunctionData::IsPointRead() const {
	return false;
}

Function::Function(Identifier name_p) : name(std::move(name_p)) {
}
Function::~Function() {
}

SimpleFunction::SimpleFunction(Identifier name_p, FunctionSignature signature_p)
    : Function(std::move(name_p)), signature(std::move(signature_p)) {
}

SimpleFunction::SimpleFunction(Identifier name_p, std::vector<LogicalType> arguments_p, LogicalType return_type,
                               LogicalType varargs_p)
    : Function(std::move(name_p)), signature(std::move(arguments_p), std::move(return_type)) {
	if (varargs_p.id() != LogicalTypeId::INVALID) {
		signature.AddArgs("args", varargs_p).AddKwargs("kwargs", std::move(varargs_p));
	}
}

SimpleFunction::~SimpleFunction() {
}

static bool RequiresCatalogAndSchemaNamePrefix(const Identifier &catalog_name, const Identifier &schema_name) {
	return !catalog_name.empty() && catalog_name != Identifier::SystemCatalog() && !schema_name.empty() &&
	       schema_name != Identifier::DefaultSchema();
}

std::string FunctionParameter::ToString() const {
	if (kind == FunctionParameterKind::VAR_POSITIONAL) {
		return absl::StrCat("*", SQLIdentifier::ToString(name), " ", type.ToString());
	}
	if (kind == FunctionParameterKind::VAR_KEYWORD) {
		return absl::StrCat("**", SQLIdentifier::ToString(name), " ", type.ToString());
	}
	if (default_value) {
		return absl::StrCat(SQLIdentifier::ToString(name), " ", type.ToString(), " := ", default_value->ToString());
	}
	return absl::StrCat(SQLIdentifier::ToString(name), " ", type.ToString());
}

// signatures are copied and moved freely - keep the move cheap
static_assert(std::is_nothrow_move_constructible<FunctionSignature>::value, "FunctionSignature must stay movable");
static_assert(std::is_nothrow_move_assignable<FunctionSignature>::value, "FunctionSignature must stay movable");

auto FunctionSignature::AddTypedKwargs(Identifier name, TypedKwargs schema) -> FunctionSignature & {
	typed_kwargs = std::make_shared<TypedKwargs>(std::move(schema));
	return AddKwargs(std::move(name), LogicalType::ANY);
}

auto FunctionSignature::WithTypedKwargs(Identifier name, const std::function<void(TypedKwargs &)> &configure)
    -> FunctionSignature & {
	TypedKwargs schema;
	configure(schema);
	return AddTypedKwargs(std::move(name), std::move(schema));
}

auto FunctionSignature::ExtendTypedKwargs(const std::function<void(TypedKwargs &)> &configure) -> FunctionSignature & {
	if (!typed_kwargs) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("ExtendTypedKwargs called on a signature without typed \"**kwargs\""));
	}
	if (typed_kwargs.use_count() > 1) {
		// other signatures copied from this one share its schema - extend a copy of it
		typed_kwargs = std::make_shared<TypedKwargs>(*typed_kwargs);
	}
	configure(*typed_kwargs);
	return *this;
}

std::string FunctionSignature::ToString() const {
	// A keyword-only parameter that no "*args" precedes closes the positional parameters by itself, which Python
	// spells as a bare "*" in that position; a "/" likewise closes the positional-only parameters
	const auto positional_only_count = GetPositionalOnlyParameterCount();
	auto needs_separator = !GetArgs();
	idx_t param_idx = 0;
	const auto params = absl::StrJoin(parameters, ", ", [&](std::string *out, const FunctionParameter &param) {
		if (param_idx++ == positional_only_count && positional_only_count > 0) {
			absl::StrAppend(out, "/, ");
		}
		if (needs_separator && param.GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
			absl::StrAppend(out, "*, ");
			needs_separator = false;
		}
		absl::StrAppend(out, param.ToString());
	});
	const std::string_view closing =
	    positional_only_count > 0 && positional_only_count == parameters.size() ? ", /)" : ")";
	if (!return_type.IsValid()) {
		return absl::StrCat("(", params, closing);
	}
	return absl::StrCat("(", params, closing, " -> ", return_type.ToString());
}

std::string SimpleFunction::ToString() const {
	if (RequiresCatalogAndSchemaNamePrefix(GetCatalogName(), GetSchemaName())) {
		return absl::StrCat(SQLIdentifier::ToString(GetCatalogName()), ".", SQLIdentifier::ToString(GetSchemaName()),
		                    ".", SQLIdentifier::ToString(name), signature.ToString());
	}
	return absl::StrCat(SQLIdentifier::ToString(name.GetIdentifierName()), signature.ToString());
}

// add your initializer for new functions here
void BuiltinFunctions::Initialize() {
	RegisterSQLiteFunctions();
	RegisterReadFunctions();
	RegisterTableFunctions();
	RegisterArrowFunctions();

	RegisterPragmaFunctions();

	RegisterCopyFunctions();

	// initialize collations
	AddCollation("nocase", LowerFun::GetFunction(), true);
	AddCollation("noaccent", StripAccentsFun::GetFunction(), true);
	AddCollation("nfc", NFCNormalizeFun::GetFunction());

	FunctionList::RegisterFunctions(*this, FunctionList::GetInternalFunctionList());
}

LogicalType FunctionSignature::LambdaSourceType() {
	return LogicalType(LogicalTypeId::VARCHAR).WithAlias("lambda");
}

void FunctionSignature::FillNamedDefaults(ClientContext &context, named_argument_map_t &named_parameters) const {
	// keyword-only parameters are slots, bound in the order they are declared - the arguments "**kwargs" receives
	// follow them in the order they were passed
	named_argument_map_t result;
	for (auto &param : parameters) {
		if (param.GetKind() != FunctionParameterKind::KEYWORD_ONLY) {
			continue;
		}
		auto entry = named_parameters.find(param.GetName());
		if (entry != named_parameters.end()) {
			result.insert(param.GetName(), std::move(entry->second));
		} else if (param.HasDefaultValue()) {
			result.insert(param.GetName(),
			              FunctionBinder::CastToParameterType(context, *param.GetDefaultValue(), param.GetType()));
		}
	}
	if (result.empty()) {
		return;
	}
	for (auto &entry : named_parameters) {
		if (!result.contains(entry.first)) {
			result.insert(entry.first, std::move(entry.second));
		}
	}
	named_parameters = std::move(result);
}

void FunctionSignature::Verify() const {
	// Check for duplicate parameter names
	identifier_set_t seen_names;
	for (const auto &param : parameters) {
		if (seen_names.find(param.GetName()) != seen_names.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("Duplicate parameter name: ", SQLQuotedIdentifier::ToString(param.GetName())));
		}
		seen_names.insert(param.GetName());
	}

	// Also check for default values that are not at the end of the positional parameters
	bool found_default_value = false;
	for (const auto &param : parameters) {
		if (param.GetKind() != FunctionParameterKind::STANDARD) {
			continue;
		}
		if (param.HasDefaultValue()) {
			found_default_value = true;
		} else if (found_default_value) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("Parameters with default values must be at the end of the parameter list. Parameter ",
			                        SQLQuotedIdentifier::ToString(param.GetName()),
			                        " does not have a default value but follows a parameter with a default value."));
		}
	}

	// And that the parameter kinds are in order:
	// positional-only, "/", standard parameters, "*args", keyword-only parameters, "**kwargs"
	bool found_args = false;
	bool found_kwargs = false;
	bool found_keyword_only = false;
	bool found_standard = false;
	for (const auto &param : parameters) {
		if (found_kwargs) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("Parameter '", param.ToString(), "' follows '**kwargs', which must be the last parameter"));
		}
		if (param.IsVariadic() && param.HasDefaultValue()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("Variadic parameter '", param.ToString(), "' cannot have a default value"));
		}
		switch (param.GetKind()) {
		case FunctionParameterKind::POSITIONAL_ONLY:
			if (found_standard || found_args || found_keyword_only) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Positional-only parameter '", param.ToString(),
				                        "' must be declared before every parameter that can be passed by name"));
			}
			break;
		case FunctionParameterKind::STANDARD:
			if (found_args || found_keyword_only) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Parameter '", param.ToString(), "' follows '*args' and must therefore be keyword-only"));
			}
			found_standard = true;
			break;
		case FunctionParameterKind::VAR_POSITIONAL:
			if (found_args) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("A function signature can only have one '*args' parameter"));
			}
			if (found_keyword_only) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Parameter '", param.ToString(), "' cannot follow a keyword-only parameter"));
			}
			found_args = true;
			break;
		case FunctionParameterKind::VAR_KEYWORD:
			found_kwargs = true;
			break;
		case FunctionParameterKind::KEYWORD_ONLY:
			found_keyword_only = true;
			break;
		}
	}

	if (typed_kwargs) {
		if (!found_kwargs) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
			                ERR_MSG("A function signature with options must have a '**kwargs' parameter"));
		}
		typed_kwargs->Verify();
		// a named argument binds to a parameter of its name first, so an option of the same name is never reached
		for (auto &param : parameters) {
			if (param.AcceptsName() && typed_kwargs->Find(param.GetName())) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
				                ERR_MSG("Option ", SQLQuotedIdentifier::ToString(param.GetName()),
				                        " has the same name as a parameter"));
			}
		}
	}
}

std::string Function::CallToString(const Identifier &catalog_name, const Identifier &schema_name, const Identifier &name,
                              const std::vector<LogicalType> &arguments,
                              const std::vector<std::pair<Identifier, LogicalType>> &named_arguments,
                              const LogicalType &varargs) {
	const auto positional = absl::StrJoin(arguments, ", ", ToStringFormatter());
	const auto named =
	    absl::StrJoin(named_arguments, ", ", [](std::string *out, const std::pair<Identifier, LogicalType> &arg) {
		    absl::StrAppend(out, SQLQuotedIdentifier::ToString(arg.first), " := ", arg.second.ToString());
	    });
	const auto variadic = varargs.IsValid() ? absl::StrCat("[", varargs.ToString(), "...]") : std::string();
	const std::string_view named_separator = arguments.empty() || named_arguments.empty() ? "" : ", ";
	const std::string_view variadic_separator =
	    variadic.empty() || (arguments.empty() && named_arguments.empty()) ? "" : ", ";
	if (RequiresCatalogAndSchemaNamePrefix(catalog_name, schema_name)) {
		return absl::StrCat(catalog_name.GetIdentifierName(), ".", schema_name.GetIdentifierName(), ".",
		                    name.GetIdentifierName(), "(", positional, named_separator, named, variadic_separator,
		                    variadic, ")");
	}
	return absl::StrCat(name.GetIdentifierName(), "(", positional, named_separator, named, variadic_separator,
	                    variadic, ")");
}

std::string Function::CallToString(const Identifier &catalog_name, const Identifier &schema_name, const Identifier &name,
                              const std::vector<LogicalType> &arguments, const LogicalType &varargs,
                              const LogicalType &return_type) {
	std::string result =
	    CallToString(catalog_name, schema_name, name, arguments, std::vector<std::pair<Identifier, LogicalType>> {}, varargs);
	absl::StrAppend(&result, " -> ", return_type.ToString());
	return result;
}

hash_t BoundSimpleFunction::Hash() const {
	hash_t hash = return_type.Hash();
	for (auto &arg : arguments) {
		hash = duckdb::CombineHash(hash, arg.Hash());
	}
	return hash;
}

std::string BoundSimpleFunction::ToString() const {
	return Function::CallToString(GetCatalogName(), GetSchemaName(), GetName(), arguments, LogicalTypeId::INVALID,
	                              return_type);
}

bool FunctionSignature::IsSameOverload(const FunctionSignature &other) const {
	// the parameters a caller can pass by position, "*args" and "**kwargs", in declaration order
	auto ordered = [](const FunctionSignature &signature) {
		std::vector<std::reference_wrapper<const FunctionParameter>> result;
		for (auto &param : signature.GetParameters()) {
			if (param.GetKind() != FunctionParameterKind::KEYWORD_ONLY) {
				result.push_back(param);
			}
		}
		return result;
	};
	auto lhs_ordered = ordered(*this);
	auto rhs_ordered = ordered(other);
	if (lhs_ordered.size() != rhs_ordered.size()) {
		return false;
	}
	for (idx_t i = 0; i < lhs_ordered.size(); i++) {
		auto &lhs = lhs_ordered[i].get();
		auto &rhs = rhs_ordered[i].get();
		// a positional-only and a standard parameter both take a position, which is all a call can tell apart
		auto takes_position = lhs.AcceptsPosition();
		if (takes_position != rhs.AcceptsPosition() || (!takes_position && lhs.GetKind() != rhs.GetKind())) {
			return false;
		}
		if (lhs.GetType() != rhs.GetType()) {
			return false;
		}
	}
	// the keyword-only parameters, by name
	auto keywords = [](const FunctionSignature &signature) {
		identifier_map_t<LogicalType> result;
		for (auto &param : signature.GetParameters()) {
			if (param.GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
				result.emplace(param.GetName(), param.GetType());
			}
		}
		return result;
	};
	auto lhs_keywords = keywords(*this);
	auto rhs_keywords = keywords(other);
	if (lhs_keywords.size() != rhs_keywords.size()) {
		return false;
	}
	for (auto &entry : lhs_keywords) {
		auto match = rhs_keywords.find(entry.first);
		if (match == rhs_keywords.end() || match->second != entry.second) {
			return false;
		}
	}
	return true;
}

//----------------------------------------------------------------------------------------------------------------------
// Bind Function Input
//----------------------------------------------------------------------------------------------------------------------
std::unique_ptr<Expression> BindFunctionInput::CastToParameter(idx_t arg_idx) const {
	auto &types = function.GetArguments();
	auto &expr = *arguments[arg_idx];
	if (arg_idx >= types.size() || !types[arg_idx].IsComplete() || expr.GetReturnType() == types[arg_idx]) {
		return nullptr;
	}
	return BoundCastExpression::AddCastToType(context, expr.Copy(), types[arg_idx]);
}

Value BindFunctionInput::GetConstant(idx_t arg_idx, bool accept_null) const {
	if (arg_idx >= arguments.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG(SQLQuotedIdentifier::ToString(function.GetName()), ": Argument index ", arg_idx,
		                        " is out of range"));
	}
	const auto &expr = *arguments[arg_idx];
	// an unresolved parameter or an as-yet-unknown type (e.g. a macro/prepared argument) - defer binding
	if (expr.HasParameter() || expr.GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	}
	// Use the argument name if available, otherwise use the argument index
	std::string argument_name;
	if (argument_names && arg_idx < argument_names->size() && !argument_names->at(arg_idx).empty()) {
		argument_name = absl::StrCat("The ", SQLQuotedIdentifier::ToString(argument_names->at(arg_idx)), " argument");
	} else {
		argument_name = absl::StrCat("Argument #", arg_idx + 1);
	}
	if (!expr.IsFoldable()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
		                ERR_MSG(argument_name, " in function ", SQLQuotedIdentifier::ToString(function.GetName()),
		                        " must be a constant expression"),
		                CURSOR_POS(expr.GetQueryLocation()));
	}
	const auto cast = CastToParameter(arg_idx);
	auto value = ExpressionExecutor::EvaluateScalar(context, cast ? *cast : expr);
	if (!accept_null && value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG(argument_name, " in function ", SQLQuotedIdentifier::ToString(function.GetName()),
		                        " must not be NULL"),
		                CURSOR_POS(expr.GetQueryLocation()));
	}
	return value;
}

std::optional<Value> BindFunctionInput::TryGetConstant(idx_t arg_idx) const {
	if (arg_idx >= arguments.size()) {
		return {};
	}
	const auto &expr = *arguments[arg_idx];
	if (expr.HasParameter() || expr.GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		return {};
	}
	if (!expr.IsFoldable()) {
		return {};
	}
	const auto cast = CastToParameter(arg_idx);
	Value result;
	if (!ExpressionExecutor::TryEvaluateFoldable(context, cast ? *cast : expr, result)) {
		return {};
	}
	return result;
}

} // namespace duckdb

#include "iresearch/function/function_binder.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/cast_rules.hpp"
#include "iresearch/function/macro_function.hpp"
#include "iresearch/function/type_constructor.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>
#include <absl/container/btree_map.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

FunctionBinder::FunctionBinder(ClientContext &context_p) : binder(nullptr), context(context_p) {
}
FunctionBinder::FunctionBinder(Binder &binder_p) : binder(&binder_p), context(binder_p.context) {
}

static void Execute(optional_ptr<Binder> binder, ClientContext &context, const CatalogEntry &function) {
	if (binder) {
		binder->Execute(function);
	} else {
		Check<AclMode::Execute>(context, Role(context), function).Require();
	}
}

// Split the full (maybe-named) argument list into positional types + named (name, type) pairs.
// Returns false if a positional argument follows a named one, which is not allowed.
static bool TrySplitArgumentTypes(const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &arguments,
                                  std::vector<LogicalType> &positional, std::vector<std::pair<Identifier, LogicalType>> &named) {
	for (auto &arg : arguments) {
		auto type = ExpressionBinder::GetExpressionReturnType(*arg.second);
		if (!arg.first.empty()) {
			named.emplace_back(arg.first, std::move(type));
			continue;
		}
		if (named.empty()) {
			positional.push_back(std::move(type));
			continue;
		}
		// a positional argument cannot follow a named one
		return false;
	}
	return true;
}

// Split the full (maybe-named) argument list into the positional + named (keyword) children.
static auto SplitArguments(std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments)
    -> std::pair<std::vector<std::unique_ptr<Expression>>, std::vector<std::pair<Identifier, std::unique_ptr<Expression>>>> {
	std::vector<std::unique_ptr<Expression>> regular_args;
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args;

	for (auto &arg : arguments) {
		if (!arg.first.empty()) {
			keyword_args.push_back(std::move(arg));
			continue;
		}
		if (keyword_args.empty()) {
			regular_args.push_back(std::move(arg.second));
			continue;
		}
		// Defensive: a positional argument following a named one should already have been rejected during binding
		// (see TrySplitArgumentTypes / BindFunctionWithImplicitNaming).
		throw BinderException(arg.second->GetQueryLocation(),
		                      "Positional argument '%s' cannot follow named arguments in a function call.",
		                      arg.second->ToString());
	}

	return {std::move(regular_args), std::move(keyword_args)};
}

int64_t FunctionOverloads::ImplicitCastCost(optional_ptr<ClientContext> context, const LogicalType &source,
                                            const LogicalType &target) {
	if (context) {
		return CastFunctionSet::ImplicitCastCost(*context, source, target);
	}
	// without a context we can only consider the built-in cast rules - no registered casts are reachable
	return CastRules::ImplicitCast(source, target);
}

optional_idx FunctionOverloads::Cost(optional_ptr<ClientContext> context, const SimpleFunction &func,
                                     const std::vector<LogicalType> &arguments,
                                     const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) {
	const auto &sig = func.GetSignature();

	// Compute total number of arguments passed
	const auto received_arg_count = static_cast<idx_t>(arguments.size() + named_arguments.size());

	// And the maximum number of arguments the function can accept
	const auto positional_count = sig.GetPositionalParameterCount();
	const auto args_param = sig.GetArgs();
	const auto kwargs_param = sig.GetKwargs();

	idx_t maximum_arg_count = NumericLimits<idx_t>::Maximum();
	if (!args_param && !kwargs_param) {
		maximum_arg_count = sig.GetParameterCount();
	}

	// Every parameter without a default has to be filled by the call, either from its position or by its name.
	// Counting the arguments instead would let a named argument stand in for a required positional parameter, so
	// that f(a, *, opt := NULL) matched a call f(opt := 1) that cannot fill "a" just as well as f(*, opt := NULL).
	for (idx_t i = 0; i < sig.GetParameterCount(); i++) {
		auto &param = sig.GetParameter(i);
		if (param.IsVariadic() || param.HasDefaultValue()) {
			continue;
		}
		if (param.AcceptsPosition() && i < arguments.size()) {
			continue;
		}
		bool filled = false;
		if (param.AcceptsName()) {
			for (auto &named_arg : named_arguments) {
				if (named_arg.first == param.GetName()) {
					filled = true;
					break;
				}
			}
		}
		if (!filled) {
			// This parameter cannot be filled by the call, so this function cannot be a match.
			return optional_idx();
		}
	}

	if (received_arg_count > maximum_arg_count) {
		// We have more arguments than the function can take, so this function cannot be a match.
		return optional_idx();
	}

	if (arguments.size() > positional_count && !args_param) {
		// There is no "*args" to receive the extra positional arguments
		return optional_idx();
	}

	idx_t cost = 0;
	bool has_parameter = false;

	for (idx_t i = 0; i < arguments.size(); i++) {
		if (arguments[i].id() == LogicalTypeId::UNKNOWN) {
			has_parameter = true;
			continue;
		}

		auto &arg_type = i < positional_count ? sig.GetParameter(i).GetType() : args_param->GetType();

		int64_t cast_cost = ImplicitCastCost(context, arguments[i], arg_type);
		if (cast_cost >= 0) {
			// we can implicitly cast, add the cost to the total cost
			cost += idx_t(cast_cost);
		} else {
			// we can't implicitly cast: throw an error
			return optional_idx();
		}
	}

	// Now check the named arguments
	for (idx_t i = 0; i < named_arguments.size(); i++) {
		auto &named_arg = named_arguments[i];
		auto opt_param_idx = sig.GetParameterIndexByName(named_arg.first);

		if (!opt_param_idx.IsValid()) {
			if (!kwargs_param) {
				// no parameter with this name, and no "**kwargs" to receive it
				return optional_idx();
			}
			// the options of "**kwargs" do not select the overload - they are checked once it is chosen
			int64_t cast_cost = ImplicitCastCost(context, named_arg.second, kwargs_param->GetType());
			if (cast_cost >= 0) {
				// we can implicitly cast, add the cost to the total cost
				cost += static_cast<idx_t>(cast_cost);
			} else {
				// we can't implicitly cast: throw an error
				return optional_idx();
			}
		} else {
			// This parameter might technically be invalid, in that it may point to a parameter that has already
			// been filled by a positional argument. However, we will catch that later when we actually bind the
			// argument expressions to construct the bound function expression. At that point we will also have more
			// context so we can give a better error message.
			const auto param_idx = opt_param_idx.GetIndex();
			auto &param = sig.GetParameter(param_idx);

			if (param.GetKind() == FunctionParameterKind::STANDARD && param_idx < arguments.size()) {
				// If already covered by a positional argument, skip the cost check here.
				continue;
			}

			int64_t cast_cost = ImplicitCastCost(context, named_arg.second, param.GetType());
			if (cast_cost >= 0) {
				cost += idx_t(cast_cost);
			} else {
				// A named argument reaches its parameter only by an implicit cast, exactly like a positional one
				return optional_idx();
			}
		}
	}

	if (has_parameter) {
		// all arguments are implicitly castable and there is a parameter - return 0 as cost
		return 0;
	}
	return cost;
}

//! A list of an aliased type, at any depth
static bool IsAliasedList(const LogicalType &type) {
	if (type.id() != LogicalTypeId::LIST) {
		return false;
	}
	auto &element = ListType::GetChildType(type);
	return element.HasAlias() || IsAliasedList(element);
}

static bool IsAliasedArgument(const LogicalType &argument) {
	return argument.HasAlias() || IsAliasedList(argument);
}

//! An argument prices a type-scoped signature when it is of one of the signature's types, or when it is a list of an
//! aliased type that casts to one implicitly
static bool IsParameterType(optional_ptr<ClientContext> context, const FunctionSignature &signature,
                            const LogicalType &argument) {
	if (!IsAliasedArgument(argument)) {
		return false;
	}
	const bool list = !argument.HasAlias();
	for (auto &parameter : signature.GetParameters()) {
		auto &type = parameter.GetType();
		if (type == argument || (argument.HasExtensionInfo() && type == argument.WithExtensionInfo(nullptr))) {
			return true;
		}
		if (list && type.HasAlias() && FunctionOverloads::ImplicitCastCost(context, argument, type) >= 0) {
			return true;
		}
	}
	return false;
}

static bool HasAliasedArgument(const std::vector<LogicalType> &arguments,
                               const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) {
	for (auto &argument : arguments) {
		if (IsAliasedArgument(argument)) {
			return true;
		}
	}
	for (auto &named_argument : named_arguments) {
		if (IsAliasedArgument(named_argument.second)) {
			return true;
		}
	}
	return false;
}

static bool IsPriced(optional_ptr<ClientContext> context, const FunctionSignature &signature, bool aliased_argument,
                     const std::vector<LogicalType> &arguments,
                     const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) {
	if (!signature.IsTypeScoped()) {
		return true;
	}
	if (!aliased_argument) {
		return false;
	}
	for (auto &argument : arguments) {
		if (IsParameterType(context, signature, argument)) {
			return true;
		}
	}
	for (auto &named_argument : named_arguments) {
		if (IsParameterType(context, signature, named_argument.second)) {
			return true;
		}
	}
	return false;
}

//! Suggests the closest parameter name for the first named argument that no overload accepts
template <class T>
static std::string UnknownNamedArgumentHint(const FunctionSet<T> &functions,
                                       const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) {
	for (auto &named_argument : named_arguments) {
		bool accepted = false;
		std::vector<std::string> names;
		for (auto &function : functions.functions) {
			auto &signature = function->GetSignature();
			if (signature.GetKwargs() || signature.GetParameterIndexByName(named_argument.first).IsValid()) {
				accepted = true;
				break;
			}
			for (auto &param : signature.GetParameters()) {
				if (!param.IsVariadic() && param.HasDefaultValue()) {
					names.push_back(param.GetName().GetIdentifierName());
				}
			}
		}
		if (accepted) {
			continue;
		}
		const auto closest = StringUtil::TopNJaroWinkler(names, named_argument.first, 1);
		if (!closest.empty()) {
			return absl::StrCat("\nDid you mean \"", closest[0], "\"?");
		}
	}
	return std::string();
}

template <class T>
std::vector<idx_t> FunctionOverloads::Candidates(optional_ptr<ClientContext> context, const Identifier &name,
                                            const FunctionSet<T> &functions, const std::vector<LogicalType> &arguments,
                                            const std::vector<std::pair<Identifier, LogicalType>> &named_arguments,
                                            ErrorData &error) {
	optional_idx best_function;
	idx_t lowest_cost = NumericLimits<idx_t>::Maximum();
	std::vector<idx_t> candidate_functions;
	const bool aliased_argument = HasAliasedArgument(arguments, named_arguments);
	for (idx_t f_idx = 0; f_idx < functions.functions.size(); f_idx++) {
		auto &func = *functions.functions[f_idx];
		if (!IsPriced(context, func.GetSignature(), aliased_argument, arguments, named_arguments)) {
			if (!aliased_argument) {
				break;
			}
			continue;
		}
		// check the arguments of the function
		auto bind_cost = Cost(context, func, arguments, named_arguments);
		if (!bind_cost.IsValid()) {
			// auto casting was not possible
			continue;
		}
		auto cost = bind_cost.GetIndex();
		if (cost == lowest_cost) {
			candidate_functions.push_back(f_idx);
			continue;
		}
		if (cost > lowest_cost) {
			continue;
		}
		candidate_functions.clear();
		lowest_cost = cost;
		best_function = f_idx;
	}
	if (!best_function.IsValid()) {
		if (functions.no_match_error) {
			functions.no_match_error(context, functions, arguments, named_arguments);
		}
		// no matching function was found, throw an error
		std::vector<std::string> candidates;
		Identifier catalog_name;
		Identifier schema_name;
		for (auto &f : functions.functions) {
			if (catalog_name.empty() && !f->GetCatalogName().empty()) {
				catalog_name = f->GetCatalogName();
			}
			if (schema_name.empty() && !f->GetSchemaName().empty()) {
				schema_name = f->GetSchemaName();
			}
			if (IsPriced(context, f->GetSignature(), aliased_argument, arguments, named_arguments)) {
				candidates.push_back(f->ToString());
			}
		}
		error = ErrorData(BinderException::NoMatchingFunction(catalog_name, schema_name, name, arguments,
		                                                      named_arguments, candidates));
		const auto hint = UnknownNamedArgumentHint(functions, named_arguments);
		if (!hint.empty()) {
			error = ErrorData(error.Type(), error.RawMessage() + hint);
		}
		return candidate_functions;
	}
	candidate_functions.push_back(best_function.GetIndex());
	return candidate_functions;
}

template <class T>
static optional_idx
MultipleCandidateException(const Identifier &catalog_name, const Identifier &schema_name, const Identifier &name,
                           const FunctionSet<T> &functions, const std::vector<idx_t> &candidate_functions,
                           const std::vector<LogicalType> &arguments,
                           const std::vector<std::pair<Identifier, LogicalType>> &named_arguments, ErrorData &error) {
	D_ASSERT(functions.functions.size() > 1);
	// there are multiple possible function definitions
	// throw an exception explaining which overloads are there
	error = ErrorData(
	    ExceptionType::BINDER,
	    absl::StrCat("Could not choose a best candidate function for the function call \"",
	                 Function::CallToString(catalog_name, schema_name, name, arguments, named_arguments),
	                 "\". In order to select one, please add explicit type casts.\n\tCandidate functions:\n",
	                 absl::StrJoin(candidate_functions, "", [&](std::string *out, idx_t conf) {
		                 absl::StrAppend(out, "\t", functions.GetFunctionByOffset(conf)->ToString(), "\n");
	                 })));
	return optional_idx();
}

template <class T>
static optional_idx CheapestCandidate(optional_ptr<ClientContext> context, const FunctionSet<T> &functions,
                                      const std::vector<idx_t> &candidate_functions, const std::vector<LogicalType> &arguments,
                                      const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) {
	optional_idx best_function;
	idx_t lowest_cost = NumericLimits<idx_t>::Maximum();
	bool tied = false;
	for (auto f_idx : candidate_functions) {
		auto cost = FunctionOverloads::Cost(context, *functions.functions[f_idx], arguments, named_arguments);
		if (!cost.IsValid() || cost.GetIndex() > lowest_cost) {
			continue;
		}
		tied = cost.GetIndex() == lowest_cost;
		if (!tied) {
			lowest_cost = cost.GetIndex();
			best_function = f_idx;
		}
	}
	return tied ? optional_idx() : best_function;
}

namespace {

const LogicalType &PositionalType(const FunctionSignature &signature, idx_t position) {
	return position < signature.GetPositionalParameterCount() ? signature.GetParameter(position).GetType()
	                                                          : signature.GetArgs()->GetType();
}

bool TakesText(const LogicalType &type) {
	return type == LogicalTypeId::VARCHAR ||
	       (type.id() == LogicalTypeId::LIST && type.HasParameters() && TakesText(ListType::GetChildType(type)));
}

optional_ptr<const Value> ConstantOf(const Expression &argument) {
	if (argument.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	    argument.GetReturnType().id() == LogicalTypeId::SQLNULL) {
		return argument.Cast<BoundConstantExpression>().GetValue();
	}
	return ExpressionBinder::UntypedConstant(argument);
}

template <typename Get>
std::vector<optional_ptr<const Value>> CollectConstants(idx_t count, const Get &get) {
	std::vector<optional_ptr<const Value>> constants;
	for (idx_t i = 0; i < count; i++) {
		if (const auto constant = get(i)) {
			constants.resize(count);
			constants[i] = constant;
		}
	}
	return constants;
}

} // namespace

template <class T>
static optional_idx SelectForUnknownArguments(optional_ptr<ClientContext> context, const FunctionSet<T> &functions,
                                              const std::vector<idx_t> &candidate_functions,
                                              const std::vector<LogicalType> &arguments,
                                              const std::vector<std::pair<Identifier, LogicalType>> &named_arguments) {
	LogicalType known;
	bool shared = true;
	for (auto &argument : arguments) {
		if (argument.IsUnknown()) {
			continue;
		}
		auto type = LogicalType::NormalizeType(argument);
		if (!known.IsValid()) {
			known = std::move(type);
		} else if (known != type) {
			shared = false;
		}
	}
	auto assumed = arguments;
	if (known.IsValid() && shared) {
		for (auto &argument : assumed) {
			if (argument.IsUnknown()) {
				argument = known;
			}
		}
		auto selected = CheapestCandidate(context, functions, candidate_functions, assumed, named_arguments);
		if (selected.IsValid()) {
			return selected;
		}
		assumed = arguments;
	}
	for (idx_t i = 0; i < assumed.size(); i++) {
		if (!assumed[i].IsUnknown()) {
			continue;
		}
		optional_ptr<const LogicalType> expected;
		optional_ptr<const LogicalType> text;
		bool agreed = true;
		for (auto f_idx : candidate_functions) {
			auto &type = PositionalType(functions.functions[f_idx]->GetSignature(), i);
			if (type == LogicalTypeId::VARCHAR || (!text && TakesText(type))) {
				text = &type;
			}
			if (!expected) {
				expected = &type;
			} else if (*expected != type) {
				agreed = false;
			}
		}
		if (text) {
			assumed[i] = *text;
		} else if (agreed && expected && expected->id() != LogicalTypeId::ANY && !expected->IsTemplated()) {
			assumed[i] = *expected;
		} else {
			return optional_idx();
		}
	}
	return CheapestCandidate(context, functions, candidate_functions, assumed, named_arguments);
}

namespace {

template <typename T>
optional_idx SelectForConstants(ClientContext &context, const FunctionSet<T> &functions,
                                const std::vector<LogicalType> &arguments,
                                const std::vector<std::pair<Identifier, LogicalType>> &named_arguments,
                                std::span<const optional_ptr<const Value>> constants, optional_idx selected) {
	const auto reads_constants = [&](idx_t f_idx) {
		auto &signature = functions.functions[f_idx]->GetSignature();
		for (idx_t i = 0; i < constants.size(); i++) {
			if (constants[i] && !ExpressionBinder::ReadsAs(context, *constants[i], PositionalType(signature, i))) {
				return false;
			}
		}
		return true;
	};
	const auto competes = [&](const auto &function) {
		auto &signature = function->GetSignature();
		auto &chosen = functions.functions[selected.GetIndex()]->GetSignature();
		bool expects_other_type = false;
		for (idx_t i = 0; i < constants.size(); i++) {
			if (i >= signature.GetPositionalParameterCount() && !signature.GetArgs()) {
				return false;
			}
			expects_other_type |= constants[i] && PositionalType(signature, i) != PositionalType(chosen, i);
		}
		return expects_other_type;
	};
	if (functions.functions.size() < 2 || !absl::c_linear_search(constants, nullptr) ||
	    (selected.IsValid() &&
	     (absl::c_none_of(functions.functions, competes) || reads_constants(selected.GetIndex())))) {
		return selected;
	}
	std::vector<idx_t> readable;
	for (idx_t f_idx = 0; f_idx < functions.functions.size(); f_idx++) {
		if (FunctionOverloads::Cost(context, *functions.functions[f_idx], arguments, named_arguments).IsValid() &&
		    reads_constants(f_idx)) {
			readable.push_back(f_idx);
		}
	}
	auto best = CheapestCandidate(context, functions, readable, arguments, named_arguments);
	if (!best.IsValid()) {
		auto untyped = arguments;
		for (idx_t i = 0; i < constants.size(); i++) {
			if (constants[i]) {
				untyped[i] = LogicalType::UNKNOWN;
			}
		}
		best = SelectForUnknownArguments(context, functions, readable, untyped, named_arguments);
	}
	return best.IsValid() ? best : selected;
}

} // namespace

template <class T>
optional_idx FunctionOverloads::Select(optional_ptr<ClientContext> context, const Identifier &name,
                                       const FunctionSet<T> &functions, const std::vector<LogicalType> &arguments,
                                       const std::vector<std::pair<Identifier, LogicalType>> &named_arguments, ErrorData &error,
                                       bool infer_parameters) {
	auto candidate_functions = Candidates(context, name, functions, arguments, named_arguments, error);
	if (candidate_functions.empty()) {
		// No candidates, return an invalid index.
		return optional_idx();
	}
	if (candidate_functions.size() > 1) {
		// Multiple candidates, check if there are any unknown arguments.
		for (auto &arg_type : arguments) {
			if (arg_type.IsUnknown()) {
				if (infer_parameters) {
					auto selected =
					    SelectForUnknownArguments(context, functions, candidate_functions, arguments, named_arguments);
					if (selected.IsValid()) {
						return selected;
					}
				}
				// We cannot resolve the parameters to a function.
				throw ParameterNotResolvedException();
			}
		}
		auto catalog_name = functions.functions.size() > 0 ? functions.functions[0]->GetCatalogName() : Identifier();
		auto schema_name = functions.functions.size() > 0 ? functions.functions[0]->GetSchemaName() : Identifier();
		return MultipleCandidateException(catalog_name, schema_name, name, functions, candidate_functions, arguments,
		                                  named_arguments, error);
	}
	return candidate_functions[0];
}

template <class T>
optional_idx FunctionBinder::BindFunctionFromArguments(const Identifier &name, const FunctionSet<T> &functions,
                                                       const std::vector<LogicalType> &arguments,
                                                       const std::vector<std::pair<Identifier, LogicalType>> &named_arguments,
                                                       ErrorData &error,
                                                       std::span<const optional_ptr<const Value>> constants,
                                                       bool infer_parameters) {
	const auto selected =
	    FunctionOverloads::Select(context, name, functions, arguments, named_arguments, error, infer_parameters);
	return constants.empty()
	           ? selected
	           : SelectForConstants(context, functions, arguments, named_arguments, constants, selected);
}

//! Type constructors select overloads outside of FunctionBinder, as they can be bound without a ClientContext
template optional_idx FunctionOverloads::Select<TypeConstructor>(optional_ptr<ClientContext>, const Identifier &,
                                                                 const FunctionSet<TypeConstructor> &,
                                                                 const std::vector<LogicalType> &,
                                                                 const std::vector<std::pair<Identifier, LogicalType>> &,
                                                                 ErrorData &, bool);

static bool UnknownArgumentsAreParameters(const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &arguments) {
	for (auto &argument : arguments) {
		if (ExpressionBinder::GetExpressionReturnType(*argument.second).IsUnknown() &&
		    argument.second->GetExpressionClass() != ExpressionClass::BOUND_PARAMETER) {
			return false;
		}
	}
	return true;
}

template <class T>
static bool AnyOverloadSupportsImplicitArgumentNames(const FunctionSet<T> &functions) {
	for (auto &func : functions.functions) {
		if (func->GetProperties().GetCaptureArgumentAliases()) {
			return true;
		}
	}
	return false;
}

static optional_idx PositionalAfterNamedArgumentError(const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &arguments,
                                                      ErrorData &error) {
	bool seen_named = false;
	for (const auto &[name, expr] : arguments) {
		if (!name.empty()) {
			seen_named = true;
			continue;
		}
		if (seen_named) {
			error = ErrorData(BinderException(
			    expr->GetQueryLocation(), "Positional argument '%s' cannot follow named arguments in function call.",
			    expr->ToString()));
			return optional_idx();
		}
	}
	throw InternalException("ThrowPositionalAfterNamed called without a positional-after-named argument");
}

template <class T>
optional_idx FunctionBinder::BindFunctionFromArguments(const Identifier &name, const FunctionSet<T> &functions,
                                                       std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &arguments,
                                                       ErrorData &error) {
	// First, attempt a regular bind, splitting the arguments into positional + named just once for all overloads.
	std::vector<LogicalType> positional;
	std::vector<std::pair<Identifier, LogicalType>> named;

	// Does this call have a valid positional -> named argument shape?
	const auto is_valid_call = TrySplitArgumentTypes(arguments, positional, named);
	const auto infer_parameters = UnknownArgumentsAreParameters(arguments);
	if (is_valid_call) {
		// Yes. Let's try to bind
		const auto constants =
		    CollectConstants(positional.size(), [&](idx_t i) { return ConstantOf(*arguments[i].second); });
		const auto result =
		    BindFunctionFromArguments(name, functions, positional, named, error, constants, infer_parameters);

		// We failed binding - does any other overload support implicit argument names?
		// If not, this is a hard failure.
		if (result.IsValid() || !AnyOverloadSupportsImplicitArgumentNames(functions)) {
			return result;
		}
	}

	// Either a positional argument follows a named one, or no overload takes the positional arguments.
	// Check if there is any overload that supports implicit argument names.
	if (AnyOverloadSupportsImplicitArgumentNames(functions)) {
		// If so, we can attempt to salvage the call by implicitly naming the positional arguments and retrying again
		for (auto &[name, expr] : arguments) {
			if (name.empty()) {
				name = expr->GetAlias();
			}
		}

		positional.clear();
		named.clear();

		if (TrySplitArgumentTypes(arguments, positional, named)) {
			ErrorData retry_error;
			auto result = BindFunctionFromArguments(name, functions, positional, named, retry_error, {}, infer_parameters);
			if (result.IsValid() || !is_valid_call) {
				error = std::move(retry_error);
				return result;
			}
		}
	}
	if (is_valid_call) {
		// the call only failed to match an overload, which is reported in the error
		return optional_idx();
	}

	// No overload could rescue the positional-after-named call, give a clear error.
	return PositionalAfterNamedArgumentError(arguments, error);
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const ScalarFunctionSet &functions,
                                          const std::vector<LogicalType> &regular_args,
                                          const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error) {
	return BindFunctionFromArguments(name, functions, regular_args, keyword_args, error);
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const AggregateFunctionSet &functions,
                                          const std::vector<LogicalType> &regular_args,
                                          const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error) {
	return BindFunctionFromArguments(name, functions, regular_args, keyword_args, error);
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const WindowFunctionSet &functions,
                                          const std::vector<LogicalType> &regular_args,
                                          const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error) {
	return BindFunctionFromArguments(name, functions, regular_args, keyword_args, error);
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const TableFunctionSet &functions,
                                          const std::vector<LogicalType> &regular_args,
                                          const std::vector<std::pair<Identifier, LogicalType>> &keyword_args, ErrorData &error) {
	return BindFunctionFromArguments(name, functions, regular_args, keyword_args, error);
}

//! Reject a named argument that no overload of the set accepts, naming the options that were available. Overload
//! selection would otherwise report only that nothing matched the call, which hides which name was wrong
template <class T>
static void VerifyNamedArgumentsAccepted(const Identifier &name, const FunctionSet<T> &functions,
                                         const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments) {
	for (auto &named_argument : named_arguments) {
		bool accepted = false;
		for (idx_t i = 0; i < functions.functions.size() && !accepted; i++) {
			auto &signature = functions.functions[i]->GetSignature();
			// the options of a "**kwargs" are checked once the overload is chosen
			accepted =
			    signature.GetParameterIndexByName(named_argument.first).IsValid() || signature.GetKwargs() != nullptr;
		}
		if (accepted) {
			continue;
		}
		// list every option any overload accepts, in name order
		absl::btree_map<std::string, std::string> candidates;
		for (idx_t i = 0; i < functions.functions.size(); i++) {
			for (auto &param : functions.functions[i]->GetSignature().GetParameters()) {
				if (!param.IsVariadic() && param.HasDefaultValue()) {
					candidates[param.GetName().GetIdentifierName()] = param.GetType().ToString();
				}
			}
		}
		std::vector<std::string> candidate_names;
		for (auto &candidate : candidates) {
			candidate_names.push_back(candidate.first);
		}
		const auto closest = StringUtil::TopNJaroWinkler(candidate_names, named_argument.first, 1);
		const auto suggestion = closest.empty() ? std::string() : absl::StrCat("Did you mean \"", closest[0], "\"?\n");
		throw BinderException(
		    "Invalid named parameter %s for function %s\n%s%s", named_argument.first, name.GetIdentifierName(),
		    suggestion,
		    candidates.empty() ? "Function does not accept any named parameters."
		                       : absl::StrCat("Candidates:\n",
		                                      absl::StrJoin(candidates, "", [](std::string *out, const auto &candidate) {
			                                      absl::StrAppend(out, "    ", candidate.first, " ", candidate.second,
			                                                      "\n");
		                                      })));
	}
}

enum class LogicalTypeComparisonResult : uint8_t { IDENTICAL_TYPE, TARGET_IS_ANY, DIFFERENT_TYPES };

static LogicalTypeComparisonResult RequiresCast(const LogicalType &source_type, const LogicalType &target_type) {
	if (target_type.id() == LogicalTypeId::ANY) {
		return LogicalTypeComparisonResult::TARGET_IS_ANY;
	}
	if (source_type == target_type) {
		return LogicalTypeComparisonResult::IDENTICAL_TYPE;
	}
	if (source_type.id() == LogicalTypeId::LIST && target_type.id() == LogicalTypeId::LIST) {
		return RequiresCast(ListType::GetChildType(source_type), ListType::GetChildType(target_type));
	}
	if (source_type.id() == LogicalTypeId::ARRAY && target_type.id() == LogicalTypeId::ARRAY) {
		return RequiresCast(ArrayType::GetChildType(source_type), ArrayType::GetChildType(target_type));
	}
	return LogicalTypeComparisonResult::DIFFERENT_TYPES;
}

Value FunctionBinder::CastToParameterType(ClientContext &context, Value value, const LogicalType &parameter_type) {
	if (RequiresCast(value.type(), parameter_type) == LogicalTypeComparisonResult::DIFFERENT_TYPES) {
		return value.CastAs(context, parameter_type);
	}
	return value;
}

//! Fold an argument to the constant it was bound to. A constant expression carries its value directly - evaluating
//! one is both wasteful and impossible for the types that have no vector representation, such as TABLE
static Value FoldArgument(ClientContext &context, Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return expr.Cast<BoundConstantExpression>().GetValue();
	}
	return ExpressionExecutor::EvaluateScalar(context, expr, true);
}

//! Fold an argument to a constant and cast it to the type of the parameter it fills
static Value PlaceArgument(ClientContext &context, Expression &expr, const LogicalType &target_type) {
	if (target_type.id() == LogicalTypeId::TABLE) {
		// A TABLE parameter is filled by the subquery itself rather than by a value, so its slot holds a plain
		// NULL. A NULL of type TABLE would not do: TABLE has no physical type, so such a value cannot be read
		// back when the plan is deserialized.
		return Value();
	}
	return FunctionBinder::CastToParameterType(context, FoldArgument(context, expr), target_type);
}

//! Fold an option to a constant and cast it to its type like an explicit cast - overload selection never checked it.
//! A failed cast names the option, as the cast alone cannot tell which one it was
static Value PlaceOption(ClientContext &context, Expression &expr, const TypedKwarg &option) {
	auto value = FoldArgument(context, expr);
	if (RequiresCast(value.type(), option.type) != LogicalTypeComparisonResult::DIFFERENT_TYPES) {
		return value;
	}
	std::string error_message;
	auto result = value.TryCastAs(context, option.type, &error_message);
	if (!result) {
		throw InvalidInputException(expr, "Could not cast value %s to named parameter %s of type %s: %s",
		                            value.ToSQLString(), option.name, option.type.ToString(), error_message);
	}
	return std::move(*result);
}

//! Place the arguments of a call onto the parameters of the chosen overload: fold each to a constant and cast it to
//! the type that parameter declares. Every parameter that accepts a position gets its slot in "parameters", whether
//! the caller passed it by position, by name or not at all, so "range(1, col1 := 5)" reaches the callback exactly as
//! "range(1, 5)" does. Only keyword-only and "**kwargs" arguments are handed back in "named_parameters", keyed by the
//! name the caller wrote - or, for an option "**kwargs" declares, by the name of the option, cast to its type. A
//! parameter the call leaves out receives its default; an option the call leaves out is not passed. Overload selection
//! has already established that every parameter's cast is one the implicit rules allow. An option takes no part in
//! selection, so it is cast to its type like an explicit cast.
template <class T>
static void PlaceArguments(ClientContext &context, const T &function,
                           std::vector<std::unique_ptr<Expression>> &positional_arguments,
                           std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments, std::vector<Value> &parameters,
                           named_argument_map_t &named_parameters) {
	auto &signature = function.GetSignature();
	const auto positional_count = signature.GetPositionalParameterCount();
	const auto passed_count = positional_arguments.size();

	// the positional parameters the caller filled by name, by parameter index
	std::vector<optional_ptr<Expression>> named_slots(positional_count);
	identifier_set_t seen_names;
	for (auto &named_argument : named_arguments) {
		auto &argument_name = named_argument.first;
		if (!seen_names.insert(argument_name).second) {
			throw BinderException("Duplicate named argument %s for function %s", argument_name,
			                      function.GetName().GetIdentifierName());
		}
		auto param_idx = signature.GetParameterIndexByName(argument_name);
		if (!param_idx.IsValid()) {
			auto option_schema = signature.GetTypedKwargs();
			if (!option_schema) {
				// received by "**kwargs" - cast to its type, as overload selection checked, unless that is ANY
				auto &kwargs_type = signature.GetKwargs()->GetType();
				named_parameters.insert(
				    std::make_pair(argument_name, PlaceArgument(context, *named_argument.second, kwargs_type)));
				continue;
			}
			auto &expr = *named_argument.second;
			auto option_ptr = option_schema->Find(argument_name);
			if (!option_ptr) {
				// only the options that resemble the name - listing every option buries the one that was meant
				const double similarity_threshold = 0.8;
				auto lower_name = absl::AsciiStrToLower(argument_name.GetIdentifierName());
				std::vector<std::pair<std::string, double>> scores;
				for (auto &option_name : option_schema->GetNames()) {
					auto score = StringUtil::SimilarityRating(option_name.GetIdentifierName(), lower_name);
					if (score >= similarity_threshold) {
						scores.emplace_back(option_name.GetIdentifierName(), score);
					}
				}
				auto similar = StringUtil::TopNStrings(scores, 3, similarity_threshold);
				throw BinderException(expr.GetQueryLocation(), "Invalid named parameter %s for function %s%s",
				                      argument_name, function.GetName().GetIdentifierName(),
				                      StringUtil::CandidatesMessage(similar, "Did you mean"));
			}
			auto &option = *option_ptr;
			if (named_parameters.find(option.name) != named_parameters.end()) {
				throw BinderException(named_argument.second->GetQueryLocation(),
				                      "Named parameter %s was passed more than once in function call to %s",
				                      option.name, function.GetName().GetIdentifierName());
			}
			named_parameters.insert(std::make_pair(option.name, PlaceOption(context, *named_argument.second, option)));
			continue;
		}
		auto &param = signature.GetParameter(param_idx.GetIndex());
		if (!param.AcceptsPosition()) {
			named_parameters.insert(
			    std::make_pair(argument_name, PlaceArgument(context, *named_argument.second, param.GetType())));
			continue;
		}
		if (param_idx.GetIndex() < passed_count) {
			throw BinderException(named_argument.second->GetQueryLocation(),
			                      "Named argument '%s' cannot be used for parameter %s because it has already "
			                      "been provided as a positional argument in function call to '%s'",
			                      named_argument.second->ToString(), argument_name,
			                      function.GetName().GetIdentifierName());
		}
		named_slots[param_idx.GetIndex()] = *named_argument.second;
	}

	for (idx_t i = 0; i < positional_count; i++) {
		auto &param = signature.GetParameter(i);
		if (i < passed_count) {
			parameters.push_back(PlaceArgument(context, *positional_arguments[i], param.GetType()));
		} else if (named_slots[i]) {
			parameters.push_back(PlaceArgument(context, *named_slots[i], param.GetType()));
		} else if (param.HasDefaultValue()) {
			parameters.push_back(
			    FunctionBinder::CastToParameterType(context, *param.GetDefaultValue(), param.GetType()));
		} else {
			// overload selection only picks an overload whose required parameters the call fills
			throw InternalException("Missing value for parameter %s in function call to %s", param.GetName(),
			                        function.GetName().GetIdentifierName());
		}
	}
	if (passed_count > positional_count) {
		// overload selection only picks an overload with "*args" for surplus positional arguments
		auto &args_type = signature.GetArgs()->GetType();
		for (idx_t i = positional_count; i < passed_count; i++) {
			parameters.push_back(PlaceArgument(context, *positional_arguments[i], args_type));
		}
	}
	signature.FillNamedDefaults(context, named_parameters);
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const TableFunctionSet &functions,
                                          std::vector<std::unique_ptr<Expression>> &positional_arguments,
                                          std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
                                          std::vector<Value> &parameters, named_argument_map_t &named_parameters,
                                          ErrorData &error) {
	VerifyNamedArgumentsAccepted(name, functions, named_arguments);
	auto entry = BindFunction(name, functions, positional_arguments, named_arguments, error);
	if (!entry.IsValid()) {
		return entry;
	}
	PlaceArguments(context, *functions.GetFunctionByOffset(entry.GetIndex()), positional_arguments, named_arguments,
	               parameters, named_parameters);
	return entry;
}

optional_idx FunctionBinder::BindTableInOutFunction(const Identifier &name, const TableFunctionSet &functions,
                                                    const BoundStatement &input, ErrorData &error) {
	const auto constants =
	    CollectConstants(input.types.size(), [&](idx_t i) { return ExpressionBinder::UntypedConstant(input, i); });
	auto input_types = input.types;
	for (idx_t i = 0; i < constants.size(); i++) {
		if (constants[i]) {
			input_types[i] = LogicalTypeId::STRING_LITERAL;
		}
	}
	return BindFunctionFromArguments(name, functions, input_types, {}, error, constants);
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const PragmaFunctionSet &functions,
                                          std::vector<std::unique_ptr<Expression>> &positional_arguments,
                                          std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
                                          std::vector<Value> &parameters, named_argument_map_t &named_parameters,
                                          ErrorData &error) {
	VerifyNamedArgumentsAccepted(name, functions, named_arguments);
	auto [args, kwargs] = GetArgumentsFromExpressions(positional_arguments, named_arguments);
	auto entry = BindFunctionFromArguments(name, functions, args, kwargs, error);
	if (!entry.IsValid()) {
		error.Throw();
	}
	PlaceArguments(context, *functions.GetFunctionByOffset(entry.GetIndex()), positional_arguments, named_arguments,
	               parameters, named_parameters);
	return entry;
}

std::pair<std::vector<LogicalType>, std::vector<std::pair<Identifier, LogicalType>>>
FunctionBinder::GetArgumentsFromExpressions(const std::vector<std::unique_ptr<Expression>> &regular_args,
                                            const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args) {
	std::vector<LogicalType> regular_arg_types;
	std::vector<std::pair<Identifier, LogicalType>> keyword_arg_types;

	for (auto &arg : regular_args) {
		regular_arg_types.push_back(ExpressionBinder::GetExpressionReturnType(*arg));
	}
	for (auto &kwarg : keyword_args) {
		keyword_arg_types.emplace_back(kwarg.first, ExpressionBinder::GetExpressionReturnType(*kwarg.second));
	}
	return {std::move(regular_arg_types), std::move(keyword_arg_types)};
}

optional_idx FunctionBinder::BindFunction(const Identifier &name, const TableFunctionSet &functions,
                                          const std::vector<std::unique_ptr<Expression>> &regular_args,
                                          const std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &keyword_args,
                                          ErrorData &error) {
	auto [args, kwargs] = GetArgumentsFromExpressions(regular_args, keyword_args);
	const auto constants =
	    CollectConstants(regular_args.size(), [&](idx_t i) { return ConstantOf(*regular_args[i]); });
	return BindFunctionFromArguments(name, functions, args, kwargs, error, constants);
}

static bool TypeRequiresPrepare(const LogicalType &type) {
	if (type.id() == LogicalTypeId::ANY) {
		return true;
	}
	if (type.id() == LogicalTypeId::LIST) {
		return TypeRequiresPrepare(ListType::GetChildType(type));
	}
	return false;
}

static LogicalType PrepareTypeForCastRecursive(const LogicalType &type) {
	if (type.id() == LogicalTypeId::ANY) {
		return AnyType::GetTargetType(type);
	}
	if (type.id() == LogicalTypeId::LIST) {
		return LogicalType::LIST(PrepareTypeForCastRecursive(ListType::GetChildType(type)));
	}
	return type;
}

static void PrepareTypeForCast(LogicalType &type) {
	if (!TypeRequiresPrepare(type)) {
		return;
	}
	type = PrepareTypeForCastRecursive(type);
}

void FunctionBinder::CastToFunctionArguments(BoundSimpleFunction &function, std::vector<std::unique_ptr<Expression>> &children) {
	for (auto &arg : function.GetArguments()) {
		PrepareTypeForCast(arg);
	}

	// Varargs should be expanded by this point
	// If not, the function has somehow added more argument expressions during binding, which is not allowed.
	// There is one exception, count(*) which can be invoked internally with fewer arguments than the function
	// definition. That should be fixed separately though.
	D_ASSERT(children.size() <= function.GetArguments().size());

	for (idx_t i = 0; i < children.size(); i++) {
		auto &target_type = function.GetArguments()[i];
		if (target_type.id() == LogicalTypeId::STRING_LITERAL || target_type.id() == LogicalTypeId::INTEGER_LITERAL) {
			throw InternalException(
			    "Function %s returned a STRING_LITERAL or INTEGER_LITERAL type - return an explicit type instead",
			    function.GetName());
		}
		target_type.Verify();
		// don't cast lambda children, their slot only ever holds a placeholder
		if (children[i]->GetReturnType().id() == LogicalTypeId::LAMBDA) {
			continue;
		}
		// check if the type of child matches the type of function argument
		// if not we need to add a cast
		auto cast_result = RequiresCast(children[i]->GetReturnType(), target_type);
		// except for one special case: if the function accepts ANY argument
		// in that case we don't add a cast
		if (cast_result == LogicalTypeComparisonResult::DIFFERENT_TYPES) {
			children[i] = binder ? BoundCastExpression::AddCastToType(*binder, std::move(children[i]), target_type)
			                     : BoundCastExpression::AddCastToType(context, std::move(children[i]), target_type);
		}
	}
}

static bool FoldConstantInputs(ClientContext &context, Expression &expr, bool foldable) {
	bool folded = true;
	ExpressionIterator::EnumerateChildren(expr, [&](std::unique_ptr<Expression> &input) {
		if (input->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ||
		    input->GetReturnType().id() == LogicalTypeId::LAMBDA ||
		    (BoundCastExpression::IsCast(*input) &&
		     BoundCastExpression::Child(input->Cast<BoundFunctionExpression>()).GetExpressionClass() ==
		         ExpressionClass::BOUND_CONSTANT)) {
			return;
		}
		Value value;
		if (!(foldable || input->IsFoldable()) || !FoldConstantInputs(context, *input, true) ||
		    !ExpressionExecutor::TryEvaluateFoldable(context, *input, value)) {
			folded = false;
			return;
		}
		auto constant = std::make_unique<BoundConstantExpression>(std::move(value));
		constant->SetAlias(input->GetAlias());
		constant->SetQueryLocation(input->GetQueryLocation());
		input = std::move(constant);
	});
	return folded;
}

static bool FoldsToNull(ClientContext &context, Expression &child, bool keep_arguments) {
	auto &type = child.GetReturnType();
	if (type.id() == LogicalTypeId::SQLNULL) {
		return true;
	}
	if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return child.Cast<BoundConstantExpression>().GetValue().IsNull();
	}
	if (type.id() == LogicalTypeId::LAMBDA || !child.IsFoldable()) {
		return false;
	}
	std::unique_ptr<Expression> copy;
	if (keep_arguments) {
		copy = child.Copy();
	}
	auto &probe = copy ? *copy : child;
	Value result;
	return FoldConstantInputs(context, probe, true) &&
	       ExpressionExecutor::TryEvaluateFoldable(context, probe, result) && result.IsNull();
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(const Identifier &schema, const Identifier &name,
                                                          std::vector<std::unique_ptr<Expression>> children, ErrorData &error,
                                                          bool is_operator, optional_ptr<Binder> binder) {
	// bind the function
	auto &system = Catalog::GetSystemCatalog(context);
	auto &function = system.GetEntry<ScalarFunctionCatalogEntry>(
	    context, schema == DEFAULT_SCHEMA ? *system.GetDefaultSchema() : schema, name);
	D_ASSERT(function.type == CatalogType::SCALAR_FUNCTION_ENTRY);
	return BindScalarFunction(function, std::move(children), error, is_operator, binder);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(const Identifier &schema, const Identifier &name,
                                                          std::vector<std::unique_ptr<Expression>> children, bool is_operator,
                                                          optional_ptr<Binder> binder) {
	ErrorData error;
	auto result = BindScalarFunction(schema, name, std::move(children), error, is_operator, binder);
	if (!result) {
		error.Throw();
	}
	return result;
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(const ScalarFunctionCatalogEntry &func,
                                                          std::vector<std::unique_ptr<Expression>> children, ErrorData &error,
                                                          bool is_operator, optional_ptr<Binder> binder) {
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
	arguments.reserve(children.size());
	for (auto &child : children) {
		arguments.emplace_back(Identifier(), std::move(child));
	}
	return BindScalarFunction(func, std::move(arguments), error, is_operator, binder);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(const ScalarFunctionCatalogEntry &func,
                                                          std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
                                                          ErrorData &error, bool is_operator,
                                                          optional_ptr<Binder> binder) {
	// select the best matching overload (this may name positional arguments by their alias for functions that opt
	// into implicit argument naming, e.g. struct_pack/row)
	auto best_function = BindFunctionFromArguments(func.name, func.functions, arguments, error);
	if (!best_function.IsValid()) {
		return nullptr;
	}

	// found a matching function!
	Execute(binder, context, func);
	auto selected_function = func.functions.GetFunctionByOffset(best_function.GetIndex());
	auto &bound_function = *selected_function;

	// now that the overload is fixed, split the arguments into their final positional/named children
	auto [regular_args, keyword_args] = SplitArguments(std::move(arguments));

	// If any of the parameters are NULL, the function will just be replaced with a NULL constant.
	// We try to give the NULL constant the correct type, but we have to do this without binding the function,
	// because functions with DEFAULT_NULL_HANDLING should not have to deal with NULL inputs in their bind code.
	// Some functions may have an invalid default return type, as they must be bound to infer the return type.
	// In those cases, we default to SQLNULL.
	const auto return_type_if_null =
	    bound_function.GetReturnType().IsComplete() ? bound_function.GetReturnType() : LogicalType::SQLNULL;
	const bool probe_nulls = bound_function.GetNullHandling() == FunctionNullHandling::DEFAULT_NULL_HANDLING;
	const bool keep_arguments = bound_function.HasBindExpressionCallback();
	if (probe_nulls) {
		for (auto &child : regular_args) {
			if (FoldsToNull(context, *child, keep_arguments)) {
				return std::make_unique<BoundConstantExpression>(Value(return_type_if_null));
			}
		}
		for (auto &child : keyword_args) {
			if (FoldsToNull(context, *child.second, keep_arguments)) {
				return std::make_unique<BoundConstantExpression>(Value(return_type_if_null));
			}
		}
	}
	auto result = BindScalarFunction(std::move(selected_function), std::move(regular_args), std::move(keyword_args),
	                                 is_operator, binder);
	if (probe_nulls && keep_arguments) {
		FoldConstantInputs(context, *result, false);
	}
	if (!probe_nulls && result->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = result->Cast<BoundFunctionExpression>();
		if (function.Function().GetNullHandling() == FunctionNullHandling::DEFAULT_NULL_HANDLING) {
			for (auto &child : function.GetChildrenMutable()) {
				if (FoldsToNull(context, *child, true)) {
					return std::make_unique<BoundConstantExpression>(Value(function.GetReturnType()));
				}
			}
		}
	}
	return result;
}

static bool RequiresCollationPropagation(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR && !type.HasAlias();
}

struct FunctionCollations {
	std::string collation;
	identifier_map_t<std::unique_ptr<FunctionCollations>> fields;

	FunctionCollations &GetField(const Identifier &name) {
		auto &field = fields[name];
		if (!field) {
			field = std::make_unique<FunctionCollations>();
		}
		return *field;
	}
};

static Identifier CollationFieldName(const LogicalType &type, idx_t index) {
	return StructType::IsUnnamed(type) ? Identifier(absl::StrCat(index)) : StructType::GetChildName(type, index);
}

//! Recursively extracts the collation of a (possibly nested) type, e.g. the element collation of a LIST(VARCHAR).
//! target is the resolved argument type and may include fields from other arguments.
static void ExtractCollationFromType(const LogicalType &source_type, const LogicalType &target,
                                     FunctionCollations &collations) {
	// Leave collation of aliased types to their registered callbacks.
	if (source_type.HasAlias() || target.HasAlias()) {
		return;
	}
	switch (source_type.id()) {
	case LogicalTypeId::VARCHAR: {
		auto collation = StringType::GetCollation(source_type);
		if (collations.collation.empty()) {
			collations.collation = collation;
		} else if (!collation.empty() && collations.collation != collation) {
			throw BinderException("Cannot combine types with different collation");
		}
		break;
	}
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY: {
		auto &source_child = source_type.id() == LogicalTypeId::LIST ? ListType::GetChildType(source_type)
		                                                             : ArrayType::GetChildType(source_type);
		auto &target_child = target.id() == LogicalTypeId::LIST    ? ListType::GetChildType(target)
		                     : target.id() == LogicalTypeId::ARRAY ? ArrayType::GetChildType(target)
		                                                           : source_child;
		ExtractCollationFromType(source_child, target_child, collations);
		break;
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		auto &target_type = StructType::IsStruct(target) && target.HasParameters() ? target : source_type;
		auto &source_children = StructType::GetChildTypes(source_type);
		auto &target_children = StructType::GetChildTypes(target_type);

		// If BOTH source and target_type are named, we can use named indexing, else we use positional.
		if (!StructType::IsUnnamed(source_type) && !StructType::IsUnnamed(target_type)) {
			// Named indexing, so build a map to map source fields to their position
			identifier_map_t<idx_t> src_child_indices;
			for (idx_t i = 0; i < source_children.size(); i++) {
				src_child_indices.emplace(source_children[i].first, i);
			}

			for (idx_t i = 0; i < target_children.size(); i++) {
				// Find index in the source fields, or skip if non existent.
				auto entry = src_child_indices.find(target_children[i].first);
				if (entry == src_child_indices.end()) {
					continue;
				}
				const auto child_index = entry->second;
				auto &field = collations.GetField(CollationFieldName(target_type, i));
				ExtractCollationFromType(source_children[child_index].second, target_children[i].second, field);
			}
		} else {
			// Use positional indexing, as not both source_type and target_type are named.
			for (idx_t i = 0; i < std::min(target_children.size(), source_children.size()); i++) {
				auto &field = collations.GetField(CollationFieldName(target_type, i));
				ExtractCollationFromType(source_children[i].second, target_children[i].second, field);
			}
		}
		break;
	}
	default:
		break;
	}
}

//! Returns a copy of the type with the collected collations applied to its VARCHAR fields.
static LogicalType ApplyCollationToType(const LogicalType &type, const FunctionCollations &collations) {
	// Rebuilding an aliased type would discard its alias and bypass its collation callbacks
	if (type.HasAlias()) {
		return type;
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return collations.collation.empty() ? type : LogicalType::VARCHAR_COLLATION(collations.collation);
	case LogicalTypeId::LIST:
		return LogicalType::LIST(ApplyCollationToType(ListType::GetChildType(type), collations));
	case LogicalTypeId::ARRAY:
		return LogicalType::ARRAY(ApplyCollationToType(ArrayType::GetChildType(type), collations),
		                          ArrayType::GetSize(type));
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		auto children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			auto entry = collations.fields.find(CollationFieldName(type, i));
			if (entry != collations.fields.end()) {
				children[i].second = ApplyCollationToType(children[i].second, *entry->second);
			}
		}
		return StructType::IsUnnamed(type) ? LogicalType::TUPLE(std::move(children))
		                                   : LogicalType::STRUCT(std::move(children));
	}
	default:
		return type;
	}
}

static std::string_view ExtractCollation(const std::vector<std::unique_ptr<Expression>> &children ABSL_ATTRIBUTE_LIFETIME_BOUND) {
	std::string_view collation;
	for (auto &arg : children) {
		if (!RequiresCollationPropagation(arg->GetReturnType())) {
			// not a varchar column
			continue;
		}
		auto child_collation = StringType::GetCollation(arg->GetReturnType());
		if (collation.empty()) {
			collation = child_collation;
		} else if (!child_collation.empty() && collation != child_collation) {
			throw BinderException("Cannot combine types with different collation!");
		}
	}
	return collation;
}

static void PropagateCollations(ClientContext &, BoundSimpleFunction &bound_function,
                                std::vector<std::unique_ptr<Expression>> &children) {
	if (!RequiresCollationPropagation(bound_function.GetReturnType())) {
		// we only need to propagate if the function returns a varchar
		return;
	}
	auto collation = ExtractCollation(children);
	if (collation.empty()) {
		// no collation to propagate
		return;
	}
	// propagate the collation to the return type
	auto collation_type = LogicalType::VARCHAR_COLLATION(std::string(collation));
	bound_function.SetReturnType(std::move(collation_type));
}

static void PushCollations(ClientContext &context, BoundSimpleFunction &bound_function,
                           std::vector<std::unique_ptr<Expression>> &children, CollationType type) {
	FunctionCollations collations;
	auto &argument_types = bound_function.GetArguments();
	for (idx_t i = 0; i < children.size(); i++) {
		auto &source_type = children[i]->GetReturnType();
		auto &target_type = argument_types[i].IsComplete() ? argument_types[i] : source_type;
		ExtractCollationFromType(source_type, target_type, collations);
	}
	if (collations.collation.empty() && collations.fields.empty()) {
		// no collation to push
		return;
	}
	// push collation into the return type if required
	if (!collations.collation.empty() && RequiresCollationPropagation(bound_function.GetReturnType())) {
		bound_function.SetReturnType(LogicalType::VARCHAR_COLLATION(collations.collation));
	}
	// push collations to the children
	for (idx_t i = 0; i < children.size(); i++) {
		auto &arg = children[i];
		auto &arg_type = argument_types[i];
		auto &target_type = arg_type.IsComplete() ? arg_type : arg->GetReturnType();
		// apply the collations to the (possibly nested) varchar leaves of the argument type
		auto collated_type = ApplyCollationToType(target_type, collations);
		arg = BoundCastExpression::AddCastToType(context, std::move(arg), collated_type);
		if (RequiresCollationPropagation(arg->GetReturnType())) {
			// if this is a varchar type - propagate the collation
			arg->SetReturnType(collated_type);
		}
		// now push the actual collation handling
		if (ExpressionBinder::PushCollation(context, arg, collated_type, type)) {
			// Normalization can change field types, so do not cast back to the original argument type.
			arg_type = arg->GetReturnType();
		}
	}
}

static void HandleCollations(ClientContext &context, BoundSimpleFunction &bound_function,
                             const FunctionProperties &props, std::vector<std::unique_ptr<Expression>> &children) {
	switch (props.GetCollationHandling()) {
	case FunctionCollationHandling::IGNORE_COLLATIONS:
		// explicitly ignoring collation handling
		break;
	case FunctionCollationHandling::PROPAGATE_COLLATIONS:
		PropagateCollations(context, bound_function, children);
		break;
	case FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS:
		// first propagate, then push collations to the children
		PushCollations(context, bound_function, children, CollationType::COMBINABLE_COLLATIONS);
		break;
	default:
		throw InternalException("Unrecognized collation handling");
	}
}

static void InferTemplateType(ClientContext &context, const LogicalType &source, const LogicalType &target,
                              case_insensitive_map_t<std::vector<LogicalType>> &bindings, const Expression &current_expr,
                              const BoundSimpleFunction &function) {
	if (target.id() == LogicalTypeId::UNKNOWN || target.id() == LogicalTypeId::SQLNULL) {
		// If the actual type is unknown, we cannot infer anything more.
		// Therefore, we map all remaining templates in the source to UNKNOWN or SQLNULL, if not already inferred to
		// something else

		// This might seem a bit strange, why not just not set the binding and error out later when we try to substitute
		// all templates? Well, this is how bindings for most nested functions already work, they simply propagate the
		// UNKNOWN/SQLNULL. The binder will later check for UNKNOWN/SQLNULL in return types and if it finds one, insert
		// a dummy cast to INT32 so that the function can be executed without errors (and just return NULLs).

		TypeVisitor::Contains(source, [&](const LogicalType &child) {
			if (child.id() == LogicalTypeId::TEMPLATE) {
				const auto index = TemplateType::GetName(child);
				if (bindings.find(index) == bindings.end()) {
					// not found, add the binding
					bindings[index] = {target.id()};
				}
			}
			return false; // continue visiting
		});
		return;
	}

	// If the source is a template type, we bind it, or try to unify its existing binding with the target type.
	if (source.id() == LogicalTypeId::TEMPLATE) {
		const auto &index = TemplateType::GetName(source);
		auto it = bindings.find(index);
		if (it == bindings.end()) {
			// not found, add the binding
			bindings[index] = {target};
			return;
		}
		if (it->second.back() == target) {
			// already bound to the same type
			return;
		}

		// Try to unify (promote) the type candidates
		LogicalType result;
		if (LogicalType::TryGetMaxLogicalType(context, it->second.back(), target, result)) {
			// Type unification was successful
			if (it->second.back() != result) {
				// update the binding
				it->second.push_back(target);
				it->second.push_back(std::move(result)); // Push the new promoted type
			}
			return;
		}

		// If we reach here, it means the types are incompatible
		const auto &steps = it->second;
		std::string inferred_steps;
		for (idx_t i = 0; i < steps.size(); i += 2) {
			if (i == 0) {
				// Normalize the first step to ensure it is a valid type
				absl::StrAppend(&inferred_steps, " - '", steps[i].ToString(), "', from first occurrence\n");
			} else {
				absl::StrAppend(&inferred_steps, " - '", steps[i].ToString(), "', by promoting '",
				                steps[i - 2].ToString(), "' + '", steps[i - 1].ToString(), "'\n");
			}
		}
		const auto &template_name = TemplateType::GetName(source);
		throw BinderException(current_expr.GetQueryLocation(),
		                      absl::StrCat("Cannot deduce template type '", template_name, "' in function: '",
		                                   function.ToString(), "'\nType '", template_name, "' was inferred to be:\n",
		                                   inferred_steps, " - '", target.ToString(),
		                                   "', which is incompatible with previously inferred type!"));
	}

	// Otherwise, recurse downwards into nested types, and try to infer nested type members
	// This only works if the source and target types are completely defined (excluding templates),
	// i.e. they have aux info.
	if (!(source.IsNested() && target.IsNested() && source.HasParameters() && target.HasParameters())) {
		return;
	}

	switch (source.id()) {
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY: {
		if ((source.id() == LogicalTypeId::ARRAY || source.id() == LogicalTypeId::LIST) &&
		    (target.id() == LogicalTypeId::LIST || target.id() == LogicalTypeId::ARRAY)) {
			const auto &source_child =
			    source.id() == LogicalTypeId::LIST ? ListType::GetChildType(source) : ArrayType::GetChildType(source);
			const auto &target_child =
			    target.id() == LogicalTypeId::LIST ? ListType::GetChildType(target) : ArrayType::GetChildType(target);
			InferTemplateType(context, source_child, target_child, bindings, current_expr, function);
		}
	} break;
	case LogicalTypeId::MAP: {
		// Map is only implicitly castable to map, so we only need to handle this case here/
		if (target.id() == LogicalTypeId::MAP) {
			const auto &source_key = MapType::KeyType(source);
			const auto &source_val = MapType::ValueType(source);
			const auto &target_key = MapType::KeyType(target);
			const auto &target_val = MapType::ValueType(target);

			InferTemplateType(context, source_key, target_key, bindings, current_expr, function);
			InferTemplateType(context, source_val, target_val, bindings, current_expr, function);
		}
	} break;
	case LogicalTypeId::UNION: {
		// TODO: Support union types with template member types.
		throw NotImplementedException("Union types cannot infer templated member types yet!");
	} break;
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		// Structs are only implicitly castable to structs, so we only need to handle this case here.
		if (StructType::IsStruct(target) && StructType::IsUnnamed(source)) {
			const auto &source_children = StructType::GetChildTypes(source);
			const auto &target_children = StructType::GetChildTypes(target);

			const auto common_children = std::min(source_children.size(), target_children.size());
			for (idx_t i = 0; i < common_children; i++) {
				const auto &source_child_type = source_children[i].second;
				const auto &target_child_type = target_children[i].second;
				InferTemplateType(context, source_child_type, target_child_type, bindings, current_expr, function);
			}
		} else {
			// TODO: Support named structs with template child types.
			throw NotImplementedException("Named structs cannot infer templated child types yet!");
		}
	} break;
	default:
		break; // no template type to infer
	}
}

static void SubstituteTemplateType(LogicalType &type, case_insensitive_map_t<std::vector<LogicalType>> &bindings,
                                   const Identifier &function_name) {
	// Replace all template types in with their bound concrete types.
	type = TypeVisitor::VisitReplace(type, [&](const LogicalType &t) -> LogicalType {
		if (t.id() == LogicalTypeId::TEMPLATE) {
			const auto index = TemplateType::GetName(t);
			auto it = bindings.find(index);
			if (it != bindings.end()) {
				// found a binding, return the concrete type
				return LogicalType::NormalizeType(it->second.back());
			}

			// If we reach here, the template type was not bound to any concrete type.
			// We dont throw an error here, but give users a chance to handle unresolved template type later in the
			// "bind_scalar_function_t" callback. We then throw an error if the template type is still not bound
			// in the "CheckTemplateTypesResolved" method afterwards.
		}
		return t;
	});
}

void FunctionBinder::ResolveTemplateTypes(BoundSimpleFunction &bound_function,
                                          const std::vector<std::unique_ptr<Expression>> &children) {
	case_insensitive_map_t<std::vector<LogicalType>> bindings;
	std::vector<std::reference_wrapper<LogicalType>> to_substitute;

	// First, we need to infer the template types from the children.
	for (idx_t i = 0; i < bound_function.GetArguments().size(); i++) {
		auto &param = bound_function.GetArguments()[i];

		// If the parameter is not templated, we can skip it.
		if (param.IsTemplated()) {
			auto actual = ExpressionBinder::GetExpressionReturnType(*children[i]);
			InferTemplateType(context, param, actual, bindings, *children[i], bound_function);

			to_substitute.emplace_back(param);
		}
	}

	// If the return type is templated, we need to substitute it as well
	if (bound_function.GetReturnType().IsTemplated()) {
		to_substitute.emplace_back(bound_function.GetReturnType());
	}

	// Finally, substitute all template types in the bound function with their concrete types.
	for (auto &templated_type : to_substitute) {
		SubstituteTemplateType(templated_type, bindings, bound_function.GetName());
	}
}

static void VerifyTemplateType(const LogicalType &type, const Identifier &function_name) {
	TypeVisitor::Contains(type, [&](const LogicalType &type) {
		if (type.id() == LogicalTypeId::TEMPLATE) {
			const auto msg =
			    "Function '%s' has a template parameter type '%s' that could not be resolved to a concrete type";
			throw BinderException(msg, function_name, TemplateType::GetName(type));
		}
		return false; // continue visiting
	});
}

// Verify that all template types are bound to concrete types.
void FunctionBinder::CheckTemplateTypesResolved(const BoundSimpleFunction &bound_function) {
	for (const auto &arg : bound_function.GetArguments()) {
		VerifyTemplateType(arg, bound_function.GetName());
	}
	VerifyTemplateType(bound_function.GetReturnType(), bound_function.GetName());
}

// Drain all named arguments and lay out the arguments in the order of the function signature:
// [standard parameters | *args | keyword-only parameters | **kwargs], inserting default values where needed.
// The types of the variadic arguments are added to the arguments of the bound function.
// Returns the resolved name of every argument: the parameter name for standard and keyword-only parameters, the
// caller-provided name for "**kwargs" and an empty identifier for "*args".
static std::vector<Identifier> ResolveArguments(const SimpleFunction &function, BoundSimpleFunction &bound_function,
                                           std::vector<std::unique_ptr<Expression>> &arguments,
                                           std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments) {
	const auto &sig = function.GetSignature();
	const auto positional_count = sig.GetPositionalParameterCount();
	const auto args_param = sig.GetArgs();
	const auto kwargs_param = sig.GetKwargs();

	// The arguments that were passed by position
	auto positional_arguments = std::move(arguments);
	const auto passed_count = positional_arguments.size();

	// The arguments that were passed by name, by the index of their parameter
	std::vector<std::unique_ptr<Expression>> keyword_arguments(sig.GetParameterCount());
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> kwargs;

	identifier_set_t seen_names;
	for (auto &[name, arg] : named_arguments) {
		const auto location = arg->GetQueryLocation();

		if (name.empty()) {
			// Somehow this was not a named argument, throw an error.
			throw BinderException(location,
			                      "Positional arguments cannot follow named arguments in a function call to %s",
			                      function.GetName());
		}

		if (seen_names.count(name)) {
			// This should also not really happen when invoked through SQL
			throw BinderException(location, "Duplicate named argument %s in function call to %s", name,
			                      function.GetName());
		}
		seen_names.insert(name);

		const auto opt_param_idx = sig.GetParameterIndexByName(name);
		if (!opt_param_idx.IsValid()) {
			if (!kwargs_param) {
				throw BinderException(location, "Function %s does not have a parameter named %s", function.GetName(),
				                      name);
			}
			kwargs.emplace_back(name, std::move(arg));
			continue;
		}

		const auto param_idx = opt_param_idx.GetIndex();
		if (sig.GetParameter(param_idx).AcceptsPosition() && param_idx < passed_count) {
			throw BinderException(location,
			                      "Named argument '%s' cannot be used for parameter %s because it has already "
			                      "been provided as a positional argument in function call to %s",
			                      arg->ToString(), name, function.GetName());
		}
		keyword_arguments[param_idx] = std::move(arg);
	}

	// the arguments in the order of the signature, moved back into "arguments" once they are all resolved
	std::vector<std::unique_ptr<Expression>> resolved_arguments;
	std::vector<Identifier> resolved_names;
	std::vector<Identifier> named_arguments_names;
	auto &bound_arguments = bound_function.GetArguments();

	auto add_argument = [&](std::unique_ptr<Expression> arg, Identifier resolved_name) {
		resolved_arguments.push_back(std::move(arg));
		resolved_names.push_back(std::move(resolved_name));
	};

	for (idx_t param_idx = 0; param_idx < sig.GetParameterCount(); param_idx++) {
		const auto &param = sig.GetParameter(param_idx);
		switch (param.GetKind()) {
		case FunctionParameterKind::VAR_POSITIONAL:
			for (idx_t i = positional_count; i < passed_count; i++) {
				bound_arguments.insert(bound_arguments.begin() + NumericCast<int64_t>(resolved_arguments.size()),
				                       param.GetType());
				add_argument(std::move(positional_arguments[i]), Identifier());
			}
			continue;
		case FunctionParameterKind::VAR_KEYWORD:
			for (auto &[name, arg] : kwargs) {
				bound_arguments.push_back(param.GetType());
				named_arguments_names.push_back(name);
				add_argument(std::move(arg), name);
			}
			continue;
		default:
			break;
		}

		if (param.AcceptsPosition() && param_idx < passed_count) {
			add_argument(std::move(positional_arguments[param_idx]), param.GetName());
		} else if (keyword_arguments[param_idx]) {
			add_argument(std::move(keyword_arguments[param_idx]), param.GetName());
		} else if (param.HasDefaultValue()) {
			auto default_arg = std::make_unique<BoundConstantExpression>(*param.GetDefaultValue());
			default_arg->SetAlias(param.GetName());
			add_argument(std::move(default_arg), param.GetName());
		} else {
			throw BinderException("Missing value for parameter %s in function call to %s", param.GetName(),
			                      function.GetName());
		}
		if (param.GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
			named_arguments_names.push_back(param.GetName());
		}
	}

	if (!args_param) {
		// Without "*args", positional arguments beyond the signature stay behind the resolved arguments
		for (idx_t i = positional_count; i < passed_count; i++) {
			add_argument(std::move(positional_arguments[i]), Identifier());
		}
	}

	const auto positional_argument_count = resolved_arguments.size() - named_arguments_names.size();
	bound_function.SetNamedArguments(positional_argument_count, std::move(named_arguments_names));
	arguments = std::move(resolved_arguments);

	return resolved_names;
}

// The names of the named arguments have to stay parallel to the last arguments
static void VerifyArgumentCount(const BoundSimpleFunction &bound_function, idx_t resolved_count, idx_t argument_count) {
	if (resolved_count != argument_count && !bound_function.GetNamedArguments().empty()) {
		throw InternalException("Function %s cannot add or remove arguments in its bind callback when it is "
		                        "called with keyword-only or '**kwargs' arguments",
		                        bound_function.GetName());
	}
}

static std::vector<LogicalType> CaptureLogicalArguments(const BoundSimpleFunction &function,
                                                   const std::vector<std::unique_ptr<Expression>> &arguments) {
	D_ASSERT(function.GetArguments().size() == arguments.size());
	std::vector<LogicalType> result;
	result.reserve(arguments.size());
	for (idx_t argument_index = 0; argument_index < arguments.size(); argument_index++) {
		auto target_type = function.GetArguments()[argument_index];
		PrepareTypeForCast(target_type);
		result.push_back(target_type.IsComplete() ? target_type : arguments[argument_index]->GetReturnType());
	}
	return result;
}

std::pair<BoundScalarFunction, std::unique_ptr<FunctionData>>
FunctionBinder::ResolveFunction(std::shared_ptr<const ScalarFunction> function_p, std::vector<std::unique_ptr<Expression>> &arguments,
                                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments) {
	auto &function = *function_p;
	// Make a BoundScalarFunction out of the ScalarFunction, so we can store bind info and other properties in it.
	BoundScalarFunction bound_function(std::move(function_p));

	// Reorder named args and expand the variadic arguments
	auto argument_names = ResolveArguments(function, bound_function, arguments, named_arguments);
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &declared = bound_function.GetArguments()[i];
		if (declared.id() == LogicalTypeId::DECIMAL &&
		    arguments[i]->GetExpressionClass() == ExpressionClass::BOUND_PARAMETER &&
		    arguments[i]->GetReturnType().IsUnknown()) {
			arguments[i] = BoundCastExpression::AddCastToType(context, std::move(arguments[i]),
			                                                  MacroFunction::WithoutTypmod(declared, context));
		}
	}

	// Attempt to resolve template types, before we call the "Bind" callback.
	ResolveTemplateTypes(bound_function, arguments);
	bound_function.SetLogicalArguments(CaptureLogicalArguments(bound_function, arguments));

	std::unique_ptr<FunctionData> bind_info;

	if (bound_function.HasBindCallback()) {
		BindScalarFunctionInput input(context, bound_function, arguments, argument_names, binder);
		bind_info = bound_function.GetBindCallback()(input);
		VerifyArgumentCount(bound_function, argument_names.size(), arguments.size());
	}

	// After the "bind" callback, we verify that all template types are bound to concrete types.
	CheckTemplateTypesResolved(bound_function);

	if (bound_function.HasModifiedDatabasesCallback() && binder) {
		auto &properties = binder->GetStatementProperties();
		FunctionModifiedDatabasesInput input(bind_info, properties);
		bound_function.GetModifiedDatabasesCallback()(context, input);
	}
	if (bound_function.IsParallelUnsafe() && binder) {
		binder->GetStatementProperties().parallel_unsafe = true;
	}

	HandleCollations(context, bound_function, bound_function.GetProperties(), arguments);
	bound_function.SetLogicalReturnType(bound_function.GetReturnType());

	// check if we need to add casts to the children
	CastToFunctionArguments(bound_function, arguments);

	return {std::move(bound_function), std::move(bind_info)};
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(std::shared_ptr<const ScalarFunction> function,
                                                          std::vector<std::unique_ptr<Expression>> children, bool is_operator,
                                                          optional_ptr<Binder> binder) {
	return BindScalarFunction(std::move(function), std::move(children), {}, is_operator, binder);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(const ScalarFunction &function,
                                                          std::vector<std::unique_ptr<Expression>> children, bool is_operator,
                                                          optional_ptr<Binder> binder) {
	return BindScalarFunction(std::make_shared<ScalarFunction>(function), std::move(children), {}, is_operator, binder);
}

std::unique_ptr<Expression> FunctionBinder::BindScalarFunction(std::shared_ptr<const ScalarFunction> function,
                                                          std::vector<std::unique_ptr<Expression>> children,
                                                          std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args,
                                                          bool is_operator, optional_ptr<Binder> binder) {
	auto [bound_function, bind_info] = ResolveFunction(std::move(function), children, keyword_args);

	std::unique_ptr<Expression> result;

	auto result_func = std::make_unique<BoundFunctionExpression>(std::move(bound_function), std::move(children),
	                                                      std::move(bind_info), is_operator);
	if (binder) {
		result_func->BoundRoleMutable() = binder->BoundRole();
		result_func->BoundSearchPathMutable() = binder->BoundSearchPath();
	}

	if (binder && result_func->Function().GetStability() == FunctionStability::CONSISTENT_WITHIN_QUERY) {
		// the result depends on the query it is bound in, also when the bind_expression callback folds it
		binder->SetAlwaysRequireRebind();
	}
	if (result_func->Function().HasBindExpressionCallback()) {
		// if a bind_expression callback is registered - call it and emit the resulting expression
		FunctionBindExpressionInput input(context, result_func->FunctionMutable(), result_func->BindInfoMutable().get(),
		                                  result_func->GetChildrenMutable());
		result = result_func->Function().GetBindExpressionCallback()(input);
	}

	if (!result) {
		result = std::move(result_func);
	}

	return result;
}

std::pair<BoundAggregateFunction, std::unique_ptr<FunctionData>>
FunctionBinder::ResolveFunction(std::shared_ptr<const AggregateFunction> function_p,
                                std::vector<std::unique_ptr<Expression>> &children,
                                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments) {
	auto &function = *function_p;
	// Make a BoundFunction out of the func
	BoundAggregateFunction bound_function(std::move(function_p));

	// Reorder named args and expand the variadic arguments
	auto argument_names = ResolveArguments(function, bound_function, children, named_arguments);

	ResolveTemplateTypes(bound_function, children);
	bound_function.SetLogicalArguments(CaptureLogicalArguments(bound_function, children));

	std::unique_ptr<FunctionData> bind_info;

	if (bound_function.GetCallbacks().HasBindCallback()) {
		BindAggregateFunctionInput input(context, bound_function, children, argument_names, binder);
		bind_info = bound_function.GetCallbacks().GetBindCallback()(input);

		// we may have lost some arguments in the bind
		children.resize(std::min(bound_function.GetArguments().size(), children.size()));
		VerifyArgumentCount(bound_function, argument_names.size(), children.size());
	}

	CheckTemplateTypesResolved(bound_function);
	bound_function.SetLogicalReturnType(bound_function.GetReturnType());

	// check if we need to add casts to the children
	CastToFunctionArguments(bound_function, children);

	return {std::move(bound_function), std::move(bind_info)};
}

std::unique_ptr<BoundAggregateExpression> FunctionBinder::BindAggregateFunction(std::shared_ptr<const AggregateFunction> function,
                                                                           std::vector<std::unique_ptr<Expression>> children,
                                                                           std::unique_ptr<Expression> filter,
                                                                           AggregateType aggr_type) {
	return BindAggregateFunction(std::move(function), std::move(children), {}, std::move(filter), aggr_type);
}

std::unique_ptr<BoundAggregateExpression> FunctionBinder::BindAggregateFunction(const AggregateFunction &function,
                                                                           std::vector<std::unique_ptr<Expression>> children,
                                                                           std::unique_ptr<Expression> filter,
                                                                           AggregateType aggr_type) {
	return BindAggregateFunction(std::make_shared<AggregateFunction>(function), std::move(children), {},
	                             std::move(filter), aggr_type);
}

std::unique_ptr<BoundAggregateExpression>
FunctionBinder::BindAggregateFunction(std::shared_ptr<const AggregateFunction> function,
                                      std::vector<std::unique_ptr<Expression>> children,
                                      std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args,
                                      std::unique_ptr<Expression> filter, AggregateType aggr_type) {
	auto [bound_function, bind_info] = ResolveFunction(std::move(function), children, keyword_args);

	return std::make_unique<BoundAggregateExpression>(std::move(bound_function), std::move(children), std::move(filter),
	                                           std::move(bind_info), aggr_type);
}

std::unique_ptr<BoundAggregateExpression>
FunctionBinder::BindAggregateFunction(const AggregateFunctionCatalogEntry &func,
                                      std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments, ErrorData &error,
                                      std::unique_ptr<Expression> filter, AggregateType aggr_type) {
	// select the best matching overload (this may name positional arguments by their alias for functions that opt
	// into implicit argument naming, e.g. struct_pack/row)
	auto best_function = BindFunctionFromArguments(func.name, func.functions, arguments, error);
	if (!best_function.IsValid()) {
		return nullptr;
	}

	// found a matching function!
	Execute(binder, context, func);
	auto bound_function = func.functions.GetFunctionByOffset(best_function.GetIndex());

	// now that the overload is fixed, split the arguments into their final positional/named children
	auto [regular_args, keyword_args] = SplitArguments(std::move(arguments));

	return BindAggregateFunction(std::move(bound_function), std::move(regular_args), std::move(keyword_args),
	                             std::move(filter), aggr_type);
}

std::pair<BoundWindowFunction, std::unique_ptr<FunctionData>>
FunctionBinder::ResolveFunction(std::shared_ptr<const WindowFunction> function_p, std::vector<std::unique_ptr<Expression>> &children,
                                std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> &named_arguments,
                                optional_ptr<std::vector<LogicalType>> order_types,
                                optional_ptr<std::vector<LogicalType>> arg_order_types) {
	auto &function = *function_p;
	BoundWindowFunction bound_function(std::move(function_p));

	// Reorder named args and expand the variadic arguments
	auto argument_names = ResolveArguments(function, bound_function, children, named_arguments);

	ResolveTemplateTypes(bound_function, children);
	auto logical_arguments = CaptureLogicalArguments(bound_function, children);
	auto argument_types = bound_function.GetArguments();

	std::unique_ptr<FunctionData> bind_info;

	if (bound_function.HasBindCallback()) {
		BindWindowFunctionInput input(context, bound_function, children, argument_names, order_types, arg_order_types);
		bind_info = bound_function.GetBindCallback()(input);
		// we may have lost some arguments in the bind
		children.resize(std::min(bound_function.GetArguments().size(), children.size()));
		VerifyArgumentCount(bound_function, argument_names.size(), children.size());
	}

	CheckTemplateTypesResolved(bound_function);
	for (idx_t i = 0; i < argument_types.size() && i < bound_function.GetArguments().size(); i++) {
		if (!argument_types[i].IsComplete() && bound_function.GetArguments()[i].IsComplete()) {
			logical_arguments[i] = bound_function.GetArguments()[i];
		}
	}
	bound_function.SetLogicalArguments(std::move(logical_arguments));
	bound_function.SetLogicalReturnType(bound_function.GetReturnType());

	// check if we need to add casts to the children
	CastToFunctionArguments(bound_function, children);

	return {std::move(bound_function), std::move(bind_info)};
}

std::unique_ptr<BoundWindowExpression>
FunctionBinder::BindWindowFunction(std::shared_ptr<const WindowFunction> function, std::vector<std::unique_ptr<Expression>> children,
                                   std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> keyword_args,
                                   std::vector<LogicalType> &order_types, std::vector<LogicalType> &arg_order_types) {
	auto [bound_function, bind_info] =
	    ResolveFunction(std::move(function), children, keyword_args, order_types, arg_order_types);
	auto return_type = bound_function.GetReturnType();

	auto window = std::make_unique<BoundWindowFunction>(std::move(bound_function));
	auto result = std::make_unique<BoundWindowExpression>(return_type, nullptr, std::move(window), std::move(bind_info));
	result->GetChildrenMutable() = std::move(children);

	return result;
}

std::unique_ptr<BoundWindowExpression> FunctionBinder::BindWindowFunction(const WindowFunction &function,
                                                                     std::vector<std::unique_ptr<Expression>> children,
                                                                     std::vector<LogicalType> &order_types,
                                                                     std::vector<LogicalType> &arg_order_types) {
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> empty_keyword_args;
	return BindWindowFunction(std::make_shared<WindowFunction>(function), std::move(children),
	                          std::move(empty_keyword_args), order_types, arg_order_types);
}

std::unique_ptr<BoundWindowExpression>
FunctionBinder::BindWindowFunction(const WindowFunctionCatalogEntry &func,
                                   std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments, ErrorData &error,
                                   std::vector<LogicalType> &order_types, std::vector<LogicalType> &arg_order_types) {
	// select the best matching overload
	auto best_function = BindFunctionFromArguments(func.name, func.functions, arguments, error);
	if (!best_function.IsValid()) {
		return nullptr;
	}

	// found a matching function!
	Execute(binder, context, func);
	auto bound_function = func.functions.GetFunctionByOffset(best_function.GetIndex());

	// now that the overload is fixed, split the arguments into their final positional/named children
	auto [regular_args, keyword_args] = SplitArguments(std::move(arguments));

	return BindWindowFunction(std::move(bound_function), std::move(regular_args), std::move(keyword_args), order_types,
	                          arg_order_types);
}

} // namespace duckdb

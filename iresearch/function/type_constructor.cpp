#include "iresearch/function/type_constructor.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/function/function_binder.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <algorithm>
#include <array>
#include <string_view>

namespace duckdb {

namespace {

LogicalType BindIdentityType(BindLogicalTypeInput &input) {
	return input.base_type;
}

} // namespace

FunctionSignature TypeConstructor::Signature() {
	return FunctionSignature(std::vector<FunctionParameter>(), LogicalType::TYPE());
}

TypeConstructor::TypeConstructor(Identifier name, FunctionSignature signature_p, bind_logical_type_function_t bind)
    : SimpleFunction(std::move(name), std::move(signature_p)), bind_function(bind) {
	D_ASSERT(bind_function);
	signature.Verify();
}

TypeConstructor::TypeConstructor(FunctionSignature signature_p, bind_logical_type_function_t bind)
    : TypeConstructor(Identifier(), std::move(signature_p), bind) {
}

TypeConstructor TypeConstructor::Identity(Identifier name) {
	return TypeConstructor(std::move(name), Signature(), BindIdentityType);
}

TypeConstructor TypeConstructor::Unchecked(Identifier name, bind_logical_type_function_t bind) {
	// accepts anything, the bind function validates the arguments itself
	auto signature = Signature();
	signature.AddArgs("args", LogicalType::ANY).AddKwargs("kwargs", LogicalType::ANY);
	return TypeConstructor(std::move(name), std::move(signature), bind);
}

TypeConstructorSet::TypeConstructorSet() : FunctionSet<TypeConstructor>(Identifier()) {
}

TypeConstructorSet::TypeConstructorSet(Identifier name) : FunctionSet<TypeConstructor>(std::move(name)) {
}

namespace {

//! The type an argument is matched against. A modifier is always a constant, so an integer one matches as an
//! integer literal exactly as it would in a function call - that is what lets DECIMAL(10) bind to a UTINYINT
//! parameter, as the literal is known to fit.
//! Only overload matching uses this; errors report the value's own type.
LogicalType MatchType(const TypeArgument &arg) {
	if (arg.IsTypeArgument()) {
		return arg.GetType();
	}
	auto &value = arg.GetValue();
	auto &type = value.type();
	if (type.IsIntegral() && !value.IsNull()) {
		return LogicalType::INTEGER_LITERAL(value);
	}
	if (type.id() == LogicalTypeId::VARCHAR && !value.IsNull()) {
		return LogicalType(LogicalTypeId::STRING_LITERAL);
	}
	return type;
}

//! How a constructor reads in an error: MAP(key TYPE, value TYPE). Deliberately not SimpleFunction::ToString(),
//! which quotes identifiers and appends the "-> TYPE" return that every constructor trivially shares.
std::string ConstructorToString(const Identifier &type_name, const TypeConstructor &constructor) {
	return absl::StrCat(
	    type_name.GetIdentifierName(), "(",
	    absl::StrJoin(constructor.GetSignature().GetParameters(), ", ",
	                  [](std::string *out, const FunctionParameter &param) {
		                  switch (param.GetKind()) {
		                  case FunctionParameterKind::VAR_POSITIONAL:
			                  absl::StrAppend(out, param.GetType().ToString(), "...");
			                  return;
		                  case FunctionParameterKind::VAR_KEYWORD:
			                  absl::StrAppend(out, param.GetName().GetIdentifierName(), " := ",
			                                  param.GetType().ToString(), "...");
			                  return;
		                  default:
			                  break;
		                  }
		                  if (param.HasDefaultValue()) {
			                  absl::StrAppend(out, param.GetName().GetIdentifierName(), " ", param.GetType().ToString(),
			                                  " := ", param.GetDefaultValue()->ToString());
		                  } else {
			                  absl::StrAppend(out, param.GetName().GetIdentifierName(), " ", param.GetType().ToString());
		                  }
	                  }),
	    ")");
}

//! The type parameters of the call being bound, as (VARCHAR, INTEGER)
std::string ArgumentsToString(const std::vector<TypeArgument> &arguments) {
	return absl::StrCat("(", absl::StrJoin(arguments, ", ", [](std::string *out, const TypeArgument &arg) {
		                    if (arg.HasName()) {
			                    absl::StrAppend(out, arg.GetName(), " := ", arg.GetType().ToString());
		                    } else {
			                    absl::StrAppend(out, arg.GetType().ToString());
		                    }
	                    }),
	                    ")");
}

std::string CandidateList(const Identifier &type_name, const std::vector<std::shared_ptr<const TypeConstructor>> &constructors,
                     const std::vector<idx_t> &offsets) {
	std::string result = "\n\tCandidate definitions:";
	for (auto offset : offsets) {
		absl::StrAppend(&result, "\n\t", ConstructorToString(type_name, *constructors[offset]));
	}
	return result;
}

//! How a modifier is referred to in errors: by its parameter name where it has one, by its position otherwise.
std::string ArgumentName(const Identifier &name, idx_t position) {
	if (name.empty()) {
		return absl::StrCat(position + 1);
	}
	return SQLQuotedIdentifier::ToString(name);
}

bool KeepsTypeArgument(const TypeArgument &arg, const LogicalType &target) {
	return arg.IsTypeArgument() && (target.id() == LogicalTypeId::TYPE || target.id() == LogicalTypeId::ANY);
}

//! Cast a modifier to the type its parameter declares. Overload selection already established the cast is possible.
Value CastArgument(const Identifier &type_name, const std::string &arg_name, const Value &value, const LogicalType &target,
                   QueryLocation location) {
	if (target.id() == LogicalTypeId::ANY) {
		return value;
	}
	if (value.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Type parameter ", arg_name, " for type ", SQLQuotedIdentifier::ToString(type_name),
		                        " cannot be NULL"),
		                CURSOR_POS(location));
	}
	if (value.type() == target) {
		return value;
	}
	std::string error;
	auto result = value.DefaultTryCastAs(target, &error);
	if (!result) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
		                ERR_MSG("Type parameter ", arg_name, " for type ", SQLQuotedIdentifier::ToString(type_name),
		                        " must be of type ", target.ToString(), ", but ", value.ToString(),
		                        " could not be converted: ", error),
		                CURSOR_POS(location));
	}
	return *result;
}

//! Reorder the call arguments into the constructor's declared parameter order, filling in defaults, and cast every
//! value to the type its parameter declares. Any argument beyond the declared parameters is appended in call order
//! with its name preserved.
std::vector<TypeArgument> NormalizeArguments(const Identifier &type_name, const TypeConstructor &constructor,
                                        const std::vector<TypeArgument> &arguments, QueryLocation type_location) {
	const auto &sig = constructor.GetSignature();
	const auto param_count = sig.GetPositionalParameterCount();

	std::vector<TypeArgument> result;
	std::vector<optional_ptr<const TypeArgument>> slots(param_count);
	// the position is the argument's index in the call, used to refer to unnamed arguments in errors
	std::vector<std::pair<idx_t, std::reference_wrapper<const TypeArgument>>> varargs;

	idx_t positional_count = 0;
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &arg = arguments[i];
		if (arg.HasName()) {
			continue;
		}
		if (positional_count < param_count) {
			slots[positional_count] = arg;
		} else {
			varargs.emplace_back(i, arg);
		}
		positional_count++;
	}

	identifier_set_t seen_names;
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &arg = arguments[i];
		if (!arg.HasName()) {
			continue;
		}
		auto name = Identifier(arg.GetName());
		if (seen_names.find(name) != seen_names.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Duplicate type parameter ", arg.GetName(), " for type ",
			                        SQLQuotedIdentifier::ToString(type_name)),
			                CURSOR_POS(arg.GetQueryLocation()));
		}
		seen_names.insert(name);

		auto param_idx = sig.GetParameterIndexByName(name);
		if (!param_idx.IsValid()) {
			// not a declared parameter - it can only be a named vararg
			varargs.emplace_back(i, arg);
			continue;
		}
		auto index = param_idx.GetIndex();
		if (slots[index]) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Type parameter ", SQLQuotedIdentifier::ToString(sig.GetParameter(index).GetName()),
			                        " for type ", SQLQuotedIdentifier::ToString(type_name),
			                        " was provided both by position and by name"),
			                CURSOR_POS(arg.GetQueryLocation()));
		}
		slots[index] = arg;
	}

	for (idx_t i = 0; i < param_count; i++) {
		auto &param = sig.GetParameter(i);
		auto supplied = slots[i];
		// a parameter filled in from its default has no source text - point at the type instead
		auto location = supplied ? supplied->GetQueryLocation() : type_location;
		if (supplied && KeepsTypeArgument(*supplied, param.GetType())) {
			result.emplace_back(param.GetName().GetIdentifierName(), supplied->GetTypeArgument(), location);
			continue;
		}
		optional_ptr<const Value> value = supplied ? &supplied->GetValue() : param.GetDefaultValue().get();
		if (!value) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Missing type parameter ", SQLQuotedIdentifier::ToString(param.GetName()),
			                        " for type ", SQLQuotedIdentifier::ToString(type_name)),
			                CURSOR_POS(type_location));
		}
		auto arg_name = ArgumentName(param.GetName(), i);
		result.emplace_back(param.GetName().GetIdentifierName(),
		                    CastArgument(type_name, arg_name, *value, param.GetType(), location), location);
	}

	for (auto &entry : varargs) {
		auto &arg = entry.second.get();
		auto arg_name = ArgumentName(Identifier(arg.GetName()), entry.first);
		auto location = arg.GetQueryLocation();
		// a named modifier is received by "**kwargs", an unnamed one by "*args"
		auto param = arg.HasName() ? sig.GetKwargs() : sig.GetArgs();
		auto &target = param ? param->GetType() : LogicalType::ANY;
		if (KeepsTypeArgument(arg, target)) {
			result.emplace_back(arg.GetName(), arg.GetTypeArgument(), location);
			continue;
		}
		result.emplace_back(arg.GetName(), CastArgument(type_name, arg_name, arg.GetValue(), target, location),
		                    location);
	}
	return result;
}

} // namespace

LogicalType TypeConstructorSet::Bind(optional_ptr<ClientContext> context, const LogicalType &base_type,
                                     const std::vector<TypeArgument> &arguments, QueryLocation query_location) const {
	D_ASSERT(!functions.empty());

	// Fast path for the common case: a single constructor taking no modifiers, which is every type that is not
	// parameterised. It also gets a dedicated error, as the generic one would list a single empty candidate.
	if (functions.size() == 1) {
		const auto &sig = functions[0]->GetSignature();
		if (sig.GetParameterCount() == 0) {
			if (!arguments.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Type ", SQLQuotedIdentifier::ToString(name), " does not take any type parameters"),
				                CURSOR_POS(query_location));
			}
			std::vector<TypeArgument> modifiers;
			BindLogicalTypeInput input {context, base_type, modifiers, query_location};
			return functions[0]->GetBindFunction()(input);
		}
	}

	std::vector<LogicalType> positional;
	std::vector<std::pair<Identifier, LogicalType>> named;
	for (auto &arg : arguments) {
		if (arg.HasName()) {
			named.emplace_back(Identifier(arg.GetName()), MatchType(arg));
		} else if (named.empty()) {
			positional.push_back(MatchType(arg));
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Type parameter ", arg.GetValue().ToString(), " for type ",
			                        SQLQuotedIdentifier::ToString(name), " cannot follow a named type parameter"),
			                CURSOR_POS(arg.GetQueryLocation()));
		}
	}

	// The candidates are selected with the regular function machinery, but reported in terms of types - a type is
	// not a function, and "no function matches" reads as a mistake rather than as a bad type.
	ErrorData error;
	auto candidates = FunctionOverloads::Candidates(context, name, *this, positional, named, error);
	if (candidates.empty()) {
		std::vector<idx_t> all;
		for (idx_t i = 0; i < functions.size(); i++) {
			all.push_back(i);
		}
		if (arguments.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Type ", SQLQuotedIdentifier::ToString(name), " requires type parameters",
			                        CandidateList(name, functions, all)),
			                CURSOR_POS(query_location));
		}
		const bool integer_modifiers = std::all_of(functions.begin(), functions.end(), [](const auto &function) {
			const auto &sig = function->GetSignature();
			for (idx_t i = 0; i < sig.GetParameterCount(); i++) {
				if (!sig.GetParameter(i).GetType().IsIntegral()) {
					return false;
				}
			}
			return !sig.GetArgs() && !sig.GetKwargs();
		});
		static constexpr std::array<std::string_view, 6> kIntegerLiteralOnly {"float", "varchar", "bpchar",
		                                                                       "char",  "timestamp", "interval"};
		const bool integer_literal_only = std::any_of(kIntegerLiteralOnly.begin(), kIntegerLiteralOnly.end(),
		                                              [&](std::string_view keyword) { return name == Identifier(keyword); });
		if (integer_modifiers || integer_literal_only) {
			for (auto &arg : arguments) {
				if (arg.IsTypeArgument()) {
					continue;
				}
				const auto &value = arg.GetValue();
				if (!value.IsNull() && value.type().IsIntegral()) {
					continue;
				}
				if (integer_literal_only) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("syntax error at or near \"",
					                        value.IsNull()                                  ? std::string("NULL")
					                        : value.type().id() == LogicalTypeId::VARCHAR ? absl::StrCat("'", value.ToString(), "'")
					                                                                       : value.ToString(),
					                        "\""),
					                CURSOR_POS(arg.GetQueryLocation()));
				}
				const bool simple_constant =
				    !value.IsNull() && (value.type().IsNumeric() || value.type().id() == LogicalTypeId::VARCHAR);
				if (!simple_constant) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
					                ERR_MSG("type modifiers must be simple constants or identifiers"),
					                CURSOR_POS(arg.GetQueryLocation()));
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
				                ERR_MSG("invalid input syntax for type integer: \"", value.ToString(), "\""),
				                CURSOR_POS(arg.GetQueryLocation()));
			}
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Type ", SQLQuotedIdentifier::ToString(name), " does not accept type parameters ",
		                        ArgumentsToString(arguments), CandidateList(name, functions, all)),
		                CURSOR_POS(query_location));
	}
	if (candidates.size() > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_FUNCTION),
		                ERR_MSG("Could not choose a definition of type ", SQLQuotedIdentifier::ToString(name),
		                        " for the type parameters ", ArgumentsToString(arguments),
		                        ". In order to select one, please add explicit type casts.",
		                        CandidateList(name, functions, candidates)),
		                CURSOR_POS(query_location));
	}
	auto &constructor = *GetFunctionByOffset(candidates[0]);

	auto modifiers = NormalizeArguments(name, constructor, arguments, query_location);
	BindLogicalTypeInput input {context, base_type, modifiers, query_location};
	return constructor.GetBindFunction()(input);
}

} // namespace duckdb

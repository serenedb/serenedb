#include "iresearch/planner/collation_binding.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/catalog/catalog_entry/collate_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/builtins.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

#include <optional>

namespace duckdb {
constexpr const char *CollateCatalogEntry::Name;

static std::vector<std::string> GetVarcharCollationFunctions(ClientContext &context, const LogicalType &sql_type,
                                                   CollationType type) {
	std::vector<std::string> result;
	if (sql_type.id() != LogicalTypeId::VARCHAR) {
		// only VARCHAR columns require collation
		return result;
	}
	// replace default collation with system collation
	std::string collation(StringType::GetCollation(sql_type));
	if (collation.empty()) {
		collation = Settings::Get<DefaultCollationSetting>(context);
	}
	absl::AsciiStrToLower(&collation);

	// PG-compat: collations can be schema-qualified ("pg_catalog.default",
	// "pg_catalog.C", ...).
	static constexpr std::string_view kPgCatalogPrefix = "pg_catalog.";
	if (collation.starts_with(kPgCatalogPrefix)) {
		collation.erase(0, kPgCatalogPrefix.size());
	}

	// bind
	if (collation.empty() || collation == "binary" || collation == "c" || collation == "posix" ||
	    collation == "default") {
		// no collation or binary collation: skip
		return result;
	}
	std::vector<std::string_view> splits = absl::StrSplit(collation, '.', absl::SkipEmpty());
	if (splits.empty()) {
		splits.emplace_back(collation);
	}
	std::vector<std::reference_wrapper<CollateCatalogEntry>> entries;
	irs::containers::NodeHashSet<std::string> collations;
	for (auto collation_argument : splits) {
		if (!collations.emplace(collation_argument).second) {
			// we already applied this collation
			continue;
		}
		auto &collation_entry = Catalog::GetBuiltinEntry<CollateCatalogEntry>(context, Identifier(collation_argument));
		if (collation_entry.combinable) {
			entries.insert(entries.begin(), collation_entry);
		} else {
			if (!entries.empty() && !entries.back().get().combinable) {
				throw BinderException("Cannot combine collation types %s and %s", entries.back().get().name,
				                      collation_entry.name);
			}
			entries.push_back(collation_entry);
		}
	}
	for (auto &entry : entries) {
		auto &collation_entry = entry.get();
		if (!collation_entry.combinable && type == CollationType::COMBINABLE_COLLATIONS) {
			// not a combinable collation - only apply the (preceding) combinable collations
			break;
		}
		result.push_back(collation_entry.function.GetName().GetIdentifierName());
	}
	return result;
}

static std::vector<std::string> GetTimeTZCollationFunctions(ClientContext &, const LogicalType &sql_type, CollationType) {
	if (sql_type.id() != LogicalTypeId::TIME_TZ) {
		return std::vector<std::string>();
	}
	return {"timetz_byte_comparable"};
}

static std::vector<std::string> GetBitStringCollationFunctions(ClientContext &, const LogicalType &sql_type, CollationType) {
	if (sql_type.id() != LogicalTypeId::BIT) {
		return std::vector<std::string>();
	}
	return {"bitstring_byte_comparable"};
}

static std::vector<std::string> GetIntervalCollationFunctions(ClientContext &, const LogicalType &sql_type,
                                                              CollationType type) {
	if (sql_type.id() != LogicalTypeId::INTERVAL || type == CollationType::SORT_KEY_COLLATIONS) {
		return std::vector<std::string>();
	}
	return {"normalized_interval"};
}

static std::vector<std::string> GetVariantCollationFunctions(ClientContext &, const LogicalType &sql_type, CollationType) {
	if (sql_type.id() != LogicalTypeId::VARIANT) {
		return std::vector<std::string>();
	}
	return {"variant_comparator"};
}

static constexpr get_collation_functions_t COLLATIONS[] = {
    GetVarcharCollationFunctions,  GetTimeTZCollationFunctions, GetBitStringCollationFunctions,
    GetIntervalCollationFunctions, GetVariantCollationFunctions, GetBuiltinCollationFunctions,
};

//! Binds the scalar function with the given name (looked up from the system catalog) around "source".
static std::unique_ptr<Expression> ApplyCollationFunction(ClientContext &context, const std::string &function_name,
                                                     std::unique_ptr<Expression> source) {
	auto source_alias = source->GetAlias();
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(source));
	FunctionBinder function_binder(context);
	auto function =
	    function_binder.BindScalarFunction(Identifier::DefaultSchema(), Identifier(function_name), std::move(children));
	function->SetAlias(source_alias);
	return function;
}

static std::vector<std::unique_ptr<Expression>> ExtractFields(FunctionBinder &function_binder, const Expression &source,
                                                              const LogicalType &sql_type) {
	std::vector<std::unique_ptr<Expression>> fields;
	const auto extract = [&](std::string_view function, std::optional<Value> field) {
		std::vector<std::unique_ptr<Expression>> arguments;
		arguments.push_back(source.Copy());
		if (field) {
			arguments.push_back(std::make_unique<BoundConstantExpression>(*std::move(field)));
		}
		fields.push_back(function_binder.BindScalarFunction(Identifier::DefaultSchema(), Identifier(function),
		                                                    std::move(arguments)));
	};
	if (sql_type.id() == LogicalTypeId::UNION) {
		extract("union_tag", std::nullopt);
		for (idx_t i = 0; i < UnionType::GetMemberCount(sql_type); i++) {
			extract("union_extract", Value(UnionType::GetMemberName(sql_type, i).GetIdentifierName()));
		}
		return fields;
	}
	const auto function = StructType::IsUnnamed(sql_type) ? "struct_extract" : "struct_extract_at";
	for (idx_t i = 0; i < StructType::GetChildCount(sql_type); i++) {
		extract(function, Value::BIGINT(NumericCast<int64_t>(i + 1)));
	}
	return fields;
}

//! Pushes collations into the fields of a STRUCT/TUPLE, or the tag and members of a UNION, using invoke with a lambda
//! that rebuilds the value and preserves NULLs. Evaluates the source once. Returns false if no fields require
//! collation.
static bool PushStructCollation(ClientContext &context, std::unique_ptr<Expression> &source, const LogicalType &sql_type,
                                CollationType type) {
	const Identifier lambda_parameter("x");
	auto lambda_parameter_expr = std::make_unique<BoundReferenceExpression>(lambda_parameter, sql_type, idx_t(0));
	FunctionBinder function_binder(context);
	auto fields = ExtractFields(function_binder, *lambda_parameter_expr, sql_type);

	bool requires_collation = false;
	auto &field_types = StructType::GetChildTypes(sql_type);
	for (idx_t i = 0; i < fields.size(); i++) {
		// Wrap the extracted field in its collation functions, recursing into nested fields.
		requires_collation |= CollationBinding::PushCollation(context, fields[i], field_types[i].second, type);
		fields[i]->SetAlias(Identifier(field_types[i].first));
	}

	if (!requires_collation) {
		return false;
	}

	// Rebuild with the transformed field types, as the fields type can change
	const auto pack_function = sql_type.id() == LogicalTypeId::STRUCT ? "struct_pack" : "row";
	auto result = function_binder.BindScalarFunction(Identifier::DefaultSchema(), Identifier(pack_function),
	                                                 std::move(fields));
	// A NULL struct must remain distinct from a struct containing only NULL fields.
	auto is_null = std::make_unique<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
	is_null->GetChildrenMutable().push_back(lambda_parameter_expr->Copy());
	auto null_result = std::make_unique<BoundConstantExpression>(Value(result->GetReturnType()));
	auto body = std::make_shared<BoundCaseExpression>(std::move(is_null), std::move(null_result), std::move(result));
	auto lambda = std::make_unique<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body), 1);
	lambda->SetParameterNames({lambda_parameter});

	// Invoke evaluates the source once, even when several fields need collations.
	auto source_alias = source->GetAlias();
	std::vector<std::unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(lambda));
	arguments.push_back(std::move(source));
	source = function_binder.BindScalarFunction(Identifier::DefaultSchema(), "invoke", std::move(arguments));
	source->SetAlias(source_alias);
	return true;
}

//! Pushes a collation into a LIST/ARRAY type, or the entries of a MAP, by wrapping the source in a list_transform that
//! applies the collation to every element via a lambda. Returns false if the elements do not require collation, or if
//! list_transform is not available (i.e. the core_functions extension is not loaded).
static bool PushNestedCollation(ClientContext &context, std::unique_ptr<Expression> &source, const LogicalType &child_type,
                                CollationType type) {
	// build a lambda body that applies the collation to the lambda parameter (a reference to the child element)
	const Identifier lambda_parameter("x");
	std::unique_ptr<Expression> lambda_body = std::make_unique<BoundReferenceExpression>(lambda_parameter, child_type, idx_t(0));
	if (!CollationBinding::PushCollation(context, lambda_body, child_type, type)) {
		// the child type does not require collation - nothing to push
		return false;
	}

	auto list_transform = Catalog::GetBuiltinEntry<ScalarFunctionCatalogEntry>(context, Identifier("list_transform"),
	                                                                           OnEntryNotFound::RETURN_NULL);
	if (!list_transform) {
		// list_transform is not available - cannot push the collation into the list
		return false;
	}

	auto bound_lambda =
	    std::make_unique<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(lambda_body), idx_t(1));
	bound_lambda->SetParameterNames({lambda_parameter});
	if (source->GetReturnType().id() == LogicalTypeId::MAP) {
		source = ApplyCollationFunction(context, "map_entries", std::move(source));
	}
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(source));
	children.push_back(std::move(bound_lambda));

	FunctionBinder function_binder(context);
	ErrorData error;
	auto function = function_binder.BindScalarFunction(*list_transform, std::move(children), error);
	if (!function) {
		error.Throw();
	}
	source = std::move(function);
	return true;
}

bool CollationBinding::PushCollation(ClientContext &context, std::unique_ptr<Expression> &source,
                                     const LogicalType &sql_type, CollationType type) {
	StackDepth::Check();
	for (auto get_collation_functions : COLLATIONS) {
		auto functions = get_collation_functions(context, sql_type, type);
		if (functions.empty()) {
			continue;
		}
		// successfully retrieved the collation functions - apply them to the source expression
		for (auto &function_name : functions) {
			source = ApplyCollationFunction(context, function_name, std::move(source));
		}
		return true;
	}
	const auto is_sort_key = type == CollationType::SORT_KEY_COLLATIONS;
	switch (sql_type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		return PushStructCollation(context, source, sql_type, type);
	case LogicalTypeId::UNION:
		return !is_sort_key && PushStructCollation(context, source, sql_type, type);
	case LogicalTypeId::LIST:
		return PushNestedCollation(context, source, ListType::GetChildType(sql_type), type);
	case LogicalTypeId::MAP:
		return !is_sort_key && PushNestedCollation(context, source, ListType::GetChildType(sql_type), type);
	case LogicalTypeId::ARRAY:
		return PushNestedCollation(context, source, ArrayType::GetChildType(sql_type), type);
	default:
		return false;
	}
}

} // namespace duckdb

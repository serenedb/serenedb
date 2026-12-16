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

#include <absl/strings/ascii.h>
#include <absl/strings/str_split.h>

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
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_COLLATION_MISMATCH),
				                ERR_MSG("Cannot combine collation types ",
				                        SQLQuotedIdentifier::ToString(entries.back().get().name), " and ",
				                        SQLQuotedIdentifier::ToString(collation_entry.name)));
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

static std::vector<std::string> GetIntervalCollationFunctions(ClientContext &, const LogicalType &sql_type, CollationType) {
	if (sql_type.id() != LogicalTypeId::INTERVAL) {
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

CollationBinding::CollationBinding() {
	RegisterCollation(CollationCallback(GetVarcharCollationFunctions));
	RegisterCollation(CollationCallback(GetTimeTZCollationFunctions));
	RegisterCollation(CollationCallback(GetBitStringCollationFunctions));
	RegisterCollation(CollationCallback(GetIntervalCollationFunctions));
	RegisterCollation(CollationCallback(GetVariantCollationFunctions));
}

void CollationBinding::RegisterCollation(CollationCallback callback) {
	collations.push_back(callback);
}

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

//! Pushes collations into STRUCT/TUPLE fields using invoke with a lambda that rebuilds the value and preserves NULLs.
//! Evaluates the source once. Returns false if no fields require collation.
static bool PushStructCollation(ClientContext &context, std::unique_ptr<Expression> &source, const LogicalType &sql_type,
                                CollationType type, const CollationBinding &binding) {
	const Identifier lambda_parameter("x");
	auto lambda_parameter_expr = std::make_unique<BoundReferenceExpression>(lambda_parameter, sql_type, idx_t(0));
	const bool is_tuple = sql_type.id() == LogicalTypeId::TUPLE;
	std::vector<std::unique_ptr<Expression>> fields;
	FunctionBinder function_binder(context);

	bool requires_collation = false;
	auto &child_types = StructType::GetChildTypes(sql_type);
	for (idx_t i = 0; i < child_types.size(); i++) {
		std::vector<std::unique_ptr<Expression>> arguments;
		arguments.push_back(lambda_parameter_expr->Copy());
		arguments.push_back(std::make_unique<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(i + 1))));
		auto field = function_binder.BindScalarFunction(Identifier::DefaultSchema(),
		                                                Identifier(is_tuple ? "struct_extract" : "struct_extract_at"),
		                                                std::move(arguments));
		// Wrap the extracted field in its collation functions, recursing into nested fields.
		requires_collation |= binding.PushCollation(context, field, child_types[i].second, type);
		field->SetAlias(Identifier(child_types[i].first));
		fields.push_back(std::move(field));
	}

	if (!requires_collation) {
		return false;
	}

	// Rebuild with the transformed field types, as the fields type can change
	auto result = function_binder.BindScalarFunction(Identifier::DefaultSchema(),
	                                                 Identifier(is_tuple ? "row" : "struct_pack"), std::move(fields));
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

//! Pushes a collation into a LIST/ARRAY type by wrapping the source in a list_transform that applies the collation to
//! every element via a lambda. Returns false if the elements do not require collation, or if list_transform is not
//! available (i.e. the core_functions extension is not loaded).
static bool PushNestedCollation(ClientContext &context, std::unique_ptr<Expression> &source, const LogicalType &child_type,
                                CollationType type, const CollationBinding &binding) {
	// build a lambda body that applies the collation to the lambda parameter (a reference to the child element)
	const Identifier lambda_parameter("x");
	std::unique_ptr<Expression> lambda_body = std::make_unique<BoundReferenceExpression>(lambda_parameter, child_type, idx_t(0));
	if (!binding.PushCollation(context, lambda_body, child_type, type)) {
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
                                     const LogicalType &sql_type, CollationType type) const {
	StackDepth::Check();
	// Leave collation of aliased structs, lists and arrays to the registered callbacks.
	if (!sql_type.HasAlias()) {
		if (StructType::IsStruct(sql_type)) {
			return PushStructCollation(context, source, sql_type, type, *this);
		}
		if (sql_type.id() == LogicalTypeId::LIST) {
			return PushNestedCollation(context, source, ListType::GetChildType(sql_type), type, *this);
		}
		if (sql_type.id() == LogicalTypeId::ARRAY) {
			return PushNestedCollation(context, source, ArrayType::GetChildType(sql_type), type, *this);
		}
	}
	for (auto &collation : collations) {
		auto functions = collation.get_collation_functions(context, sql_type, type);
		if (functions.empty()) {
			continue;
		}
		// successfully retrieved the collation functions - apply them to the source expression
		for (auto &function_name : functions) {
			source = ApplyCollationFunction(context, function_name, std::move(source));
		}
		return true;
	}
	return false;
}

} // namespace duckdb

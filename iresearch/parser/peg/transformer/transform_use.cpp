#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

// UseStatement <- 'USE' UseTarget
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformUseStatement(PEGTransformer &transformer,
                                                                      const QualifiedName &use_target) {
	std::string value_str;
	if (IsInvalidSchema(use_target.Schema())) {
		value_str = SQLIdentifier::ToString(use_target.Name());
	} else {
		value_str = absl::StrCat(SQLIdentifier::ToString(use_target.Schema()), ".",
		                         SQLIdentifier::ToString(use_target.Name()));
	}

	auto value_expr = ConstantExpression::String(std::move(value_str));
	return std::make_unique<SetVariableStatement>("schema", std::move(value_expr), SetScope::AUTOMATIC);
}

// UseTarget <- UseTargetCatalogSchema / SchemaName / CatalogName
QualifiedName PEGTransformerFactory::TransformSchemaNameAsUseTarget(PEGTransformer &transformer,
                                                                    const Identifier &schema_name) {
	QualifiedName result;
	result = QualifiedName(schema_name);
	return result;
}

QualifiedName PEGTransformerFactory::TransformCatalogNameAsUseTarget(PEGTransformer &transformer,
                                                                     const Identifier &catalog_name) {
	QualifiedName result;
	result = QualifiedName(catalog_name);
	return result;
}

// UseTargetCatalogSchema <- CatalogName '.' ReservedSchemaName DotIdentifier*
QualifiedName
PEGTransformerFactory::TransformUseTargetCatalogSchema(PEGTransformer &transformer, const Identifier &catalog_name,
                                                       const Identifier &reserved_schema_name,
                                                       const std::optional<std::vector<Identifier>> &dot_identifier) {
	if (dot_identifier && !dot_identifier->empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Expected \"USE database\" or \"USE database.schema\""));
	}
	QualifiedName result({catalog_name}, reserved_schema_name);
	return result;
}

Identifier PEGTransformerFactory::TransformDotIdentifier(PEGTransformer &transformer, const Identifier &identifier) {
	return identifier;
}
} // namespace duckdb

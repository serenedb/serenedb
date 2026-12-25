#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"

namespace duckdb {

std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreateTypeStmt(PEGTransformer &transformer,
                                                                           const std::optional<bool> &if_not_exists,
                                                                           const QualifiedName &qualified_name,
                                                                           std::unique_ptr<CreateTypeInfo> create_type) {
	auto result = std::make_unique<CreateStatement>();
	create_type->SetQualifiedName(qualified_name);
	create_type->on_conflict =
	    if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	result->info = std::move(create_type);
	return result;
}

std::unique_ptr<CreateTypeInfo> PEGTransformerFactory::TransformCreateTypeFromType(PEGTransformer &transformer,
                                                                              const LogicalType &type) {
	auto result = std::make_unique<CreateTypeInfo>();
	result->type = type;
	return result;
}

std::unique_ptr<CreateTypeInfo>
PEGTransformerFactory::TransformCreateTypeComposite(PEGTransformer &transformer,
                                                    child_list_t<std::unique_ptr<ParsedExpression>> col_id_type_list) {
	auto result = std::make_unique<CreateTypeInfo>();
	identifier_set_t seen;
	for (auto &col : col_id_type_list) {
		if (!seen.insert(col.first).second) {
			throw ParserException("column \"%s\" specified more than once", col.first.GetIdentifierName());
		}
	}
	result->type = TransformType(transformer, NestedType(Identifier("STRUCT"), std::move(col_id_type_list)));
	return result;
}

std::unique_ptr<CreateTypeInfo>
PEGTransformerFactory::TransformEnumSelectType(PEGTransformer &transformer,
                                               std::unique_ptr<SelectStatement> select_statement_internal) {
	auto result = std::make_unique<CreateTypeInfo>();
	result->query = std::move(select_statement_internal);
	result->type = LogicalType::INVALID;
	return result;
}

std::unique_ptr<CreateTypeInfo>
PEGTransformerFactory::TransformEnumStringLiteralList(PEGTransformer &transformer,
                                                      const std::optional<std::vector<std::string>> &string_literal) {
	auto result = std::make_unique<CreateTypeInfo>();
	idx_t enum_count = string_literal ? string_literal->size() : 0;
	Vector enum_vector(LogicalType::VARCHAR, enum_count);
	auto string_data = FlatVector::Writer<string_t>(enum_vector, enum_count);
	if (string_literal) {
		for (auto &literal : *string_literal) {
			string_data.WriteValue(string_t(literal));
		}
	}
	result->type = LogicalType::ENUM(enum_vector, enum_count);
	return result;
}

} // namespace duckdb

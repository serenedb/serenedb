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
                                                    const child_list_t<LogicalType> &col_id_type_list) {
	auto result = std::make_unique<CreateTypeInfo>();
	identifier_set_t seen;
	std::vector<std::unique_ptr<ParsedExpression>> struct_children;
	for (auto &col : col_id_type_list) {
		if (!seen.insert(col.first).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("column \"", col.first.GetIdentifierName(), "\" specified more than once"));
		}
		auto &type_expr = UnboundType::GetTypeExpression(col.second);
		auto new_type_expr = type_expr->Copy();
		new_type_expr->SetAlias(col.first);
		struct_children.push_back(std::move(new_type_expr));
	}
	result->type = LogicalType::UNBOUND(std::make_unique<TypeExpression>(Identifier("STRUCT"), std::move(struct_children)));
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

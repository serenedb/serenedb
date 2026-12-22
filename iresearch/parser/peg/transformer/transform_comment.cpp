#include "iresearch/parser/parsed_data/comment_on_column_info.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::vector<std::string>
PEGTransformerFactory::TransformCommentStringLiteralIdentifier(PEGTransformer &transformer,
                                                               const Identifier &string_literal_identifier) {
	return {string_literal_identifier.GetIdentifierName()};
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCommentStatement(PEGTransformer &transformer,
                                                                          const CatalogType &comment_on_type,
                                                                          const std::vector<std::string> &comment_target,
                                                                          const Value &comment_value) {
	auto result = std::make_unique<AlterStatement>();
	std::unique_ptr<AlterInfo> info;

	Identifier column_name;
	if (comment_on_type == CatalogType::INVALID) {
		// Column type returned
		column_name = Identifier(comment_target.back());
		if (comment_target.size() == 1) {
			throw ParserException("Invalid column reference: %s", SQLIdentifier::ToString(column_name));
		}
		auto qualified_name =
		    StringToQualifiedName(std::span<const std::string>(comment_target).first(comment_target.size() - 1));
		info = std::make_unique<SetColumnCommentInfo>(qualified_name.Catalog(), qualified_name.Schema(), qualified_name.Name(),
		                                       column_name, comment_value, OnEntryNotFound::THROW_EXCEPTION);
	} else if (comment_on_type == CatalogType::DATABASE_ENTRY || comment_on_type == CatalogType::ROLE_ENTRY) {
		if (comment_target.size() != 1) {
			throw ParserException("syntax error at or near \".\"");
		}
		info = std::make_unique<SetCommentInfo>(comment_on_type, Identifier(), Identifier(), Identifier(comment_target[0]),
		                                 comment_value, OnEntryNotFound::THROW_EXCEPTION);
	} else if (comment_on_type == CatalogType::SCHEMA_ENTRY) {
		throw NotImplementedException("Adding comments to schemas is not implemented");
	} else {
		auto qualified_name = StringToQualifiedName(comment_target);
		info = std::make_unique<SetCommentInfo>(comment_on_type, qualified_name.Catalog(), qualified_name.Schema(),
		                                 qualified_name.Name(), comment_value, OnEntryNotFound::THROW_EXCEPTION);
	}
	if (!info) {
		throw NotImplementedException("Cannot comment on this type");
	}
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCommentDomainStatement(PEGTransformer &transformer,
                                                       const std::vector<std::string> &comment_target,
                                                       const Value &comment_value) {
	auto qualified_name = StringToQualifiedName(comment_target);
	auto info = std::make_unique<SetCommentInfo>(CatalogType::TYPE_ENTRY, qualified_name.Catalog(),
	                                             qualified_name.Schema(), qualified_name.Name(), comment_value,
	                                             OnEntryNotFound::THROW_EXCEPTION);
	info->is_domain = true;
	auto result = std::make_unique<AlterStatement>();
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCommentRoutineStatement(PEGTransformer &transformer,
                                                                                 ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto &signature = list_pr.Child<ListParseResult>(3);
	auto name = transformer.Transform<QualifiedName>(signature.GetChild(0));
	auto info =
	    std::make_unique<SetCommentInfo>(CatalogType::MACRO_ENTRY, name.Catalog(), name.Schema(), name.Name(),
	                              transformer.Transform<Value>(list_pr.GetChild(5)), OnEntryNotFound::THROW_EXCEPTION);
	TransformRoutineKind(list_pr.GetChild(2), info->include_functions, info->include_procedures);
	info->has_func_args =
	    TransformFunctionArgumentTypes(transformer, signature.Child<OptionalParseResult>(1), info->func_parameters);
	auto result = std::make_unique<AlterStatement>();
	result->info = std::move(info);
	return std::move(result);
}

CatalogType PEGTransformerFactory::TransformCommentTable(PEGTransformer &transformer) {
	return CatalogType::TABLE_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentSequence(PEGTransformer &transformer) {
	return CatalogType::SEQUENCE_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentMacroTable(PEGTransformer &transformer) {
	return CatalogType::TABLE_MACRO_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentMacro(PEGTransformer &transformer) {
	return CatalogType::MACRO_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentView(PEGTransformer &transformer) {
	return CatalogType::VIEW_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentDatabase(PEGTransformer &transformer) {
	return CatalogType::DATABASE_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentIndex(PEGTransformer &transformer) {
	return CatalogType::INDEX_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentSchema(PEGTransformer &transformer) {
	return CatalogType::SCHEMA_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentType(PEGTransformer &transformer) {
	return CatalogType::TYPE_ENTRY;
}

CatalogType PEGTransformerFactory::TransformCommentColumn(PEGTransformer &transformer) {
	return CatalogType::INVALID;
}

CatalogType PEGTransformerFactory::TransformCommentRole(PEGTransformer &transformer) {
	return CatalogType::ROLE_ENTRY;
}

Value PEGTransformerFactory::TransformStringLiteralValue(PEGTransformer &transformer, const std::string &string_literal) {
	return Value(string_literal);
}

} // namespace duckdb

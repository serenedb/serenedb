#include "iresearch/parser/parsed_data/alter_tablespace_info.hpp"
#include "iresearch/parser/parsed_data/create_tablespace_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateTablespaceStatement(PEGTransformer &transformer,
                                                                                   ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<CreateTablespaceInfo>();
	info->SetName(transformer.Transform<Identifier>(list_pr.GetChild(2)));
	auto &owner = list_pr.Child<OptionalParseResult>(3);
	if (owner.HasResult()) {
		info->owner = TransformOwnerRoleSpec(transformer, owner.GetResult().Cast<ListParseResult>().GetChild(1));
	}
	info->location = transformer.Transform<std::string>(list_pr.GetChild(5));
	auto result = std::make_unique<CreateStatement>();
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropTablespaceStatement(PEGTransformer &transformer,
                                                                                 ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::TABLESPACE_ENTRY;
	info->if_not_found = list_pr.Child<OptionalParseResult>(2).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                       : OnEntryNotFound::THROW_EXCEPTION;
	return MakeDropStatement(std::move(info), {QualifiedName(transformer.Transform<Identifier>(list_pr.GetChild(3)))});
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAlterTablespaceStatement(PEGTransformer &transformer,
                                                                                  ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	AlterEntryData data(
	    QualifiedName(Identifier(), Identifier(), transformer.Transform<Identifier>(list_pr.GetChild(2))),
	    OnEntryNotFound::THROW_EXCEPTION);
	auto result = std::make_unique<AlterStatement>();
	result->info =
	    std::make_unique<AlterTablespaceInfo>(std::move(data), transformer.Transform<Identifier>(list_pr.GetChild(5)));
	return std::move(result);
}

Identifier PEGTransformerFactory::TransformTablespaceClause(PEGTransformer &transformer, const Identifier &col_id) {
	return col_id;
}

Identifier PEGTransformerFactory::TransformDatabaseTablespace(PEGTransformer &transformer, ParseResult &parse_result) {
	return transformer.Transform<Identifier>(parse_result.Cast<ListParseResult>().GetChild(3));
}

} // namespace duckdb

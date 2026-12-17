#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/parsed_data/create_foreign_server_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

// ServerOptions <- 'OPTIONS' Parens(List(ServerOption)) — the optional child at `child_idx`.
static void TransformServerOptionsInto(PEGTransformer &transformer, ListParseResult &list_pr, idx_t child_idx,
                                       case_insensitive_map_t<std::string> &options) {
	auto &options_opt = list_pr.Child<OptionalParseResult>(child_idx);
	if (!options_opt.HasResult()) {
		return;
	}
	auto &options_list = options_opt.GetResult().Cast<ListParseResult>();
	auto &list_inside = PEGTransformerFactory::ExtractResultFromParens(options_list.Child<ListParseResult>(1));
	auto elements = PEGTransformerFactory::ExtractParseResultsFromList(list_inside);
	for (auto &elem_ref : elements) {
		auto &elem_pr = elem_ref.get().Cast<ListParseResult>();
		// ServerOption <- ColLabel StringLiteral. Pass raw children to
		// Transform<string> so it dispatches on each node's actual type
		// (ColLabel resolves a keyword/identifier; StringLiteral a literal).
		auto opt_name = absl::AsciiStrToLower(transformer.Transform<std::string>(elem_pr.GetChild(0)));
		auto opt_value = transformer.Transform<std::string>(elem_pr.GetChild(1));
		auto [_, inserted] = options.emplace(opt_name, std::move(opt_value));
		if (!inserted) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("conflicting or redundant options: \"", opt_name, "\" specified more than once"));
		}
	}
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateServerStatement(PEGTransformer &transformer,
                                                                               ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	// Children:
	//   0: 'CREATE'
	//   1: 'SERVER'
	//   2: IfNotExists?
	//   3: ColId (server name -- a bare identifier, PG-style)
	//   4: 'FOREIGN'
	//   5: 'DATA'?
	//   6: 'WRAPPER'
	//   7: Identifier (fdw name)
	//   8: ServerOptions?
	auto info = std::make_unique<CreateForeignServerInfo>();
	info->SetName(Identifier(transformer.Transform<std::string>(list_pr.GetChild(3))));
	// The fdw name is a plain Identifier leaf (not a choice/list rule).
	info->fdw_name = list_pr.Child<IdentifierParseResult>(7).identifier;
	info->on_conflict = list_pr.Child<OptionalParseResult>(2).HasResult() ? OnCreateConflict::IGNORE_ON_CONFLICT
	                                                                      : OnCreateConflict::ERROR_ON_CONFLICT;
	TransformServerOptionsInto(transformer, list_pr, 8, info->options);
	auto result = std::make_unique<CreateStatement>();
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropServerStatement(PEGTransformer &transformer,
                                                                             ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::FOREIGN_SERVER_ENTRY;
	info->if_not_found = list_pr.Child<OptionalParseResult>(2).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                       : OnEntryNotFound::THROW_EXCEPTION;
	transformer.TransformOptional<bool>(list_pr, 4, info->cascade);
	std::vector<QualifiedName> names;
	for (auto &name : ExtractParseResultsFromList(list_pr.GetChild(3))) {
		names.emplace_back(Identifier(), Identifier(), Identifier(transformer.Transform<std::string>(name.get())));
	}
	return MakeDropStatement(std::move(info), std::move(names));
}

} // namespace duckdb

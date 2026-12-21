#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/parsed_data/create_tokenizer_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreateTSDictionaryStatement(PEGTransformer &transformer,
                                                                                     ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<CreateTokenizerInfo>();
	info->SetQualifiedName(transformer.Transform<QualifiedName>(list_pr.Child<ListParseResult>(5)));
	info->on_conflict = list_pr.Child<OptionalParseResult>(4).HasResult() ? OnCreateConflict::IGNORE_ON_CONFLICT
	                                                                      : OnCreateConflict::ERROR_ON_CONFLICT;

	auto &expr_pr = list_pr.Child<ListParseResult>(6);
	info->parsed_definition = transformer.Transform<std::unique_ptr<ParsedExpression>>(expr_pr.GetChild(1));
	info->definition = info->parsed_definition->ToString();
	transformer.ClearParameters();

	auto &with_opt = expr_pr.Child<OptionalParseResult>(2);
	if (with_opt.HasResult()) {
		auto &definition_pr = with_opt.GetResult().Cast<ListParseResult>().Child<ListParseResult>(1);
		auto &list_inside = ExtractResultFromParens(definition_pr.GetChild(0));
		for (auto &elem_ref : ExtractParseResultsFromList(list_inside)) {
			auto &elem_pr = elem_ref.get().Cast<ListParseResult>();
			auto opt_name = transformer.Transform<std::string>(elem_pr.GetChild(0));
			auto &arg_opt = elem_pr.Child<OptionalParseResult>(1);
			std::unique_ptr<ParsedExpression> value_expr;
			if (arg_opt.HasResult()) {
				auto &arg_list = arg_opt.GetResult().Cast<ListParseResult>();
				value_expr = transformer.Transform<std::unique_ptr<ParsedExpression>>(arg_list.GetChild(1));
			} else {
				value_expr = ConstantExpression::Boolean(true);
			}
			auto [_, inserted] = info->parsed_options.emplace(opt_name, std::move(value_expr));
			if (!inserted) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("conflicting or redundant options: \"", opt_name, "\" specified more than once"));
			}
		}
	}
	auto result = std::make_unique<CreateStatement>();
	result->info = std::move(info);
	return std::move(result);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropTSDictionaryStatement(PEGTransformer &transformer,
                                                                                   ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::TOKENIZER_ENTRY;
	info->if_not_found = list_pr.Child<OptionalParseResult>(4).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                       : OnEntryNotFound::THROW_EXCEPTION;
	transformer.TransformOptional<bool>(list_pr, 6, info->cascade);
	std::vector<QualifiedName> names;
	for (auto &name : ExtractParseResultsFromList(list_pr.GetChild(5))) {
		names.push_back(transformer.Transform<QualifiedName>(name.get()));
	}
	return MakeDropStatement(std::move(info), std::move(names));
}

} // namespace duckdb

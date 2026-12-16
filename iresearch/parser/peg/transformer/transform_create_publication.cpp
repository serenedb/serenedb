#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

// CreatePublicationStatement <- 'CREATE' 'PUBLICATION' Identifier PublicationFor?
// PublicationFor           <- 'FOR' (PublicationForAllTables / PublicationForTable)
// PublicationForAllTables  <- 'ALL' 'TABLES'
// PublicationForTable      <- 'TABLE' List(BaseTableName)
//
// Transforms to:  PRAGMA create_publication('pub_name')
//                 PRAGMA create_publication('pub_name', for_all_tables := true)
//                 PRAGMA create_publication('pub_name', tables := '[schema.]t1,[schema.]t2,...')
//
// The pragma handler itself is not yet implemented (catalog work is out of scope here).
// Parsing must succeed so that higher-level code can detect the statement type.
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreatePublicationStatement(PEGTransformer &transformer,
                                                                                    ParseResult &parse_result) {
	// Layout of the list children (literals are counted as positions):
	//  0: 'CREATE'
	//  1: 'PUBLICATION'
	//  2: Identifier  (publication name)
	//  3: PublicationFor?
	auto &list_pr = parse_result.Cast<ListParseResult>();

	auto &pub_name = list_pr.Child<IdentifierParseResult>(2).identifier;

	auto result = std::make_unique<PragmaStatement>();
	result->info->name = "create_publication";
	result->info->parameters.push_back(ConstantExpression::String(pub_name.GetIdentifierName()));

	auto &for_opt = list_pr.Child<OptionalParseResult>(3);
	if (for_opt.HasResult()) {
		// PublicationFor <- 'FOR' (PublicationForAllTables / PublicationForTable)
		auto &for_list = for_opt.GetResult().Cast<ListParseResult>();
		auto &for_choice = for_list.Child<ListParseResult>(1).Child<ChoiceParseResult>(0).GetResult();

		if (for_choice.Name() == "PublicationForAllTables") {
			// FOR ALL TABLES
			result->info->named_parameters["for_all_tables"] = ConstantExpression::Boolean(true);
		} else {
			// FOR TABLE t1, t2, ...
			// PublicationForTable <- 'TABLE' List(BaseTableName)
			// List children:
			//  0: 'TABLE'
			//  1: the List(...) inline expansion — a ListParseResult of BaseTableName results
			auto table_results =
			    ExtractParseResultsFromList(for_choice.Cast<ListParseResult>().Child<ListParseResult>(1));
			auto tables_value =
			    absl::StrJoin(table_results, ",", [&](std::string *out, const std::reference_wrapper<ParseResult> &table_result) {
				    auto base_ref = transformer.Transform<std::unique_ptr<BaseTableRef>>(table_result.get());
				    auto &qualified_name = base_ref->GetQualifiedName();
				    const auto &schema = qualified_name.Schema().GetIdentifierName();
				    absl::StrAppend(out, schema, schema.empty() ? "" : ".", qualified_name.Name().GetIdentifierName());
			    });
			result->info->named_parameters["tables"] = ConstantExpression::String(std::move(tables_value));
		}
	}

	return std::move(result);
}

} // namespace duckdb

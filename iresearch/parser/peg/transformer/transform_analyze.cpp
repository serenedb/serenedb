#include "iresearch/parser/peg/ast/analyze_target.hpp"
#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"

namespace duckdb {
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAnalyzeStatement(PEGTransformer &transformer,
                                                                          const Identifier &analyze_keyword,
                                                                          const std::optional<bool> &analyze_verbose,
                                                                          std::optional<AnalyzeTarget> analyze_target) {
	VacuumOptions vacuum_options;
	vacuum_options.analyze = true;
	auto result = std::make_unique<VacuumStatement>(vacuum_options);
	if (analyze_verbose) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("ANALYZE VERBOSE is not implemented yet"));
	}
	if (analyze_target && analyze_target->ref) {
		result->info->columns = analyze_target->columns;
		result->info->ref = std::move(analyze_target->ref);
		result->info->has_table = true;
	}
	return std::move(result);
}

AnalyzeTarget PEGTransformerFactory::TransformAnalyzeTarget(PEGTransformer &transformer,
                                                            std::unique_ptr<BaseTableRef> base_table_name,
                                                            const std::optional<std::vector<std::string>> &name_list) {
	AnalyzeTarget result;
	result.ref = std::move(base_table_name);
	if (name_list) {
		result.columns = StringsToIdentifiers(*name_list);
	}
	return result;
}

bool PEGTransformerFactory::TransformAnalyzeVerbose(PEGTransformer &transformer) {
	return true;
}
} // namespace duckdb

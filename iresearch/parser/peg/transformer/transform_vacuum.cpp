#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"
#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

#include <absl/strings/match.h>

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformVacuumStatement(PEGTransformer &transformer,
                                                                         const std::optional<VacuumOptions> &vacuum_options,
                                                                         std::optional<AnalyzeTarget> analyze_target) {
	VacuumOptions options;
	if (vacuum_options) {
		options = *vacuum_options;
	}
	if (!options.serenedb_pragma_option.empty()) {
		auto pragma = std::make_unique<PragmaStatement>();
		pragma->info->name = "sdb_vacuum";
		pragma->info->parameters.push_back(ConstantExpression::String(options.serenedb_pragma_option));
		if (analyze_target && analyze_target->ref) {
			auto &base_ref = analyze_target->ref->Cast<BaseTableRef>();
			auto &qualified_name = base_ref.GetQualifiedName();
			pragma->info->parameters.push_back(ConstantExpression::String(qualified_name.Name().GetIdentifierName()));
			pragma->info->parameters.push_back(ConstantExpression::String(qualified_name.Schema().GetIdentifierName()));
			pragma->info->parameters.push_back(
			    ConstantExpression::String(qualified_name.Catalog().GetIdentifierName()));
		}
		return std::move(pragma);
	}
	auto result = std::make_unique<VacuumStatement>(options);
	if (analyze_target && analyze_target->ref) {
		result->info->columns = analyze_target->columns;
		result->info->ref = std::move(analyze_target->ref);
		result->info->has_table = true;
	}
	return std::move(result);
}

VacuumOptions PEGTransformerFactory::TransformVacuumLegacyOptions(PEGTransformer &transformer,
                                                                  const std::optional<std::string> &opt_full,
                                                                  const std::optional<std::string> &opt_freeze,
                                                                  const std::optional<std::string> &opt_verbose,
                                                                  const std::optional<std::string> &opt_analyze) {
	VacuumOptions options;
	options.vacuum = true;
	options.analyze = opt_analyze.has_value();
	if (opt_full) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("FULL is not yet implemented"));
	}
	if (opt_freeze) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("FREEZE is not yet implemented"));
	}
	if (opt_verbose) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("VERBOSE is not yet implemented"));
	}
	return options;
}

VacuumOptions PEGTransformerFactory::TransformVacuumParensOptions(PEGTransformer &transformer,
                                                                  const std::vector<std::string> &vacuum_option) {
	static constexpr const char *kSerenedbOptions[] = {
	    "compact_database", "compact_schema", "compact_table", "compact_index", "compact_all", "flush_database",
	    "flush_schema",     "flush_table",    "flush_index",   "flush_all",     "pack_table",
	};
	VacuumOptions options;
	options.vacuum = true;
	bool any_standard_option = false;
	for (auto &option : vacuum_option) {
		if (absl::EqualsIgnoreCase(option, "disable_page_skipping")) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Disable Page Skipping vacuum option"));
		}
		if (absl::EqualsIgnoreCase(option, "freeze")) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("FREEZE is not yet implemented"));
		}
		if (absl::EqualsIgnoreCase(option, "full")) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("FULL is not yet implemented"));
		}
		if (absl::EqualsIgnoreCase(option, "verbose")) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("VERBOSE is not yet implemented"));
		}
		if (absl::EqualsIgnoreCase(option, "analyze")) {
			options.analyze = true;
			any_standard_option = true;
			continue;
		}
		const char *matched = nullptr;
		for (const auto *candidate : kSerenedbOptions) {
			if (absl::EqualsIgnoreCase(option, candidate)) {
				matched = candidate;
				break;
			}
		}
		if (!matched) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("unrecognized VACUUM option \"", option, "\""));
		}
		if (!options.serenedb_pragma_option.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("VACUUM accepts at most one SereneDB option (got both '",
			                        options.serenedb_pragma_option, "' and '", matched, "')"));
		}
		options.serenedb_pragma_option = matched;
	}
	if (!options.serenedb_pragma_option.empty() && any_standard_option) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("VACUUM SereneDB option '", options.serenedb_pragma_option,
		                        "' cannot be combined with standard VACUUM options"));
	}
	return options;
}

std::vector<std::string> PEGTransformerFactory::TransformNameList(PEGTransformer &transformer, const std::vector<Identifier> &col_id) {
	return IdentifiersToStrings(col_id);
}

std::string PEGTransformerFactory::TransformOptAnalyze(PEGTransformer &transformer, const Identifier &analyze_keyword) {
	return "analyze";
}

std::string PEGTransformerFactory::TransformOptFull(PEGTransformer &transformer) {
	return "full";
}

std::string PEGTransformerFactory::TransformOptFreeze(PEGTransformer &transformer) {
	return "freeze";
}

std::string PEGTransformerFactory::TransformOptVerbose(PEGTransformer &transformer) {
	return "verbose";
}

} // namespace duckdb

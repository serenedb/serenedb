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
		throw NotImplementedException("FULL is not yet implemented");
	}
	if (opt_freeze) {
		throw NotImplementedException("FREEZE is not yet implemented");
	}
	if (opt_verbose) {
		throw NotImplementedException("VERBOSE is not yet implemented");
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
			throw NotImplementedException("Disable Page Skipping vacuum option");
		}
		if (absl::EqualsIgnoreCase(option, "freeze")) {
			throw NotImplementedException("FREEZE is not yet implemented");
		}
		if (absl::EqualsIgnoreCase(option, "full")) {
			throw NotImplementedException("FULL is not yet implemented");
		}
		if (absl::EqualsIgnoreCase(option, "verbose")) {
			throw NotImplementedException("VERBOSE is not yet implemented");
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
			throw ParserException("unrecognized VACUUM option \"%s\"", option);
		}
		if (!options.serenedb_pragma_option.empty()) {
			throw ParserException("VACUUM accepts at most one SereneDB option (got both '%s' and '%s')",
			                      options.serenedb_pragma_option, matched);
		}
		options.serenedb_pragma_option = matched;
	}
	if (!options.serenedb_pragma_option.empty() && any_standard_option) {
		throw ParserException("VACUUM SereneDB option '%s' cannot be combined with standard VACUUM options",
		                      options.serenedb_pragma_option);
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

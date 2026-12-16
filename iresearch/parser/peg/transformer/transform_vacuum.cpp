#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"

#include <absl/strings/match.h>

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformVacuumStatement(PEGTransformer &transformer,
                                                                         const std::optional<VacuumOptions> &vacuum_options,
                                                                         std::optional<AnalyzeTarget> analyze_target) {
	VacuumOptions options;
	if (vacuum_options) {
		options = *vacuum_options;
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
	struct SerenedbOption {
		const char *name;
		VacuumMaintenance maintenance;
		VacuumScope scope;
	};
	static constexpr SerenedbOption kSerenedbOptions[] = {
	    {"compact_database", VacuumMaintenance::COMPACT, VacuumScope::DATABASE},
	    {"compact_schema", VacuumMaintenance::COMPACT, VacuumScope::SCHEMA},
	    {"compact_table", VacuumMaintenance::COMPACT, VacuumScope::TABLE},
	    {"compact_index", VacuumMaintenance::COMPACT, VacuumScope::INDEX},
	    {"compact_all", VacuumMaintenance::COMPACT, VacuumScope::ALL},
	    {"flush_database", VacuumMaintenance::FLUSH, VacuumScope::DATABASE},
	    {"flush_schema", VacuumMaintenance::FLUSH, VacuumScope::SCHEMA},
	    {"flush_table", VacuumMaintenance::FLUSH, VacuumScope::TABLE},
	    {"flush_index", VacuumMaintenance::FLUSH, VacuumScope::INDEX},
	    {"flush_all", VacuumMaintenance::FLUSH, VacuumScope::ALL},
	    {"pack_table", VacuumMaintenance::PACK, VacuumScope::TABLE},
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
		const SerenedbOption *matched = nullptr;
		for (const auto &candidate : kSerenedbOptions) {
			if (absl::EqualsIgnoreCase(option, candidate.name)) {
				matched = &candidate;
				break;
			}
		}
		if (!matched) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("unrecognized VACUUM option \"", option, "\""));
		}
		if (options.maintenance != VacuumMaintenance::NONE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("VACUUM accepts at most one SereneDB option (got both '",
			                        VacuumMaintenanceOption(options.maintenance, options.scope), "' and '",
			                        matched->name, "')"));
		}
		options.maintenance = matched->maintenance;
		options.scope = matched->scope;
	}
	if (options.maintenance != VacuumMaintenance::NONE && any_standard_option) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("VACUUM SereneDB option '", VacuumMaintenanceOption(options.maintenance, options.scope),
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

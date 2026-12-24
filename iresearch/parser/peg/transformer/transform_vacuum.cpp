////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include "iresearch/parser/parsed_data/vacuum_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/checkpoint_statement.hpp"
#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

struct MaintenanceOption {
  std::string_view name;
  VacuumMaintenance maintenance;
  VacuumScope scope;
};

constexpr MaintenanceOption kMaintenanceOptions[] = {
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

constexpr std::string_view kUnsupported[] = {"full", "freeze", "verbose",
                                             "disable_page_skipping"};

void RefuseUnsupported(std::string_view option) {
  if (absl::c_any_of(kUnsupported, [&](std::string_view name) {
        return absl::EqualsIgnoreCase(name, option);
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(absl::AsciiStrToUpper(option), " is not yet implemented"));
  }
}

std::unique_ptr<SQLStatement> Vacuum(const VacuumOptions& options,
                                     std::optional<AnalyzeTarget> target) {
  VacuumInfo info{.options = options};
  if (target) {
    info.target = std::move(target->table);
    info.columns = std::move(target->columns);
  }
  return std::make_unique<VacuumStatement>(std::move(info));
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformVacuumStatement(
  PEGTransformer& transformer, const std::optional<VacuumOptions>& options,
  std::optional<AnalyzeTarget> target) {
  return Vacuum(options.value_or(VacuumOptions{.vacuum = true}),
                std::move(target));
}

VacuumOptions PEGTransformerFactory::TransformVacuumLegacyOptions(
  PEGTransformer& transformer, const std::optional<std::string>& full,
  const std::optional<std::string>& freeze,
  const std::optional<std::string>& verbose,
  const std::optional<std::string>& analyze) {
  for (const auto* option : {&full, &freeze, &verbose}) {
    if (*option) {
      RefuseUnsupported(**option);
    }
  }
  return {.vacuum = true, .analyze = !!analyze};
}

VacuumOptions PEGTransformerFactory::TransformVacuumParensOptions(
  PEGTransformer& transformer, const std::vector<std::string>& names) {
  VacuumOptions options{.vacuum = true};
  for (const auto& name : names) {
    RefuseUnsupported(name);
    if (absl::EqualsIgnoreCase(name, "analyze")) {
      options.analyze = true;
      continue;
    }
    const auto* option =
      absl::c_find_if(kMaintenanceOptions, [&](const auto& candidate) {
        return absl::EqualsIgnoreCase(candidate.name, name);
      });
    if (option == std::end(kMaintenanceOptions)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("unrecognized VACUUM option \"", name, "\""));
    }
    if (options.maintenance != VacuumMaintenance::NONE) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("VACUUM accepts at most one SereneDB option (got both '",
                VacuumMaintenanceOption(options.maintenance, options.scope),
                "' and '", option->name, "')"));
    }
    options.maintenance = option->maintenance;
    options.scope = option->scope;
  }
  if (options.maintenance != VacuumMaintenance::NONE && options.analyze) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("VACUUM SereneDB option '",
              VacuumMaintenanceOption(options.maintenance, options.scope),
              "' cannot be combined with standard VACUUM options"));
  }
  return options;
}

std::string PEGTransformerFactory::TransformOptAnalyze(
  PEGTransformer& transformer, const Identifier& keyword) {
  return "analyze";
}

std::string PEGTransformerFactory::TransformOptFull(
  PEGTransformer& transformer) {
  return "full";
}

std::string PEGTransformerFactory::TransformOptFreeze(
  PEGTransformer& transformer) {
  return "freeze";
}

std::string PEGTransformerFactory::TransformOptVerbose(
  PEGTransformer& transformer) {
  return "verbose";
}

std::vector<std::string> PEGTransformerFactory::TransformNameList(
  PEGTransformer& transformer, const std::vector<Identifier>& names) {
  return IdentifiersToStrings(names);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformAnalyzeStatement(
  PEGTransformer& transformer, const Identifier& keyword,
  const std::optional<bool>& verbose, std::optional<AnalyzeTarget> target) {
  if (verbose) {
    RefuseUnsupported("verbose");
  }
  return Vacuum({.analyze = true}, std::move(target));
}

bool PEGTransformerFactory::TransformAnalyzeVerbose(
  PEGTransformer& transformer) {
  return true;
}

AnalyzeTarget PEGTransformerFactory::TransformAnalyzeTarget(
  PEGTransformer& transformer, std::unique_ptr<BaseTableRef> table,
  const std::optional<std::vector<std::string>>& columns) {
  AnalyzeTarget target{.table = table->GetQualifiedName()};
  if (columns) {
    target.columns = StringsToIdentifiers(*columns);
  }
  return target;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCheckpointStatement(
  PEGTransformer& transformer, const std::optional<bool>& force,
  const std::optional<Identifier>& database) {
  return std::make_unique<CheckpointStatement>(
    database.value_or(Identifier{}));
}

bool PEGTransformerFactory::TransformCheckpointForce(
  PEGTransformer& transformer) {
  return true;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformReindexStatement(
  PEGTransformer& transformer, std::string_view kind,
  const std::optional<std::string>& concurrently,
  std::unique_ptr<BaseTableRef> relation) {
  return std::make_unique<ReindexStatement>(
    relation->GetQualifiedName(), !!concurrently,
    absl::EqualsIgnoreCase(kind, "TABLE"));
}

}  // namespace duckdb

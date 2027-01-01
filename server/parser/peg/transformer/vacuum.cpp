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

#include "server/parser/statement/vacuum.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <fast_float/fast_float.h>

#include <cmath>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/info/vacuum.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/statement/checkpoint.hpp"
#include "server/parser/statement/reindex.hpp"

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

enum class OptionKind : uint8_t {
  Switch,
  SwitchOrAuto,
  Workers,
  Size,
  Unsupported,
};

struct PostgresOption {
  std::string_view name;
  OptionKind kind;
  bool analyze = false;
};

constexpr PostgresOption kPostgresOptions[] = {
  {"buffer_usage_limit", OptionKind::Size, true},
  {"disable_page_skipping", OptionKind::Switch},
  {"freeze", OptionKind::Switch},
  {"full", OptionKind::Unsupported},
  {"index_cleanup", OptionKind::SwitchOrAuto},
  {"only_database_stats", OptionKind::Switch},
  {"parallel", OptionKind::Workers},
  {"process_main", OptionKind::Switch},
  {"process_toast", OptionKind::Switch},
  {"skip_database_stats", OptionKind::Switch},
  {"skip_locked", OptionKind::Switch, true},
  {"truncate", OptionKind::Switch},
  {"verbose", OptionKind::Switch, true},
};

constexpr int64_t kSmallestRing = 128;
constexpr int64_t kLargestRing = 16 * 1024 * 1024;

[[noreturn]] void ThrowUnsupported(std::string_view option) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(absl::AsciiStrToUpper(option), " is not yet implemented"));
}

[[noreturn]] void ThrowUnrecognized(std::string_view command,
                                    std::string_view option) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG("unrecognized ", command, " option \"", option, "\""));
}

bool IsWorkerCount(const GenericCopyOption& option) {
  if (option.children.empty() || !option.children[0].type().IsIntegral()) {
    return false;
  }
  const auto workers = option.children[0].GetValue<hugeint_t>();
  return 0 <= workers && workers <= 1024;
}

bool IsRingSize(const GenericCopyOption& option) {
  static constexpr std::pair<std::string_view, double> kKilobytes[] = {
    {"", 1},      {"B", 1.0 / 1024},   {"kB", 1},
    {"MB", 1024}, {"GB", 1024 * 1024}, {"TB", 1024.0 * 1024 * 1024},
  };
  if (option.children.empty()) {
    return false;
  }
  const auto text = option.children[0].ToString();
  const auto trimmed = absl::StripAsciiWhitespace(text);
  double number = 0;
  const auto [end, error] = fast_float::from_chars(
    trimmed.data(), trimmed.data() + trimmed.size(), number);
  const auto unit = absl::StripLeadingAsciiWhitespace(
    trimmed.substr(static_cast<size_t>(end - trimmed.data())));
  const auto* known = absl::c_find_if(
    kKilobytes, [&](const auto& candidate) { return candidate.first == unit; });
  if (error != std::errc{} || known == std::end(kKilobytes)) {
    return false;
  }
  const auto size = std::rint(number * known->second);
  return size == 0 || (kSmallestRing <= size && size <= kLargestRing);
}

void CheckValue(OptionKind kind, const GenericCopyOption& option) {
  const auto& name = option.name.GetIdentifierName();
  switch (kind) {
    case OptionKind::SwitchOrAuto:
      if (!option.children.empty() &&
          absl::EqualsIgnoreCase(option.children[0].ToString(), "auto")) {
        return;
      }
      [[fallthrough]];
    case OptionKind::Switch:
      std::ignore = option.IsOn();
      return;
    case OptionKind::Workers:
      if (!IsWorkerCount(option)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("parallel workers for vacuum must be between 0 and 1024"));
      }
      return;
    case OptionKind::Size:
      if (option.children.empty() && !option.expression) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG(name, " requires a parameter"));
      }
      if (!IsRingSize(option)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(absl::AsciiStrToUpper(name), " option must be 0 or between ",
                  kSmallestRing, " kB and ", kLargestRing, " kB"));
      }
      return;
    case OptionKind::Unsupported:
      if (option.IsOn()) {
        ThrowUnsupported(name);
      }
      return;
  }
}

bool TakePostgresOption(const GenericCopyOption& option, bool analyze) {
  const auto* known =
    absl::c_find_if(kPostgresOptions, [&](const PostgresOption& candidate) {
      return candidate.name == option.name.GetIdentifierName() &&
             (candidate.analyze || !analyze);
    });
  if (known == std::end(kPostgresOptions)) {
    return false;
  }
  CheckValue(known->kind, option);
  return true;
}

std::unique_ptr<SQLStatement> Vacuum(
  const VacuumOptions& options,
  std::optional<std::vector<VacuumTarget>> targets) {
  return std::make_unique<VacuumStatement>(VacuumInfo{
    .options = options,
    .targets = std::move(targets).value_or(std::vector<VacuumTarget>{}),
  });
}

}  // namespace

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformVacuumStatement(
  PEGTransformer& transformer, const std::optional<VacuumOptions>& options,
  std::optional<std::vector<VacuumTarget>> targets) {
  if (options && options->only_database_stats && targets) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ONLY_DATABASE_STATS cannot be specified with a list of tables"));
  }
  return Vacuum(options.value_or(VacuumOptions{.vacuum = true}),
                std::move(targets));
}

VacuumOptions PEGTransformerFactory::TransformVacuumLegacyOptions(
  PEGTransformer& transformer, const std::optional<std::string>& full,
  const std::optional<std::string>& freeze,
  const std::optional<std::string>& verbose,
  const std::optional<std::string>& analyze) {
  if (full) {
    ThrowUnsupported(*full);
  }
  return {.vacuum = true, .analyze = !!analyze};
}

VacuumOptions PEGTransformerFactory::TransformVacuumParensOptions(
  PEGTransformer& transformer, const std::vector<GenericCopyOption>& written) {
  VacuumOptions options{.vacuum = true};
  for (const auto& entry : written) {
    const auto& name = entry.name.GetIdentifierName();
    if (name == "analyze") {
      options.analyze = entry.IsOn();
      continue;
    }
    if (TakePostgresOption(entry, false)) {
      continue;
    }
    const auto* option = absl::c_find_if(
      kMaintenanceOptions,
      [&](const auto& candidate) { return candidate.name == name; });
    if (option == std::end(kMaintenanceOptions)) {
      ThrowUnrecognized("VACUUM", name);
    }
    if (!entry.IsOn()) {
      continue;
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
              "' cannot be combined with ANALYZE"));
  }
  const auto is_on = [&](std::string_view name) {
    return absl::c_any_of(written, [&](const GenericCopyOption& option) {
      return option.name.GetIdentifierName() == name && option.IsOn();
    });
  };
  options.only_database_stats = is_on("only_database_stats");
  if (options.only_database_stats &&
      (options.analyze || options.maintenance != VacuumMaintenance::NONE ||
       is_on("skip_database_stats") || is_on("skip_locked"))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("ONLY_DATABASE_STATS cannot be specified with "
                            "other VACUUM options"));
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
  const std::optional<std::vector<GenericCopyOption>>& options,
  std::optional<std::vector<VacuumTarget>> targets) {
  if (options) {
    for (const auto& option : *options) {
      if (!TakePostgresOption(option, true)) {
        ThrowUnrecognized("ANALYZE", option.name.GetIdentifierName());
      }
    }
  }
  return Vacuum({.analyze = true}, std::move(targets));
}

std::vector<GenericCopyOption> PEGTransformerFactory::TransformAnalyzeVerbose(
  PEGTransformer& transformer) {
  return {GenericCopyOption{"verbose", Value::BOOLEAN(true)}};
}

VacuumTarget PEGTransformerFactory::TransformAnalyzeTarget(
  PEGTransformer& transformer, std::unique_ptr<BaseTableRef> table,
  const std::optional<std::vector<std::string>>& columns) {
  VacuumTarget target{.name = table->GetQualifiedName()};
  if (columns) {
    target.columns = StringsToIdentifiers(*columns);
  }
  return target;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCheckpointStatement(
  PEGTransformer& transformer, const std::optional<bool>& force,
  const std::optional<Identifier>& database) {
  return std::make_unique<CheckpointStatement>(database.value_or(Identifier{}));
}

bool PEGTransformerFactory::TransformCheckpointForce(
  PEGTransformer& transformer) {
  return true;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformReindexStatement(
  PEGTransformer& transformer,
  const std::optional<std::vector<GenericCopyOption>>& options,
  std::unique_ptr<ReindexStatement> target) {
  for (const auto& option :
       options.value_or(std::vector<GenericCopyOption>{})) {
    const auto& name = option.name.GetIdentifierName();
    if (name == "concurrently") {
      target->concurrently |= option.IsOn();
    } else if (name == "verbose") {
      CheckValue(OptionKind::Switch, option);
    } else if (name == "tablespace") {
      ThrowUnsupported("REINDEX (TABLESPACE)");
    } else {
      ThrowUnrecognized("REINDEX", name);
    }
  }
  if (target->scope == ReindexScope::SYSTEM && target->concurrently) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cannot reindex system catalogs concurrently"));
  }
  return target;
}

std::unique_ptr<ReindexStatement>
PEGTransformerFactory::TransformReindexRelation(
  PEGTransformer& transformer, std::string_view kind,
  const std::optional<std::string>& concurrently,
  std::unique_ptr<BaseTableRef> relation) {
  return std::make_unique<ReindexStatement>(
    kind == "table" ? ReindexScope::TABLE : ReindexScope::INDEX,
    relation->GetQualifiedName(), !!concurrently);
}

std::unique_ptr<ReindexStatement> PEGTransformerFactory::TransformReindexSchema(
  PEGTransformer& transformer, const std::optional<std::string>& concurrently,
  const QualifiedName& name) {
  return std::make_unique<ReindexStatement>(
    ReindexScope::SCHEMA, QualifiedName::SchemaFromParts(name.Parts()),
    !!concurrently);
}

std::unique_ptr<ReindexStatement>
PEGTransformerFactory::TransformReindexDatabase(
  PEGTransformer& transformer, std::string_view kind,
  const std::optional<std::string>& concurrently,
  const std::optional<Identifier>& name) {
  return std::make_unique<ReindexStatement>(
    kind == "database" ? ReindexScope::DATABASE : ReindexScope::SYSTEM,
    QualifiedName{name.value_or(Identifier{})}, !!concurrently);
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformClusterStatement(
  PEGTransformer& transformer, ParseResult& parse_result) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("CLUSTER is not supported"),
                  ERR_DETAIL("A table keeps no order by an index."));
}

}  // namespace duckdb

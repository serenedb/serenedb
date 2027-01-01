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

#include "server/parser/info/create_sequence.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {
namespace {

[[noreturn]] void ThrowGivenTwice(std::string_view option) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG(option, " should be passed at most once"));
}

template<typename T>
void Take(std::string_view option, std::optional<T>& merged,
          const std::optional<T>& added) {
  if (added) {
    if (merged) {
      ThrowGivenTwice(option);
    }
    merged = added;
  }
}

void TakeBound(std::string_view option, std::optional<int64_t>& merged,
               bool& merged_none, const std::optional<int64_t>& added,
               bool added_none) {
  if ((added || added_none) && (merged || merged_none)) {
    ThrowGivenTwice(option);
  }
  merged_none |= added_none;
  Take(option, merged, added);
}

}  // namespace

void PEGTransformerFactory::Merge(SequenceOptions& merged,
                                  const SequenceOptions& added) {
  Take("As", merged.type, added.type);
  Take("Start", merged.start, added.start);
  Take("Increment", merged.increment, added.increment);
  TakeBound("Minvalue", merged.min, merged.no_min, added.min, added.no_min);
  TakeBound("Maxvalue", merged.max, merged.no_max, added.max, added.no_max);
  Take("Cache", merged.cache, added.cache);
  Take("Cycle", merged.cycle, added.cycle);
  Take("Owned by value", merged.owned_by, added.owned_by);
}

void PEGTransformerFactory::Merge(SequenceChange& merged,
                                  const SequenceChange& added) {
  Merge(merged.options, added.options);
  if (added.restart) {
    if (std::exchange(merged.restart, true)) {
      ThrowRedundantOptions();
    }
    merged.restart_with = added.restart_with;
  }
}

std::unique_ptr<CreateInfo> PEGTransformerFactory::TransformCreateSequenceStmt(
  PEGTransformer& transformer, const std::optional<bool>& if_not_exists,
  const QualifiedName& name,
  const std::optional<std::vector<SequenceOptions>>& options) {
  auto info = std::make_unique<CreateSequenceInfo>();
  info->name = name;
  if (if_not_exists) {
    info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
  }
  if (options) {
    for (const auto& option : *options) {
      Merge(info->options, option);
    }
  }
  return info;
}

SequenceOptions PEGTransformerFactory::TransformSeqCycle(
  PEGTransformer& transformer) {
  return {.cycle = true};
}

SequenceOptions PEGTransformerFactory::TransformSeqNoCycle(
  PEGTransformer& transformer) {
  return {.cycle = false};
}

SequenceOptions PEGTransformerFactory::TransformSeqIncrement(
  PEGTransformer& transformer, const bool& by,
  std::unique_ptr<ParsedExpression> value) {
  return {.increment = IntegerOf(*value)};
}

SequenceOptions PEGTransformerFactory::TransformSeqMinValue(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> value) {
  return {.min = IntegerOf(*value)};
}

SequenceOptions PEGTransformerFactory::TransformSeqMaxValue(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> value) {
  return {.max = IntegerOf(*value)};
}

SequenceOptions PEGTransformerFactory::TransformSeqNoMinValue(
  PEGTransformer& transformer) {
  return {.no_min = true};
}

SequenceOptions PEGTransformerFactory::TransformSeqNoMaxValue(
  PEGTransformer& transformer) {
  return {.no_max = true};
}

SequenceOptions PEGTransformerFactory::TransformSeqStartWith(
  PEGTransformer& transformer, const bool& with,
  std::unique_ptr<ParsedExpression> value) {
  return {.start = IntegerOf(*value)};
}

SequenceOptions PEGTransformerFactory::TransformSeqCache(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> value) {
  return {.cache = IntegerOf(*value)};
}

SequenceOptions PEGTransformerFactory::TransformSeqAsType(
  PEGTransformer& transformer, const LogicalType& type) {
  return {.type = type};
}

SequenceOptions PEGTransformerFactory::TransformSeqOwnedBy(
  PEGTransformer& transformer, const std::vector<std::string>& column) {
  return {.owned_by =
            QualifiedColumnName::FromParts(StringsToIdentifiers(column))};
}

SequenceOptions PEGTransformerFactory::TransformSeqOwnedByNone(
  PEGTransformer& transformer) {
  return {.owned_by = QualifiedColumnName{}};
}

}  // namespace duckdb

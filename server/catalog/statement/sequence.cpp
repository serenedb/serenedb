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

#include "server/catalog/statement/sequence.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/statement/table.hpp"

namespace sdb::catalog {
namespace {

struct Range {
  int64_t min = 0;
  int64_t max = 0;
  std::string_view name;
};

template<typename T>
constexpr Range RangeOf(std::string_view name) noexcept {
  return {std::numeric_limits<T>::min(), std::numeric_limits<T>::max(), name};
}

Range RangeOf(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::SMALLINT:
      return RangeOf<int16_t>("smallint");
    case duckdb::LogicalTypeId::INTEGER:
      return RangeOf<int32_t>("integer");
    case duckdb::LogicalTypeId::BIGINT:
      return RangeOf<int64_t>("bigint");
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("sequence type must be smallint, integer, or bigint"));
  }
}

[[noreturn]] void ThrowInvalid(std::string message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG(message));
}

void CheckInBounds(std::string_view what, int64_t value,
                   const SequenceDefinition& sequence) {
  if (value < sequence.min) {
    ThrowInvalid(absl::StrCat(what, " value (", value,
                              ") cannot be less than MINVALUE (", sequence.min,
                              ")"));
  }
  if (value > sequence.max) {
    ThrowInvalid(absl::StrCat(what, " value (", value,
                              ") cannot be greater than MAXVALUE (",
                              sequence.max, ")"));
  }
}

void Set(SequenceDefinition& sequence, const duckdb::SequenceOptions& options,
         bool is_new) {
  const auto before = RangeOf(sequence.type);
  sequence.type = options.type.value_or(sequence.type);
  const auto range = RangeOf(sequence.type);
  sequence.increment = options.increment.value_or(sequence.increment);
  if (sequence.increment == 0) {
    ThrowInvalid("INCREMENT must not be zero");
  }
  const bool ascending = sequence.increment > 0;
  const bool follows_max =
    !is_new && options.type && sequence.max == before.max;
  if (options.max) {
    sequence.max = *options.max;
  } else if (is_new || options.no_max || follows_max) {
    sequence.max = ascending || follows_max ? range.max : -1;
  }
  const bool follows_min =
    !is_new && options.type && sequence.min == before.min;
  if (options.min) {
    sequence.min = *options.min;
  } else if (is_new || options.no_min || follows_min) {
    sequence.min = ascending && !follows_min ? 1 : range.min;
  }
  if (sequence.max < range.min || sequence.max > range.max) {
    ThrowInvalid(absl::StrCat("MAXVALUE (", sequence.max,
                              ") is out of range for sequence data type ",
                              range.name));
  }
  if (sequence.min < range.min || sequence.min > range.max) {
    ThrowInvalid(absl::StrCat("MINVALUE (", sequence.min,
                              ") is out of range for sequence data type ",
                              range.name));
  }
  if (sequence.min >= sequence.max) {
    ThrowInvalid(absl::StrCat("MINVALUE (", sequence.min,
                              ") must be less than MAXVALUE (", sequence.max,
                              ")"));
  }
  if (is_new) {
    sequence.start = ascending ? sequence.min : sequence.max;
  }
  sequence.start = options.start.value_or(sequence.start);
  CheckInBounds("START", sequence.start, sequence);
  if (options.cache && *options.cache <= 0) {
    ThrowInvalid(
      absl::StrCat("CACHE (", *options.cache, ") must be greater than zero"));
  }
  sequence.cache = options.cache.value_or(sequence.cache);
  sequence.cycle = options.cycle.value_or(sequence.cycle);
}

bool CountAlike(const SequenceDefinition& a, const SequenceDefinition& b) {
  return a.increment == b.increment && a.min == b.min && a.max == b.max &&
         a.cycle == b.cycle;
}

}  // namespace

SequenceDefinition NewSequence(const duckdb::SequenceOptions& options) {
  SequenceDefinition sequence;
  sequence.type = duckdb::LogicalType::BIGINT;
  Set(sequence, options, true);
  return sequence;
}

void RequireIdentityType(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::SMALLINT:
    case duckdb::LogicalTypeId::INTEGER:
    case duckdb::LogicalTypeId::BIGINT:
      return;
    default:
      ThrowInvalid("identity column type must be smallint, integer, or bigint");
  }
}

void OwnSequence(Change& change, Object& sequence,
                 const duckdb::QualifiedColumnName& owned_by) {
  auto definition =
    std::make_shared<SequenceDefinition>(sequence.As<SequenceDefinition>());
  auto& header = sequence.header;
  if (definition->table != 0) {
    const auto& table = change.View().Get(definition->table);
    const auto* column =
      ColumnOf(table.As<TableDefinition>(), definition->column);
    if (column && column->identity != Column::Identity::None) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot change ownership of identity sequence"),
        ERR_DETAIL("Sequence \"", header.name, "\" is linked to table \"",
                   table.header.name, "\"."));
    }
  }
  if (owned_by.column.empty()) {
    if (definition->table != 0) {
      header.owner = change.View().Get(definition->table).header.owner;
    }
    definition->table = 0;
    definition->column = 0;
    sequence.definition = std::move(definition);
    return;
  }
  if (owned_by.table.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("invalid OWNED BY option"),
      ERR_HINT("Specify OWNED BY table.column or OWNED BY NONE."));
  }
  const auto relation =
    change.Names().GetRelation(Asked{.name = owned_by.table});
  const auto* local = std::get_if<LocalRelation>(&relation);
  if (!local || local->object->header.kind != Kind::Table) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("sequence cannot be owned by relation \"",
                            owned_by.table.name.GetIdentifierName(), "\""),
                    ERR_DETAIL("This operation is only supported for tables."));
  }
  const auto& table = *local->object;
  const auto owner = definition->table != 0
                       ? change.View().Get(definition->table).header.owner
                       : header.owner;
  if (table.header.owner != owner) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("sequence must have same owner as table it is linked to"));
  }
  if (table.header.parent != header.parent) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("sequence must be in same schema as table it is linked to"));
  }
  definition->table = table.header.oid;
  definition->column = RequireColumn(table, owned_by.column).oid;
  header.owner = 0;
  sequence.definition = std::move(definition);
}

void ChangeSequence(Change& change, Object sequence,
                    const duckdb::SequenceChange& wanted) {
  const auto& before = sequence.As<SequenceDefinition>();
  auto after = std::make_shared<SequenceDefinition>(before);
  Set(*after, wanted.options, false);
  if (wanted.restart || !CountAlike(before, *after)) {
    const auto value =
      wanted.restart
        ? CounterValue{.last = wanted.restart_with.value_or(after->start)}
        : sequence.RunningAs<Counter>().Value();
    CheckInBounds("RESTART", value.last, *after);
    after->counter = change.NewOid(IsSession(sequence.header.oid));
    sequence.running = std::make_shared<Counter>(after->counter, value, false);
  }
  sequence.definition = std::move(after);
  change.Put(std::move(sequence));
}

}  // namespace sdb::catalog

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

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/types/mapping.hpp"

using sdb::catalog::Object;
using sdb::catalog::SequenceDefinition;

namespace sdb::pg {
namespace {

constexpr SystemIndex kSequenceIndexes[] = {
  {kPgSequenceSql["seqrelid"], SystemLookup::Object},
};

struct Sequence {
  const Object& object;
  const SequenceDefinition& sequence;
};

template<auto Field>
constexpr auto kField = [](const Sequence& row) { return row.sequence.*Field; };

class PgSequence final : public SystemTableScan<kPgSequenceSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kSequences,
    .indexes = kSequenceIndexes,
  }};

  static constexpr auto kSequence = Shape<kSql, const Sequence>(
    Col<"seqrelid">([](const auto& row) { return row.object.header.oid; }),
    Col<"seqtypid">([](const auto& row) {
      return irs::pg::CatalogTypeOid(row.sequence.type);
    }),
    Col<"seqstart">(kField<&SequenceDefinition::start>),
    Col<"seqincrement">(kField<&SequenceDefinition::increment>),
    Col<"seqmax">(kField<&SequenceDefinition::max>),
    Col<"seqmin">(kField<&SequenceDefinition::min>),
    Col<"seqcache">(kField<&SequenceDefinition::cache>),
    Col<"seqcycle">(kField<&SequenceDefinition::cycle>));

  void Row(const Object& object, const SequenceDefinition& sequence) {
    Emit<kSequence>({object, sequence});
  }
};

}  // namespace

constinit const SystemTable gPgSequence = SystemTableOf<PgSequence>();

}  // namespace sdb::pg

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

#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/lookup.hpp"

using sdb::catalog::Object;
using sdb::catalog::SubscriptionDefinition;

namespace sdb::pg {
namespace {

constexpr SystemIndex kSubscriptionIndexes[] = {
  {kPgSubscriptionSql["oid"], SystemLookup::Object},
  {kPgSubscriptionSql["subname"], SystemLookup::Object},
};

char Substream(SubscriptionDefinition::Streaming streaming) {
  switch (streaming) {
    using enum SubscriptionDefinition::Streaming;
    case Off:
      return 'f';
    case On:
      return 't';
    case Parallel:
      return 'p';
  }
}

struct Subscription {
  const Object& object;
  const SubscriptionDefinition& definition;
  const catalog::ProgressValue progress;
};

template<auto Get>
constexpr auto kOfObject =
  [](const Subscription& row) { return Get(row.object); };

template<auto Field>
constexpr auto kField =
  [](const Subscription& row) -> const auto& { return row.definition.*Field; };

template<auto Field>
constexpr auto kNameOf = [](const Subscription& row) {
  return magic_enum::enum_name(row.definition.*Field);
};

class PgSubscription final : public SystemTableScan<kPgSubscriptionSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Place,
    .kinds = kSubscriptions,
    .indexes = kSubscriptionIndexes,
  }};

  static constexpr auto kSubscription = Shape<kSql, const Subscription>(
    Col<"oid">(kOfObject<kOid>),
    Col<"subdbid">([](const auto& row) { return row.object.header.parent; }),
    Col<"subskiplsn">([](const auto& row) {
      return row.progress.skip > row.progress.position ? row.progress.skip
                                                       : uint64_t{0};
    }),
    Col<"subname">(kOfObject<kName>),
    Col<"subowner">([](const auto& row, SystemScan& scan) {
      return scan.OwnerOf(row.object);
    }),
    Col<"subenabled">([](const auto& row) { return row.progress.enabled; }),
    Col<"subbinary">(kField<&SubscriptionDefinition::binary>),
    Col<"substream">(
      [](const auto& row) { return Substream(row.definition.streaming); }),
    Col<"subtwophasestate">(kAlways<'d'>),
    Col<"subdisableonerr">(kField<&SubscriptionDefinition::disable_on_error>),
    Col<"subpasswordrequired">(
      kField<&SubscriptionDefinition::password_required>),
    Col<"subrunasowner">(kField<&SubscriptionDefinition::run_as_owner>),
    Col<"subfailover">(kField<&SubscriptionDefinition::failover>),
    Col<"subconninfo">(kField<&SubscriptionDefinition::connection>),
    Col<"subslotname">([](const auto& row) {
      return NonEmpty<std::string_view>(row.definition.slot);
    }),
    Col<"subsynccommit">(kNameOf<&SubscriptionDefinition::synchronous_commit>),
    Col<"subpublications">(kField<&SubscriptionDefinition::publications>),
    Col<"suborigin">(kNameOf<&SubscriptionDefinition::origin>));

  void Row(const Object& object, const SubscriptionDefinition& definition) {
    Emit<kSubscription>({object, definition, ProgressOf(Context(), object)});
  }
};

}  // namespace

constinit const SystemTable gPgSubscription = SystemTableOf<PgSubscription>();

}  // namespace sdb::pg

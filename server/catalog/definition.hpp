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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>

#include <cstddef>
#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/index/column_info.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/derived.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "server/catalog/builtin_text.hpp"
#include "server/catalog/job_schedule_kind.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/rights/role_option.hpp"
#include "server/catalog/trigger_type.hpp"
#include "server/parser/constraint_check_mode.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/reference.hpp"
#include "server/planner/routine_body.hpp"

namespace sdb::search {

struct IndexForm;

}  // namespace sdb::search
namespace sdb::catalog {

using Options = absl::btree_map<std::string, duckdb::Value, std::less<>>;
using StoredExpression = std::shared_ptr<const duckdb::ParsedExpression>;
using StoredQuery = std::shared_ptr<const duckdb::QueryNode>;

struct RoleDefinition : Definition {
  static constexpr auto kKind = Kind::Role;

  RoleOption options = RoleOption::None;
  int32_t connection_limit = -1;
  std::optional<duckdb::timestamp_tz_t> valid_until;
  std::string password;
};

struct MembershipDefinition : Definition {
  static constexpr auto kKind = Kind::Membership;

  Oid role = 0;
  Oid member = 0;
  Oid grantor = 0;
  bool admin_option = false;
  bool inherit_option = true;
  bool set_option = true;
};

struct SettingDefinition : Definition {
  static constexpr auto kKind = Kind::Setting;

  Oid database = 0;
  Oid role = 0;
  absl::btree_map<std::string, std::string, std::less<>> values;
};

struct DefaultPrivilegesDefinition : Definition {
  static constexpr auto kKind = Kind::DefaultPrivileges;

  Oid role = 0;
  Oid schema = 0;
  Kind objects = Kind::None;
};

struct TablespaceDefinition : Definition {
  static constexpr auto kKind = Kind::Tablespace;

  std::string location;
};

struct DatabaseDefinition : Definition {
  static constexpr auto kKind = Kind::Database;

  Oid tablespace = 0;
  int32_t connection_limit = -1;
  bool allow_connections = true;
  Options options;
};

struct ServerDefinition : Definition {
  static constexpr auto kKind = Kind::Server;

  Oid wrapper = 0;
  Oid secret = 0;
  Options options;
  std::string type;
  std::string version;
};

struct SecretDefinition : Definition {
  static constexpr auto kKind = Kind::Secret;

  std::string type;
  std::string provider;
  std::vector<std::string> scope;
  Options options;
  std::vector<std::string> redacted;
};

struct WrapperGrantsDefinition : Definition {
  static constexpr auto kKind = Kind::WrapperGrants;

  Oid wrapper = 0;
};

struct OriginDefinition : Definition {
  static constexpr auto kKind = Kind::Origin;
};

struct SchemaDefinition : Definition {
  static constexpr auto kKind = Kind::Schema;

  Oid temporary_in = 0;
};

struct PublishedTable {
  auto operator<=>(const PublishedTable&) const = default;

  std::string schema;
  std::string name;
};

struct SubscriptionDefinition : Definition {
  static constexpr auto kKind = Kind::Subscription;

  enum class Origin : uint8_t {
    Any,
    None,
  };
  enum class Streaming : uint8_t {
    Off,
    On,
    Parallel,
  };
  enum class SynchronousCommit : uint8_t {
    Off,
    Local,
    RemoteWrite,
    RemoteApply,
    On,
  };

  std::string connection;
  std::vector<std::string> publications;
  std::vector<PublishedTable> tables;
  std::string slot;
  Origin origin = Origin::Any;
  Streaming streaming = Streaming::Parallel;
  SynchronousCommit synchronous_commit = SynchronousCommit::Off;
  bool binary = false;
  bool disable_on_error = false;
  bool password_required = true;
  bool run_as_owner = false;
  bool failover = false;
};

struct Column {
  enum class Content : uint8_t {
    Plain,
    Default,
    Stored,
    Virtual,
  };

  bool IsGenerated() const noexcept {
    return content == Content::Stored || content == Content::Virtual;
  }

  Oid oid = 0;
  uint32_t storage = 0;
  std::string name;
  duckdb::LogicalType type;
  StoredExpression value;
  Content content = Content::Plain;
  uint8_t compression_level = 0;
  duckdb::CompressionType compression =
    duckdb::CompressionType::COMPRESSION_AUTO;
};

struct Constraint {
  enum class Type : uint8_t {
    NotNull,
    Check,
    Unique,
    Primary,
    Foreign,
  };

  bool IsKey() const noexcept {
    return type == Type::Unique || type == Type::Primary;
  }
  bool IsDeferred() const noexcept {
    return check_mode == duckdb::ConstraintCheckMode::DEFERRED;
  }

  Oid oid = 0;
  Oid index = 0;
  Oid referenced_table = 0;
  Oid referenced_key = 0;
  Type type = Type::NotNull;
  bool validated = true;
  duckdb::ConstraintCheckMode check_mode = duckdb::ConstraintCheckMode::DEFAULT;
  std::string name;
  std::vector<Oid> columns;
  std::vector<Oid> referenced_columns;
  StoredExpression check;
};

struct SortKey {
  StoredExpression expression;
  duckdb::OrderType order = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct TableDefinition : Definition {
  static constexpr auto kKind = Kind::Table;

  std::vector<Column> columns;
  std::vector<Constraint> constraints;
  std::vector<SortKey> sort;
  Options options;
  Oid tablespace = 0;
  Oid row_type = 0;
  Oid array_type = 0;
};

template<typename Parts>
const auto* PartWith(const Parts& parts, Oid oid) noexcept {
  const auto it =
    absl::c_find_if(parts, [&](const auto& part) { return part.oid == oid; });
  return it == parts.end() ? nullptr : &*it;
}

template<typename Parts>
auto ByOid(const Parts& parts) {
  irs::containers::FlatHashMap<Oid, const typename Parts::value_type*> by_oid;
  by_oid.reserve(parts.size());
  for (const auto& part : parts) {
    by_oid.emplace(part.oid, &part);
  }
  return by_oid;
}

inline const Column* ColumnOf(const TableDefinition& table, Oid oid) noexcept {
  return PartWith(table.columns, oid);
}

struct ViewColumn {
  bool operator==(const ViewColumn&) const = default;

  Oid oid = 0;
  std::string name;
  duckdb::LogicalType type;
};

struct ViewDefinition : Definition {
  static constexpr auto kKind = Kind::View;

  ViewQuery query;
  std::vector<std::string> names;
  std::vector<ViewColumn> columns;
  uint64_t query_number = 0;
  Oid rule = 0;
  Oid row_type = 0;
  Oid array_type = 0;
  bool security_invoker = false;
  bool secure = false;
  irs::Derived<std::vector<ViewColumn>> text_columns;
};

struct GraphLabelProperty {
  Oid oid = 0;
  Oid property = 0;
  StoredExpression expression;
};

struct GraphElementLabel {
  Oid oid = 0;
  Oid label = 0;
  std::vector<GraphLabelProperty> properties;
};

struct GraphEndpoint {
  Oid element = 0;
  std::vector<Oid> key;
  std::vector<Oid> references;
};

struct GraphElement {
  Oid oid = 0;
  std::string alias;
  bool edge = false;
  Oid table = 0;
  std::vector<Oid> key;
  GraphEndpoint source;
  GraphEndpoint destination;
  std::vector<GraphElementLabel> labels;
};

struct GraphLabel {
  Oid oid = 0;
  std::string name;
};

struct GraphProperty {
  Oid oid = 0;
  std::string name;
  duckdb::LogicalType type;
};

struct PropertyGraphDefinition : Definition {
  static constexpr auto kKind = Kind::PropertyGraph;

  std::vector<GraphElement> elements;
  std::vector<GraphLabel> labels;
  std::vector<GraphProperty> properties;
};

template<typename Each>
void ForEachColumn(const Object& relation, const Each& each) {
  if (const auto* table = relation.If<TableDefinition>()) {
    absl::c_for_each(table->columns, each);
  } else if (const auto* view = relation.If<ViewDefinition>()) {
    absl::c_for_each(view->columns, each);
  }
}

inline constexpr std::string_view kInvertedIndexTypeName = "inverted";
inline constexpr std::string_view kIvfKeyMethod = "ivf";
inline constexpr std::string_view kHnswKeyMethod = "hnsw";
inline constexpr std::string_view kIncludedKeyMethod = "included";
inline constexpr std::string_view kPlainKeyMethod = "plain";

struct IndexKey {
  Oid column = 0;
  Oid dictionary = 0;
  StoredExpression expression;
  std::string method;
  Options options;
  duckdb::OrderType order = duckdb::OrderType::ASCENDING;
  duckdb::OrderByNullType nulls = duckdb::OrderByNullType::NULLS_LAST;
};

struct IncludedColumn {
  Oid column = 0;
  duckdb::CompressionType compression =
    duckdb::CompressionType::COMPRESSION_AUTO;
  uint8_t compression_level = 0;
  irs::DistinctStats distinct = irs::DistinctStats::None;
  StoredExpression expression;
};

struct IndexDefinition : Definition {
  static constexpr auto kKind = Kind::Index;

  std::vector<IndexKey> keys;
  std::vector<IncludedColumn> included;
  StoredExpression predicate;
  Options options;
  duckdb::SeenRelation seen;
  std::vector<Oid> used;
  std::shared_ptr<const search::IndexForm> form;
  Oid tablespace = 0;
  bool unique = false;
};

struct SequenceDefinition : Definition {
  static constexpr auto kKind = Kind::Sequence;

  duckdb::LogicalType type;
  int64_t start = 1;
  int64_t increment = 1;
  int64_t min = 1;
  int64_t max = 0;
  uint64_t cache = 1;
  Oid table = 0;
  Oid column = 0;
  Oid counter = 0;
  bool cycle = false;
};

struct DomainCheck {
  Oid oid = 0;
  bool validated = true;
  std::string name;
  StoredExpression expression;
};

struct Domain {
  StoredExpression default_value;
  std::vector<DomainCheck> checks;
  bool not_null = false;
  Oid not_null_oid = 0;
  std::string not_null_name;
};

struct TypeDefinition : Definition {
  static constexpr auto kKind = Kind::Type;

  duckdb::LogicalType type;
  std::optional<Domain> domain;
  Oid array_type = 0;
};

struct Parameter {
  enum class Mode : uint8_t {
    In,
    Out,
    InOut,
    Variadic,
    Table,
  };

  bool IsInput() const noexcept {
    return mode != Mode::Out && mode != Mode::Table;
  }

  std::string name;
  std::optional<duckdb::LogicalType> type;
  StoredExpression default_value;
  Mode mode = Mode::In;
};

struct ResultColumn {
  std::string name;
  duckdb::LogicalType type;
};

struct FunctionDefinition : Definition {
  static constexpr auto kKind = Kind::Function;

  enum class Type : uint8_t {
    Function,
    Procedure,
    ScalarMacro,
    TableMacro,
  };
  enum class Volatility : uint8_t {
    Volatile,
    Stable,
    Immutable,
  };

  std::vector<Parameter> parameters;
  std::vector<ResultColumn> result;
  std::variant<std::string, StoredExpression, std::vector<StoredQuery>> body;
  std::optional<std::string> search_path;
  Type type = Type::Function;
  Volatility volatility = Volatility::Volatile;
  bool returns_set = false;
  bool strict = false;
  bool security_definer = false;
  bool integer_division = false;
  irs::Derived<duckdb::RoutineBody> prepared;
};

struct DictionaryDefinition : Definition {
  static constexpr auto kKind = Kind::Dictionary;

  StoredExpression stages;
  uint64_t features = 0;
};

struct TriggerDefinition : Definition {
  static constexpr auto kKind = Kind::Trigger;

  std::vector<duckdb::TriggerEventType> events;
  std::vector<Oid> columns;
  std::string old_table;
  std::string new_table;
  StoredQuery body;
  duckdb::SeenRelation seen;
  duckdb::TriggerTiming timing = duckdb::TriggerTiming::AFTER;
  duckdb::TriggerForEach for_each = duckdb::TriggerForEach::STATEMENT;
  duckdb::TriggerFiring firing = duckdb::TriggerFiring::ORIGIN;
};

struct JobSchedule {
  duckdb::interval_t interval{0, 0, 0};
  duckdb::interval_t offset{0, 0, 0};
  duckdb::interval_t randomize{0, 0, 0};
  duckdb::JobScheduleKind kind = duckdb::JobScheduleKind::EVERY;
  bool concurrent = false;
};

struct JobDefinition : Definition {
  static constexpr auto kKind = Kind::Job;

  JobSchedule schedule;
  std::variant<std::string, Oid> work;
  Oid place = 0;
  bool suspended = false;
  bool quoted = false;
  bool integer_division = false;
  std::string search_path;
};

template<typename... D>
struct DefinitionAxis : irs::Axis<D::kKind...> {
  static constexpr Kind Of(Kind kind) noexcept { return kind; }

  template<Kind K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    constexpr auto kIndex = [] {
      constexpr Kind kKinds[] = {D::kKind...};
      size_t index = 0;
      while (kKinds[index] != K) {
        ++index;
      }
      return index;
    }();
    return std::forward<F>(f).template operator()<D...[kIndex]>();
  }
};

using StoredDefinition =
  DefinitionAxis<RoleDefinition, MembershipDefinition, SettingDefinition,
                 DefaultPrivilegesDefinition, TablespaceDefinition,
                 SecretDefinition, DatabaseDefinition, ServerDefinition,
                 WrapperGrantsDefinition, OriginDefinition, SchemaDefinition,
                 SubscriptionDefinition, TableDefinition, ViewDefinition,
                 SequenceDefinition, TypeDefinition, FunctionDefinition,
                 DictionaryDefinition, JobDefinition, IndexDefinition,
                 TriggerDefinition, PropertyGraphDefinition>;

}  // namespace sdb::catalog

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<sdb::catalog::SubscriptionDefinition::Origin>(
  sdb::catalog::SubscriptionDefinition::Origin value) noexcept {
  switch (value) {
    using enum sdb::catalog::SubscriptionDefinition::Origin;
    case Any:
      return "any";
    case None:
      return "none";
  }
  return invalid_tag;
}

template<>
constexpr magic_enum::customize::customize_t magic_enum::customize::enum_name<
  sdb::catalog::SubscriptionDefinition::Streaming>(
  sdb::catalog::SubscriptionDefinition::Streaming value) noexcept {
  switch (value) {
    using enum sdb::catalog::SubscriptionDefinition::Streaming;
    case Off:
      return "off";
    case On:
      return "on";
    case Parallel:
      return "parallel";
  }
  return invalid_tag;
}

template<>
constexpr magic_enum::customize::customize_t magic_enum::customize::enum_name<
  sdb::catalog::SubscriptionDefinition::SynchronousCommit>(
  sdb::catalog::SubscriptionDefinition::SynchronousCommit value) noexcept {
  switch (value) {
    using enum sdb::catalog::SubscriptionDefinition::SynchronousCommit;
    case Off:
      return "off";
    case Local:
      return "local";
    case RemoteWrite:
      return "remote_write";
    case RemoteApply:
      return "remote_apply";
    case On:
      return "on";
  }
  return invalid_tag;
}

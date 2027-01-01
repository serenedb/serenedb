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

#include "server/catalog/system/builtin_functions.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <bit>
#include <bitset>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/types/mapping.hpp"

using irs::pg::kUnknown;

namespace sdb::pg {
namespace {

static_assert(irs::pg::kMaxSystem == catalog::kFirstStoredOid);

struct PgProcIdentity {
  duckdb::idx_t nsp;
  std::string_view name;
  char kind;
  std::string_view argtypes;
  duckdb::idx_t oid;
  duckdb::idx_t setof;
  char volatility;
};

constexpr PgProcIdentity kPgProcIdentities[] = {
#include "server/catalog/system/generated/pg_proc_identities.gen.inc"
};

constexpr auto Identity(const PgProcIdentity& row) {
  return std::tie(row.nsp, row.name, row.kind, row.argtypes);
}

static_assert(absl::c_is_sorted(kPgProcIdentities,
                                [](const auto& lhs, const auto& rhs) consteval {
                                  return Identity(lhs) < Identity(rhs);
                                }));
static_assert(absl::c_all_of(kPgProcIdentities, [](const auto& row) {
  return row.oid < irs::pg::kMinSystem;
}));

const PgProcIdentity* FindIdentity(const BuiltinFunction& function) {
  const auto argtypes = absl::StrJoin(function.argtypes, " ");
  const auto identity = std::tuple{function.nsp, function.name, function.kind,
                                   std::string_view{argtypes}};
  const auto it =
    absl::c_lower_bound(kPgProcIdentities, identity,
                        [](const PgProcIdentity& row, const auto& identity) {
                          return Identity(row) < identity;
                        });
  return it != std::end(kPgProcIdentities) && Identity(*it) == identity
           ? it
           : nullptr;
}

duckdb::idx_t TypeOid(const duckdb::LogicalType& type) {
  return type.IsComplete() ? irs::pg::CatalogTypeOid(type) : kUnknown;
}

char Volatility(duckdb::FunctionStability stability) {
  switch (stability) {
    case duckdb::FunctionStability::CONSISTENT:
      return 'i';
    case duckdb::FunctionStability::VOLATILE:
      return 'v';
    case duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY:
      return 's';
  }
}

bool Exact(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::LIST &&
      duckdb::ListType::GetChildType(type).id() ==
        duckdb::LogicalTypeId::LIST) {
    return Exact(duckdb::ListType::GetChildType(type));
  }
  const auto oid = TypeOid(type);
  const auto* builtin = FindBuiltinType(oid);
  return oid != kUnknown && builtin && BuiltinLogicalType(*builtin) == type;
}

struct Overload {
  std::string key;
  bool exact;
  bool is_part;
  BuiltinFunction function;
};

class Collector final {
 public:
  void operator()(const catalog::Object& object) {
    if (const auto* function = object.If<catalog::FunctionDefinition>()) {
      Add(object, *function);
      return;
    }
    irs::Resolve<catalog::BuiltinFunctionAxis>(
      object.header.kind, [&]<typename D> { Add(object, object.As<D>()); });
  }

  std::vector<Overload> Sorted() && {
    absl::c_stable_sort(_overloads, [](const Overload& a, const Overload& b) {
      return a.key < b.key;
    });
    return std::move(_overloads);
  }

 private:
  void Add(const catalog::Object& object, std::string_view kind,
           std::string_view parameters, bool exact, BuiltinFunction function,
           bool is_part = false) {
    const auto& header = object.header;
    SDB_ASSERT(header.oid < kFirstBuiltinFunction);
    function.name = header.name;
    function.nsp = header.parent;
    function.lang = kPgInternalLanguage;
    function.object = &object;
    if (function.retset) {
      function.rettype = irs::pg::kRecord;
    }
    _overloads.emplace_back(absl::StrCat(kind, " ", header.parent, ".",
                                         header.name, "(", parameters, ")"),
                            exact, is_part, std::move(function));
  }

  void Add(const catalog::Object& object,
           const catalog::FunctionDefinition& macro) {
    using Type = catalog::FunctionDefinition::Type;
    const bool table = macro.type == Type::TableMacro;
    std::vector<duckdb::idx_t> types;
    types.reserve(macro.parameters.size());
    std::string parameters;
    bool exact = true;
    for (const auto& parameter : macro.parameters) {
      const auto& type = parameter.type;
      if (type) {
        types.emplace_back(TypeOid(*type));
      }
      absl::StrAppend(&parameters, parameters.empty() ? "" : ", ",
                      type ? type->ToString() : "UNKNOWN");
      exact = exact && type && Exact(*type);
    }
    Add(object, table ? "table_macro" : "macro", parameters, exact,
        {.rettype = kUnknown, .argtypes = std::move(types), .retset = table});
  }

  template<catalog::Kind K, typename Set>
  void Add(const catalog::Object& object,
           const catalog::BuiltinFunction<K, Set>& builtin) {
    using enum catalog::Kind;
    constexpr bool kReturns =
      K == ScalarFunction || K == Aggregate || K == WindowFunction;
    constexpr auto kName = K == ScalarFunction   ? "scalar"
                           : K == Aggregate      ? "aggregate"
                           : K == WindowFunction ? "window"
                           : K == TableFunction  ? "table"
                                                 : "pragma";
    for (const auto& function : builtin.functions.functions) {
      std::vector<const duckdb::LogicalType*> types;
      const duckdb::LogicalType* rest = nullptr;
      std::string parameters;
      for (const auto& parameter : function->GetSignature().GetParameters()) {
        const auto& type = parameter.GetType();
        if (!parameter.IsVariadic()) {
          types.emplace_back(&type);
        } else if (parameter.GetKind() ==
                   duckdb::FunctionParameterKind::VAR_POSITIONAL) {
          rest = &type;
        }
        absl::StrAppend(&parameters, parameters.empty() ? "" : ", ",
                        type.ToString(), parameter.IsVariadic() ? "..." : "");
      }
      const bool needs_one = rest && !types.empty() && *types.back() == *rest;
      if (needs_one) {
        types.pop_back();
      }
      BuiltinFunction row{
        .kind = K == Aggregate        ? 'a'
                : K == WindowFunction ? 'w'
                                      : 'f',
        .rettype = kUnknown,
        .retset = K == TableFunction,
        .capability = builtin.required,
      };
      row.argtypes.reserve(types.size() + 1);
      bool exact = true;
      for (const auto* type : types) {
        row.argtypes.emplace_back(TypeOid(*type));
        exact = exact && Exact(*type);
      }
      if constexpr (kReturns) {
        row.rettype = TypeOid(function->GetReturnType());
        row.strict = K == ScalarFunction &&
                     function->GetNullHandling() ==
                       duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING;
        row.volatility = Volatility(function->GetStability());
      }
      if (rest) {
        if (!needs_one) {
          Add(object, "without_rest", parameters, exact, row, true);
        }
        if (rest->IsComplete()) {
          const auto list = duckdb::LogicalType::LIST(*rest);
          row.variadic = TypeOid(*rest);
          row.argtypes.emplace_back(TypeOid(list));
          exact = exact && Exact(list);
        } else {
          row.variadic = irs::pg::kAny;
          row.argtypes.emplace_back(irs::pg::kAny);
        }
      }
      Add(object, kName, parameters, exact, std::move(row));
    }
  }

  std::vector<Overload> _overloads;
};

}  // namespace

const BuiltinFunctions& BuiltinFunctions::Get() {
  static const absl::NoDestructor<BuiltinFunctions> gFunctions;
  return *gFunctions;
}

BuiltinFunctions::BuiltinFunctions() {
  Collector collect;
  const auto& version = catalog::Builtins::Get().Version();
  version.ForEachIn(
    0, catalog::NameSet::Schemas,
    [&](std::string_view, const catalog::ObjectPtr& schema) {
      if (!IsListed(*schema)) {
        return;
      }
      for (const auto set :
           {catalog::NameSet::Functions, catalog::NameSet::Pragmas}) {
        version.ForEachIn(
          schema->header.oid, set,
          [&](std::string_view, const catalog::ObjectPtr& function) {
            collect(*function);
          });
      }
    });
  auto overloads = std::move(collect).Sorted();
  const auto procs = BuiltinProcs();
  _functions.reserve(procs.size() + overloads.size());
  for (const auto& proc : procs) {
    _functions.push_back({
      .oid = static_cast<duckdb::idx_t>(proc.oid),
      .name = proc.name,
      .nsp = irs::pg::kPgCatalogSchema,
      .kind = proc.kind,
      .lang = static_cast<duckdb::idx_t>(proc.lang),
      .rettype = static_cast<duckdb::idx_t>(proc.rettype),
      .argtypes = {proc.argtypes.begin(), proc.argtypes.begin() + proc.nargs},
      .retset = proc.retset,
      .strict = proc.strict,
      .volatility = proc.volatility,
      .src = proc.src,
    });
  }
  std::bitset<irs::pg::kMinSystem> matched;
  auto next = kFirstBuiltinFunction;
  for (auto& overload : overloads) {
    auto& function = overload.function;
    const auto* pg = overload.exact ? FindIdentity(function) : nullptr;
    if (pg && !matched.test(pg->oid)) {
      matched.set(pg->oid);
      function.oid = pg->oid;
      function.volatility = pg->volatility;
      if (FindBuiltinType(static_cast<int64_t>(pg->setof))) {
        function.rettype = pg->setof;
        function.retset = true;
      }
    } else if (overload.is_part) {
      continue;
    } else {
      function.oid = next++;
    }
    _functions.push_back(std::move(function));
  }
  SDB_ASSERT(next <= irs::pg::kMaxSystem);
  absl::c_sort(_functions, irs::pg::kByOid);
  SDB_ASSERT(absl::c_adjacent_find(_functions, [](const BuiltinFunction& lhs,
                                                  const BuiltinFunction& rhs) {
               return lhs.oid == rhs.oid;
             }) == _functions.end());
  for (uint32_t i = 0; i < _functions.size(); ++i) {
    _by_name[_functions[i].name].emplace_back(i);
  }
}

std::optional<std::span<const catalog::Grant>> GrantsOf(
  const BuiltinFunction& function) {
  using catalog::AclMode;
  static constexpr auto kBits =
    std::bit_width(static_cast<uint32_t>(duckdb::RoleCapability::Superuser));
  static constexpr auto kGrants = [] {
    std::array<std::array<catalog::Grant, 2>, kBits> grants;
    for (uint32_t bit = 0; bit < kBits; ++bit) {
      const catalog::Grant own{catalog::kBootstrapRole, catalog::kBootstrapRole,
                               AclMode::Execute, AclMode::NoRights};
      grants[bit] = {own, own};
      grants[bit][1].role = static_cast<catalog::Oid>(duckdb::PredefinedRoleOid(
        static_cast<duckdb::RoleCapability>(1U << bit)));
    }
    return grants;
  }();
  const auto mask = static_cast<uint32_t>(function.capability);
  if (mask == 0) {
    return std::nullopt;
  }
  SDB_ASSERT(std::has_single_bit(mask));
  const auto& grants = kGrants[std::countr_zero(mask)];
  return std::span{grants}.first(grants[1].role == 0 ? 1 : 2);
}

}  // namespace sdb::pg

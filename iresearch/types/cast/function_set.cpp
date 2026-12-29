////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/cast/function_set.hpp"

#include <absl/base/no_destructor.h>

#include <array>
#include <bitset>
#include <utility>

#include "iresearch/types/cast/rules.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/types/type_map.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

BindCastInput::BindCastInput(CastFunctionSet& function_set,
                             optional_ptr<BindCastInfo> info,
                             optional_ptr<ClientContext> context)
  : function_set(function_set), info(info), context(context) {}

BoundCastInfo BindCastInput::GetCastFunction(const LogicalType& source,
                                             const LogicalType& target) {
  GetCastFunctionInput input(context);
  input.scope = scope;
  input.query_location = query_location;
  return function_set.GetCastFunction(source, target, input);
}

BindCastFunction::BindCastFunction(bind_cast_function_t function_p,
                                   std::unique_ptr<BindCastInfo> info_p)
  : function(function_p), info(std::move(info_p)) {}

CastFunctionSet::CastFunctionSet()
  : default_bind_function(DefaultCasts::GetDefaultCastFunction),
    combine_rules(DefaultCombineTypesRules()),
    map_info(nullptr) {}

CastFunctionSet& CastFunctionSet::Get() {
  static absl::NoDestructor<CastFunctionSet> set;
  return *set;
}

BoundCastInfo CastFunctionSet::GetCastFunction(
  const LogicalType& source, const LogicalType& target,
  GetCastFunctionInput& get_input) {
  if (source == target) {
    BoundCastInfo result(DefaultCasts::NopCast);
    result.SetStatisticsCallback(CastStatistics::Propagate);
    return result;
  }
  const bool by_members =
    target.id() == LogicalTypeId::UNION && source.Base() != target.Base();
  if (!target.IsDomain() && !by_members &&
      (source.HasBase() || target.HasBase())) {
    return DefaultCasts::Reinterpreting(
      GetCastFunction(source.Base(), target.Base(), get_input));
  }
  if (registration_probe) {
    // VARIANT selects additional casts from runtime values.
    registered_cast_found |=
      source.id() == LogicalTypeId::VARIANT ||
      registration_probe->HasRegisteredCast(source, target);
  }
  auto bind_cast = [&](BindCastFunction& bind_function) {
    BindCastInput input(*this, bind_function.info.get(), get_input.context);
    input.scope = get_input.scope;
    input.query_location = get_input.query_location;
    return bind_function.function(input, source, target);
  };

  // Registered casts can have different semantics, so only their own statistics
  // callbacks are valid.
  for (auto bind_function = registered_bind_functions.rbegin();
       bind_function != registered_bind_functions.rend(); bind_function++) {
    auto result = bind_cast(*bind_function);
    if (result.HasFunction()) {
      return result;
    }
  }

  const auto names_text = [](const LogicalType& type) {
    return type.id() == LogicalTypeId::VARCHAR && type.IsNamed() &&
           !type.IsJSONType();
  };
  const bool from_name =
    names_text(source) && target.id() != LogicalTypeId::UNION;
  if (from_name || names_text(target)) {
    return DefaultCasts::Reinterpreting(GetCastFunction(
      from_name ? source.WithoutName() : source,
      names_text(target) ? target.WithoutName() : target, get_input));
  }

  // Built-in casts inherit generic propagation unless they provide a more
  // specific callback.
  auto result = bind_cast(default_bind_function);
  if (result.HasFunction()) {
    if (!result.HasStatisticsCallback()) {
      result.SetStatisticsCallback(CastStatistics::Propagate);
    }
    return result;
  }
  // no cast found: return the default null cast
  return DefaultCasts::TryVectorNullCast;
}

struct MapCastNode {
  MapCastNode(BoundCastInfo info, int64_t implicit_cast_cost)
    : cast_info(std::move(info)),
      bind_function(nullptr),
      implicit_cast_cost(implicit_cast_cost) {}
  MapCastNode(bind_cast_function_t func, int64_t implicit_cast_cost)
    : cast_info(nullptr),
      bind_function(func),
      implicit_cast_cost(implicit_cast_cost) {}

  BoundCastInfo cast_info;
  bind_cast_function_t bind_function;
  int64_t implicit_cast_cost;
};

static bool HasFamilyKey(LogicalTypeId id) {
  switch (id) {
    case LogicalTypeId::LIST:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::ENUM:
      return true;
    default:
      return false;
  }
}

template<typename MAP>
static auto RelaxedTypeMatch(MAP& map, const LogicalType& type)
  -> decltype(map.find(type)) {
  switch (type.id()) {
    case LogicalTypeId::LIST: {
      static const auto any_list = LogicalType::LIST(LogicalType::ANY);
      return map.find(any_list);
    }
    case LogicalTypeId::STRUCT: {
      static const auto any_struct =
        LogicalType::STRUCT({{"any", LogicalType::ANY}});
      return map.find(any_struct);
    }
    case LogicalTypeId::TUPLE: {
      static const auto any_tuple = LogicalType::TUPLE({LogicalType::ANY});
      return map.find(any_tuple);
    }
    case LogicalTypeId::MAP:
      for (auto it = map.begin(); it != map.end(); it++) {
        const auto& entry_type = it->first;
        if (entry_type.id() != LogicalTypeId::MAP) {
          continue;
        }
        auto& entry_key_type = MapType::KeyType(entry_type);
        auto& entry_val_type = MapType::ValueType(entry_type);
        if ((entry_key_type == LogicalType::ANY ||
             entry_key_type == MapType::KeyType(type)) &&
            (entry_val_type == LogicalType::ANY ||
             entry_val_type == MapType::ValueType(type))) {
          return it;
        }
      }
      return map.end();
    case LogicalTypeId::UNION: {
      static const auto any_union =
        LogicalType::UNION({{"any", LogicalType::ANY}});
      return map.find(any_union);
    }
    case LogicalTypeId::ARRAY: {
      static const auto any_array =
        LogicalType::ARRAY(LogicalType::ANY, optional_idx());
      return map.find(any_array);
    }
    case LogicalTypeId::DECIMAL:
      return map.find(LogicalTypeId::DECIMAL);
    case LogicalTypeId::ENUM:
      return map.find(LogicalTypeId::ENUM);
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY: {
      const auto without_crs = map.find(LogicalType{type.id()});
      return without_crs != map.end() ? without_crs
                                      : map.find(LogicalType::ANY);
    }
    default:
      return map.find(LogicalType::ANY);
  }
}

struct MapCastInfo : public BindCastInfo {
 public:
  optional_ptr<const MapCastNode> GetEntry(const LogicalType& source,
                                           const LogicalType& target) const {
    if (!MayHaveEntry(source, target)) {
      return nullptr;
    }
    auto source_type_id_entry = casts.find(source.id());
    if (source_type_id_entry == casts.end()) {
      source_type_id_entry = casts.find(LogicalTypeId::ANY);
      if (source_type_id_entry == casts.end()) {
        return nullptr;
      }
    }

    auto& source_type_entries = source_type_id_entry->second;
    auto source_type_entry = source_type_entries.find(source);
    if (source_type_entry != source_type_entries.end()) {
      auto entry = GetTargetEntry(source_type_entry->second, target);
      if (entry || !HasFamilyKey(source.id())) {
        return entry;
      }
    }
    source_type_entry = RelaxedTypeMatch(source_type_entries, source);
    if (source_type_entry == source_type_entries.end()) {
      return nullptr;
    }
    return GetTargetEntry(source_type_entry->second, target);
  }

  static optional_ptr<const MapCastNode> GetTargetEntry(
    const type_id_map_t<type_map_t<MapCastNode>>& target_type_id_entries,
    const LogicalType& target) {
    auto target_type_id_entry = target_type_id_entries.find(target.id());
    if (target_type_id_entry == target_type_id_entries.end()) {
      target_type_id_entry = target_type_id_entries.find(LogicalTypeId::ANY);
      if (target_type_id_entry == target_type_id_entries.end()) {
        return nullptr;
      }
    }

    auto& target_type_entries = target_type_id_entry->second;
    auto target_type_entry = target_type_entries.find(target);
    if (target_type_entry == target_type_entries.end()) {
      target_type_entry = RelaxedTypeMatch(target_type_entries, target);
      if (target_type_entry == target_type_entries.end()) {
        return nullptr;
      }
    }

    return &target_type_entry->second;
  }

  bool HasExactEntry(const LogicalType& source,
                     const LogicalType& target) const {
    auto source_type_id_entry = casts.find(source.id());
    if (source_type_id_entry == casts.end()) {
      return false;
    }
    auto source_type_entry = source_type_id_entry->second.find(source);
    if (source_type_entry == source_type_id_entry->second.end()) {
      return false;
    }
    auto target_type_id_entry = source_type_entry->second.find(target.id());
    if (target_type_id_entry == source_type_entry->second.end()) {
      return false;
    }
    return target_type_id_entry->second.find(target) !=
           target_type_id_entry->second.end();
  }

  void AddEntry(const LogicalType& source, const LogicalType& target,
                MapCastNode node) {
    if (!casts[source.id()][source][target.id()]
           .emplace(target, std::move(node))
           .second) {
      throw InternalException("A cast from %s to %s is already registered",
                              source.ToString(), target.ToString());
    }
    auto source_id = static_cast<uint8_t>(source.id());
    auto target_id = static_cast<uint8_t>(target.id());
    source_ids.set(source_id);
    target_ids[source_id].set(target_id);
    if (target.Oid() != 0) {
      target_oids[source_id].insert(target.Oid());
    }
    if (!target.ContainsNamed()) {
      unnamed_target_ids[source_id].set(target_id);
    }
  }

 private:
  bool MayHaveEntry(const LogicalType& source,
                    const LogicalType& target) const {
    auto source_id = static_cast<uint8_t>(source.id());
    if (!source_ids[source_id]) {
      source_id = static_cast<uint8_t>(LogicalTypeId::ANY);
      if (!source_ids[source_id]) {
        return false;
      }
    }
    auto& targets = target_ids[source_id];
    if (targets[static_cast<uint8_t>(LogicalTypeId::ANY)]) {
      return true;
    }
    auto target_id = static_cast<uint8_t>(target.id());
    if (!targets[target_id]) {
      return false;
    }
    if (target.id() == LogicalTypeId::MAP ||
        unnamed_target_ids[source_id][target_id]) {
      return true;
    }
    if (target.Oid() != 0) {
      return target_oids[source_id].contains(target.Oid());
    }
    return target.IsNested() && target.ContainsNamed();
  }

  type_id_map_t<type_map_t<type_id_map_t<type_map_t<MapCastNode>>>> casts;
  std::bitset<256> source_ids;
  std::array<std::bitset<256>, 256> target_ids;
  std::array<std::bitset<256>, 256> unnamed_target_ids;
  std::array<irs::containers::FlatHashSet<sdb::catalog::Oid>, 256> target_oids;
};

bool CastFunctionSet::HasCast(ClientContext& context, const LogicalType& source,
                              const LogicalType& target) {
  GetCastFunctionInput input(context);
  return !GetCastFunction(source, target.IsDomain() ? target.Base() : target,
                          input)
            .IsNullCast();
}

bool CastFunctionSet::HasRegisteredCast(const LogicalType& source,
                                        const LogicalType& target) const {
  return map_info && map_info->GetEntry(source.Base(), target.Base());
}

bool CastFunctionSet::HasExactRegisteredCast(const LogicalType& source,
                                             const LogicalType& target) const {
  return map_info && map_info->HasExactEntry(source.Base(), target.Base());
}

bool CastFunctionSet::HasRegisteredConversion(const LogicalType& source,
                                              const LogicalType& target) const {
  const auto entry = map_info ? map_info->GetEntry(source, target) : nullptr;
  return entry && (entry->bind_function || !entry->cast_info.UsesFunction(
                                             DefaultCasts::ReinterpretCast));
}

bool CastFunctionSet::CanOverrideDefaultCast(const LogicalType& source,
                                             const LogicalType& target) const {
  if (!map_info || source.Base() == target.Base()) {
    return false;
  }
  if (HasRegisteredCast(source, target)) {
    return true;
  }
  CastFunctionSet probe;
  probe.registration_probe = this;
  GetCastFunctionInput input;
  probe.GetCastFunction(source, target, input);
  return probe.registered_cast_found;
}

int64_t CastFunctionSet::ImplicitCastCost(const LogicalType& source,
                                          const LogicalType& target) {
  if ((source.HasBase() || target.HasBase()) && source != target) {
    return CastRules::WithBaseCost(
      ImplicitCastCost(source.Base(), target.Base()), source, target);
  }
  if (source.id() == LogicalTypeId::INTEGER_LITERAL && target.IsJSONType()) {
    return ImplicitCastCost(IntegerLiteral::GetType(source), target);
  }
  if (registration_probe &&
      registration_probe->HasRegisteredCast(source, target)) {
    registered_cast_found = true;
  }
  // check if a cast has been registered - a type never casts to itself, so none
  // applies to it
  if (map_info && source != target) {
    auto entry = map_info->GetEntry(source, target);
    if (entry) {
      return entry->implicit_cast_cost;
    }
  }
  // if not, fallback to the default implicit cast rules
  return CastRules::ImplicitCast(source, target);
}

static BoundCastInfo MapCastFunction(BindCastInput& input,
                                     const LogicalType& source,
                                     const LogicalType& target) {
  D_ASSERT(input.info);
  auto& map_info = downCast<MapCastInfo>(*input.info);
  auto entry = map_info.GetEntry(source, target);
  if (!entry && source.IsNamed() && target.IsJSONType() &&
      !HasFamilyKey(source.id())) {
    entry = map_info.GetEntry(source.WithoutName(), target);
  }
  if (entry) {
    if (entry->bind_function) {
      return entry->bind_function(input, source, target);
    }
    return entry->cast_info.Copy();
  }
  return nullptr;
}

void CastFunctionSet::RegisterCastFunction(const LogicalType& source,
                                           const LogicalType& target,
                                           BoundCastInfo function,
                                           int64_t implicit_cast_cost) {
  RegisterCastFunction(source, target,
                       MapCastNode(std::move(function), implicit_cast_cost));
}

void CastFunctionSet::RegisterCastFunction(const LogicalType& source,
                                           const LogicalType& target,
                                           bind_cast_function_t bind_function,
                                           int64_t implicit_cast_cost) {
  RegisterCastFunction(source, target,
                       MapCastNode(bind_function, implicit_cast_cost));
}

void CastFunctionSet::RegisterBindCastFunction(BindCastFunction function) {
  registered_bind_functions.push_back(std::move(function));
}

void CastFunctionSet::RegisterCastFunction(const LogicalType& source,
                                           const LogicalType& target,
                                           MapCastNode node) {
  if (!map_info) {
    // create the cast map and the cast map function
    auto info = std::make_unique<MapCastInfo>();
    map_info = info.get();
    registered_bind_functions.emplace_back(MapCastFunction, std::move(info));
  }
  map_info->AddEntry(source, target, std::move(node));
}

void CastFunctionSet::RegisterCombineTypesRule(CombineTypesRule rule) {
  combine_rules.insert(combine_rules.begin(),
                       rule);  // newest extension first, ahead of built-ins
}

bool CastFunctionSet::TryCombineTypes(std::span<const CombineTypesRule> rules,
                                      LogicalTypeResolver& resolver,
                                      const LogicalType& left,
                                      const LogicalType& right,
                                      LogicalType& result, bool& success) {
  // first matching rule wins
  for (auto& rule : rules) {
    if (rule.matches(left, right)) {
      success = rule.function(resolver, left, right, result);
      return true;
    }
  }
  return false;
}

bool CastFunctionSet::TryCombineTypes(LogicalTypeResolver& resolver,
                                      const LogicalType& left,
                                      const LogicalType& right,
                                      LogicalType& result, bool& success) {
  return TryCombineTypes(combine_rules, resolver, left, right, result, success);
}

}  // namespace duckdb

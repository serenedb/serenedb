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

#pragma once

#include <span>

#include "iresearch/types/cast/combine_types.hpp"
#include "iresearch/types/cast/default.hpp"

namespace duckdb {

struct MapCastInfo;
struct MapCastNode;

typedef BoundCastInfo (*bind_cast_function_t)(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target);
typedef int64_t (*implicit_cast_cost_t)(const LogicalType& from,
                                        const LogicalType& to);

struct GetCastFunctionInput {
  explicit GetCastFunctionInput(optional_ptr<ClientContext> context = nullptr)
    : context(context) {}
  explicit GetCastFunctionInput(ClientContext& context) : context(&context) {}

  optional_ptr<ClientContext> context;
  const CastScope* scope = nullptr;
  QueryLocation query_location;
};

struct BindCastFunction {
  BindCastFunction(
    bind_cast_function_t function,  // NOLINT: allow implicit cast
    std::unique_ptr<BindCastInfo> info = nullptr);

  bind_cast_function_t function;
  std::unique_ptr<BindCastInfo> info;
};

class CastFunctionSet {
 public:
  CastFunctionSet();

 public:
  static CastFunctionSet& Get();

  //! Returns a cast function (from source -> target)
  //! Note that this always returns a function - since a cast is ALWAYS possible
  //! if the value is NULL
  BoundCastInfo GetCastFunction(const LogicalType& source,
                                const LogicalType& target,
                                GetCastFunctionInput& input);
  bool HasCast(ClientContext& context, const LogicalType& source,
               const LogicalType& target);
  //! Returns the implicit cast cost of casting from source -> target
  //! -1 means an implicit cast is not possible
  int64_t ImplicitCastCost(const LogicalType& source,
                           const LogicalType& target);
  //! Register a new cast function from source to target
  void RegisterCastFunction(const LogicalType& source,
                            const LogicalType& target, BoundCastInfo function,
                            int64_t implicit_cast_cost = -1);
  void RegisterCastFunction(const LogicalType& source,
                            const LogicalType& target,
                            bind_cast_function_t bind,
                            int64_t implicit_cast_cost = -1);
  void RegisterBindCastFunction(BindCastFunction function);
  //! Whether a registered cast can change this default conversion, including
  //! nested casts. Data-dependent VARIANT conversions are treated
  //! conservatively.
  bool CanOverrideDefaultCast(const LogicalType& source,
                              const LogicalType& target) const;
  bool HasExactRegisteredCast(const LogicalType& source,
                              const LogicalType& target) const;
  //! Whether a registered cast makes another value of the stored one, and
  //! doesn't only give it another type
  bool HasRegisteredConversion(const LogicalType& source,
                               const LogicalType& target) const;

  //! Register a combine rule for LogicalType::TryGetMaxLogicalType, consulted
  //! before previously registered rules and the built-in rules
  void RegisterCombineTypesRule(CombineTypesRule rule);
  //! Run `rules` against (left, right); the first matching rule wins and writes
  //! its outcome to `success`. Returns false if no rule matched.
  static bool TryCombineTypes(std::span<const CombineTypesRule> rules,
                              LogicalTypeResolver& resolver,
                              const LogicalType& left, const LogicalType& right,
                              LogicalType& result, bool& success);
  //! Same, over this set's rules (registered + built-in)
  bool TryCombineTypes(LogicalTypeResolver& resolver, const LogicalType& left,
                       const LogicalType& right, LogicalType& result,
                       bool& success);

 private:
  //! Built-in fallback used after all registered cast providers have declined
  //! the cast
  BindCastFunction default_bind_function;
  //! Registered cast providers, searched newest-first before the built-in
  //! fallback
  std::vector<BindCastFunction> registered_bind_functions;
  std::vector<CombineTypesRule> combine_rules;
  //! If any custom cast functions have been defined using RegisterCastFunction,
  //! this holds the map
  optional_ptr<MapCastInfo> map_info;
  //! A default-only binding probe observes registrations without invoking them.
  optional_ptr<const CastFunctionSet> registration_probe;
  bool registered_cast_found = false;

 private:
  void RegisterCastFunction(const LogicalType& source,
                            const LogicalType& target, MapCastNode node);
  bool HasRegisteredCast(const LogicalType& source,
                         const LogicalType& target) const;
};

}  // namespace duckdb

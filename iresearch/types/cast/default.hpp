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

#include "iresearch/types/cast/local_state.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class CastFunctionSet;
class BaseStatistics;
struct BoundCastInfo;

struct CastScope {};

//! Extra data that can be attached to a bind function of a cast, and is
//! available during binding
struct BindCastInfo {
  virtual ~BindCastInfo();
};

//! Extra data that can be returned by the bind of a cast, and is available
//! during execution of a cast
struct BoundCastData {
  virtual ~BoundCastData();

  virtual std::unique_ptr<BoundCastData> Copy() const = 0;
};

struct CastParameters {
  CastParameters() {}
  CastParameters(bool strict, std::string* error_message)
    : CastParameters(nullptr, strict, error_message, nullptr) {}
  CastParameters(optional_ptr<BoundCastData> cast_data, bool strict,
                 std::string* error_message,
                 optional_ptr<FunctionLocalState> local_state,
                 bool nullify_parent_p = false)
    : cast_data(cast_data),
      strict(strict),
      nullify_parent(nullify_parent_p),
      error_message(error_message),
      local_state(local_state) {}
  CastParameters(CastParameters& parent, optional_ptr<BoundCastData> cast_data,
                 optional_ptr<FunctionLocalState> local_state)
    : cast_data(cast_data),
      strict(parent.strict),
      nullify_parent(parent.nullify_parent),
      error_message(parent.error_message),
      local_state(local_state),
      query_location(parent.query_location),
      context(parent.context) {}

  void InterruptCheck() const;

  //! The bound cast data (if any)
  optional_ptr<BoundCastData> cast_data;
  //! whether or not to enable strict casting
  bool strict = false;
  //! In the case of a nested type, when facing a cast error, if we nullify the
  //! parent
  bool nullify_parent = false;
  // out: error message in case cast has failed
  std::string* error_message = nullptr;
  optional_ptr<const Identifier> source_name;
  QueryLocation source_location;
  //! Local state
  optional_ptr<FunctionLocalState> local_state;
  //! Query location (if any)
  QueryLocation query_location;
  optional_ptr<ClientContext> context;
};

struct CastLocalStateParameters {
  CastLocalStateParameters(optional_ptr<ClientContext> context_p,
                           optional_ptr<BoundCastData> cast_data_p)
    : context(context_p), cast_data(cast_data_p) {}
  CastLocalStateParameters(ClientContext& context_p,
                           optional_ptr<BoundCastData> cast_data_p)
    : context(&context_p), cast_data(cast_data_p) {}
  CastLocalStateParameters(CastLocalStateParameters& parent,
                           optional_ptr<BoundCastData> cast_data_p)
    : context(parent.context), cast_data(cast_data_p), scope(parent.scope) {}

  optional_ptr<ClientContext> context;
  //! The bound cast data (if any)
  optional_ptr<BoundCastData> cast_data;
  const CastScope* scope = nullptr;
};

typedef bool (*cast_function_t)(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters);
typedef std::unique_ptr<FunctionLocalState> (*init_cast_local_state_t)(
  CastLocalStateParameters& parameters);

struct CastStatisticsInput {
  CastStatisticsInput(BoundCastInfo& bound_cast_p,
                      const LogicalType& source_type_p,
                      const LogicalType& target_type_p,
                      const BaseStatistics& child_stats_p,
                      optional_ptr<ClientContext> context_p = nullptr);

  //! Replace the execution function while preserving the callback for later
  //! propagation passes
  void SetFunction(cast_function_t new_function);
  optional_ptr<BoundCastData> CastData() const;

  const LogicalType& source_type;
  const LogicalType& target_type;
  const BaseStatistics& child_stats;
  optional_ptr<ClientContext> context;

 private:
  BoundCastInfo& bound_cast;
};

typedef std::unique_ptr<BaseStatistics> (*cast_statistics_t)(
  CastStatisticsInput& input);

struct BoundCastInfo {
  friend struct CastStatisticsInput;

  BoundCastInfo(  // NOLINT: allow explicit cast from cast_function_t
    cast_function_t function,
    std::unique_ptr<BoundCastData> cast_data = nullptr,
    init_cast_local_state_t init_local_state = nullptr);

  bool Cast(Vector& source, Vector& result, idx_t count,
            CastParameters& parameters) const {
    auto all_ok = function(source, result, count, parameters);
    FlatVector::SetSize(result, count);
    return all_ok;
  }

 public:
  BoundCastInfo Copy() const;
  optional_ptr<BoundCastData> GetCastData() const { return cast_data; }
  bool HasInitLocalState() const { return init_local_state; }
  std::unique_ptr<FunctionLocalState> InitLocalState(
    CastLocalStateParameters& parameters) const {
    return init_local_state(parameters);
  }
  bool HasFunction() const { return function; }
  bool UsesFunction(cast_function_t other) const { return function == other; }
  bool IsNopCast() const;
  //! Whether this is the fallback cast used when no cast exists between the
  //! types It throws for any non-NULL value, regardless of the types involved
  bool IsNullCast() const;
  bool Equals(const BoundCastInfo& other) const {
    return function == other.function && statistics == other.statistics;
  }
  bool HasStatisticsCallback() const { return statistics; }
  bool HasSameStatisticsCallback(const BoundCastInfo& other) const {
    return statistics && statistics == other.statistics;
  }
  void SetStatisticsCallback(cast_statistics_t new_statistics) {
    statistics = new_statistics;
  }
  std::unique_ptr<BaseStatistics> PropagateStatistics(
    const LogicalType& source_type, const LogicalType& target_type,
    const BaseStatistics& child_stats,
    optional_ptr<ClientContext> context = nullptr);
  //! Replace the execution function and clear the statistics callback
  void SetFunction(cast_function_t new_function) {
    function = new_function;
    statistics = nullptr;
  }
  bool IsParallelUnsafe() const noexcept { return parallel_unsafe; }
  void SetParallelUnsafe() noexcept { parallel_unsafe = true; }

 private:
  cast_function_t function;
  init_cast_local_state_t init_local_state;
  std::unique_ptr<BoundCastData> cast_data;
  cast_statistics_t statistics = nullptr;
  bool parallel_unsafe = false;
};

struct BindCastInput {
  BindCastInput(CastFunctionSet& function_set, optional_ptr<BindCastInfo> info,
                optional_ptr<ClientContext> context);

  CastFunctionSet& function_set;
  optional_ptr<BindCastInfo> info;
  optional_ptr<ClientContext> context;
  const CastScope* scope = nullptr;
  QueryLocation query_location;
  bool parallel_unsafe = false;

 public:
  BoundCastInfo GetCastFunction(const LogicalType& source,
                                const LogicalType& target);
};

struct DefaultCasts {
  static BoundCastInfo GetDefaultCastFunction(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target);

  static BoundCastInfo Reinterpreting(BoundCastInfo cast);

  static BoundCastInfo StringToListCast(BindCastInput& input,
                                        const LogicalType& target,
                                        char array_delimiter);
  static BoundCastInfo BlobToGeoCast(BindCastInput& input,
                                     const LogicalType& source,
                                     const LogicalType& target);

  static bool NopCast(Vector& source, Vector& result, idx_t count,
                      CastParameters& parameters);
  static bool TryVectorNullCast(Vector& source, Vector& result, idx_t count,
                                CastParameters& parameters);
  static bool ReinterpretCast(Vector& source, Vector& result, idx_t count,
                              CastParameters& parameters);

 private:
  static BoundCastInfo BlobCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo BitCastSwitch(BindCastInput& input,
                                     const LogicalType& source,
                                     const LogicalType& target);
  static BoundCastInfo DateCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo DecimalCastSwitch(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target);
  static BoundCastInfo EnumCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo IntervalCastSwitch(BindCastInput& input,
                                          const LogicalType& source,
                                          const LogicalType& target);
  static BoundCastInfo ListCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo ArrayCastSwitch(BindCastInput& input,
                                       const LogicalType& source,
                                       const LogicalType& target);
  static BoundCastInfo NumericCastSwitch(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target);
  static BoundCastInfo MapCastSwitch(BindCastInput& input,
                                     const LogicalType& source,
                                     const LogicalType& target);
  static BoundCastInfo PointerCastSwitch(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target);
  static BoundCastInfo StringCastSwitch(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);
  static BoundCastInfo StructCastSwitch(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);
  static BoundCastInfo TupleCastSwitch(BindCastInput& input,
                                       const LogicalType& source,
                                       const LogicalType& target);
  static BoundCastInfo TimeCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo TimeNsCastSwitch(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);
  static BoundCastInfo TimeTzCastSwitch(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);
  static BoundCastInfo TimestampCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target);
  static BoundCastInfo TimestampTzCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target);
  static BoundCastInfo TimestampTzNsCastSwitch(BindCastInput& input,
                                               const LogicalType& source,
                                               const LogicalType& target);
  static BoundCastInfo TimestampNsCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target);
  static BoundCastInfo TimestampMsCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target);
  static BoundCastInfo TimestampSecCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target);
  static BoundCastInfo UnionCastSwitch(BindCastInput& input,
                                       const LogicalType& source,
                                       const LogicalType& target);
  static BoundCastInfo VariantCastSwitch(BindCastInput& input,
                                         const LogicalType& source,
                                         const LogicalType& target);
  static BoundCastInfo UUIDCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo GeoCastSwitch(BindCastInput& input,
                                     const LogicalType& source,
                                     const LogicalType& target);
  static BoundCastInfo TypeCastSwitch(BindCastInput& input,
                                      const LogicalType& source,
                                      const LogicalType& target);
  static BoundCastInfo BignumCastSwitch(BindCastInput& input,
                                        const LogicalType& source,
                                        const LogicalType& target);
  static BoundCastInfo ImplicitToUnionCast(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target);
  static BoundCastInfo ImplicitToVariantCast(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target);
};

}  // namespace duckdb

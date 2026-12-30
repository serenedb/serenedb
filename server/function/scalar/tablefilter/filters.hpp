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

#include <limits>
#include <vector>

#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/function/scalar/tablefilter/functions.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

class BaseStatistics;
class Expression;
class PrefixRangeFilter;

struct SelectivityStats {
  enum class FilterStatus : uint8_t {
    ACTIVE,
    PAUSED_DUE_TO_HIGH_SELECTIVITY,
  };

  SelectivityStats(const idx_t n_vectors_to_check,
                   const float selectivity_threshold)
    : n_vectors_to_check(n_vectors_to_check),
      selectivity_threshold(selectivity_threshold) {}

  void Update(idx_t accepted, idx_t processed);
  void FilterChanged();
  bool IsActive() const { return status == FilterStatus::ACTIVE; }
  double GetSelectivity() const;

  //! Configuration
  const idx_t n_vectors_to_check;
  const float selectivity_threshold;
  //! Whether currently paused
  FilterStatus status{FilterStatus::ACTIVE};

  //! For computing selectivity stats
  idx_t tuples_accepted{0};
  idx_t tuples_processed{0};
  idx_t vectors_processed{0};

  //! For increasing pause if filter is not selective enough
  idx_t pause_multiplier{0};
};

enum class SelectivityOptionalFilterType : uint8_t {
  MIN_MAX = 0,
  BF = 1,
  PRF = 3,
  IN_FILTER = 4,
};

void GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType type,
                                   float& selectivity_threshold,
                                   idx_t& n_vectors_to_check);

std::unique_ptr<Expression> CreateOptionalFilterExpression(
  std::unique_ptr<Expression> child_expr, const LogicalType& target_type);
std::unique_ptr<Expression> CreateSelectivityOptionalFilterExpression(
  std::unique_ptr<Expression> child_expr, const LogicalType& target_type,
  float selectivity_threshold, idx_t n_vectors_to_check);
std::unique_ptr<Expression> CreateDynamicFilterExpression(
  std::shared_ptr<DynamicFilterData> filter_data,
  const LogicalType& target_type);
//! Variant that evaluates the dynamic filter on top of a custom input
//! expression (e.g. a cast chain over the raw scan column). The input must
//! return `target_type`. When `input` is nullptr, a BoundReferenceExpression(0)
//! placeholder in `target_type` is used instead.
std::unique_ptr<Expression> CreateDynamicFilterExpression(
  std::shared_ptr<DynamicFilterData> filter_data,
  const LogicalType& target_type, std::unique_ptr<Expression> input);

//! Bind function that prevents user access to internal tablefilter functions
struct TableFilterFunctions {
  static std::unique_ptr<FunctionData> Bind(BindScalarFunctionInput& input);
  static bool IsTableFilterFunction(const Identifier& name);
  static bool IsTableFilterFunction(const BoundScalarFunction& function) {
    return IsTableFilterFunction(function.GetName());
  }
};

//! Runtime bloom-filter state used by join pushdown and internal tablefilter
//! functions. A filter is first built (Initialize, then InsertHashes) and
//! afterwards sealed. Only a sealed filter describes a complete key set, so
//! only a sealed filter may be looked up or handed to a scan.
class BloomFilter {
 public:
  class ReadView {
   public:
    ReadView(const uint64_t* buffer, uint64_t bitmask)
      : buffer(buffer), bitmask(bitmask) {}

    bool LookupOne(hash_t hash) const;
    //! result contains local positions into sel rather than source row ids.
    idx_t LookupHashes(const Vector& hashes,
                       optional_ptr<const SelectionVector> sel,
                       SelectionVector& result, idx_t count) const;

   private:
    const uint64_t* buffer;
    uint64_t bitmask;
  };

  //! Deferred buffers must be cleared through InitializeRange before inserting
  //! any keys.
  enum class Initialization : uint8_t {
    IMMEDIATE,
    DEFERRED,
  };

  //! Cap the bitmap size without reducing its desired bits per key.
  void Initialize(ClientContext& context_p, idx_t number_of_rows,
                  idx_t max_bitmap_bytes = std::numeric_limits<idx_t>::max(),
                  Initialization initialization = Initialization::IMMEDIATE);
  //! Deferred initialization must cover disjoint ranges of [0,total) before
  //! insertion begins.
  void InitializeRange(idx_t begin, idx_t end, idx_t total);

  //! VectorOperations::Hash writes at the source row positions, so the hashes
  //! to insert are the ones sel points at rather than the first count entries
  void InsertHashes(const Vector& hashes_v, const SelectionVector& sel,
                    idx_t count);
  //! Inserts every hash the vector carries
  void InsertHashes(const Vector& hashes_v);

  void InsertOne(hash_t hash);
  //! Folds the filter down to the smallest size that still meets the target
  //! false positive rate, releases excess spare capacity, and marks the filter
  //! complete.
  void Seal(ClientContext& context);

  idx_t GetBitmapSize() const { return num_sectors * sizeof(uint64_t); }
  ReadView GetReadView() const;

  //! Allocation and geometry are configured; only a sealed filter is ready for
  //! lookup.
  bool IsInitialized() const { return initialized; }
  bool IsSealed() const { return sealed; }
  //! Whether the sealed filter still rejects enough for pushing it into a scan
  //! to pay off
  bool IsUseful() const {
    D_ASSERT(sealed);
    return useful;
  }
  bool IsPublished() const { return published; }
  //! Marks the filter as handed to a probe-side consumer: it must stay
  //! immutable afterwards
  void EnsurePublished() {
    D_ASSERT(initialized && sealed);
    if (!published) {
      published = true;
    }
  }

  static idx_t GetNumberOfSectors(idx_t number_of_rows);

 private:
  //! Halves the filter until only new_num_sectors sectors remain. Bit-exact
  //! with a filter that was built at the smaller size from the start.
  void Fold(idx_t new_num_sectors);
  //! Fraction of bits that are set, over the sectors currently in use
  double Density() const;

 private:
  idx_t num_sectors;
  uint64_t bitmask;  // num_sectors - 1 -> used to get the sector offset

  bool initialized = false;
  bool sealed = false;
  bool useful = false;
  bool published = false;
  Initialization initialization = Initialization::IMMEDIATE;
  AllocatedData buf_;
  uint64_t* bf;
};

//! FunctionData for bloom filter internal function
struct BloomFilterFunctionData : public FunctionData {
  BloomFilterFunctionData(std::shared_ptr<const BloomFilter> filter_p,
                          bool filters_null_values_p,
                          const std::string& key_column_name_p,
                          const LogicalType& key_type_p,
                          float selectivity_threshold_p,
                          idx_t n_vectors_to_check_p)
    : filter(std::move(filter_p)),
      filters_null_values(filters_null_values_p),
      selectivity_threshold(selectivity_threshold_p),
      key_column_name(key_column_name_p),
      key_type(key_type_p),
      n_vectors_to_check(n_vectors_to_check_p) {}

  //! Published filters are shared and immutable: the hash table may drop its
  //! own reference at any time
  std::shared_ptr<const BloomFilter> filter;
  bool filters_null_values;
  float selectivity_threshold;
  std::string key_column_name;
  LogicalType key_type;
  idx_t n_vectors_to_check;

  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other) const override;
};

//! Runtime prefix-range filter state used by join pushdown and internal
//! tablefilter functions.
class PrefixRangeFilter {
 public:
  struct BuildState {
    virtual ~BuildState() = default;
  };

  virtual ~PrefixRangeFilter() = default;
  virtual void Initialize(ClientContext& context, idx_t number_of_rows,
                          Value min, Value max, idx_t max_bits) = 0;
  virtual std::unique_ptr<BuildState> InitializeBuildState(
    ClientContext& context) const = 0;
  virtual void InsertKeys(Vector& keys, BuildState& state) const = 0;
  virtual void InsertKeysParallel(Vector& keys, BuildState& state) const = 0;
  //! Consumes a completed state after all writers have finished.
  virtual void MergeBuildState(std::unique_ptr<BuildState> state) = 0;
  virtual idx_t GetBuildStateSize() const = 0;
  //! result_sel contains local positions into sel rather than source row ids.
  virtual idx_t LookupKeys(Vector& keys,
                           optional_ptr<const SelectionVector> sel,
                           SelectionVector& result_sel, idx_t count) const = 0;
  virtual FilterPropagateResult LookupRange(
    const BaseStatistics& stats) const = 0;
  virtual bool IsInitialized() const = 0;
  bool IsPublished() const { return published; }
  void EnsurePublished() {
    D_ASSERT(IsInitialized());
    if (!published) {
      published = true;
    }
  }
  static bool SupportedType(const LogicalType& type) {
    return IntegerTypes::With<string_t>::Contains(type.InternalType());
  }
  static std::unique_ptr<PrefixRangeFilter> CreatePrefixRangeFilter(
    const LogicalType& key_type);
  //! Allocation required for a numeric bitmap with one bit per key; zero if its
  //! word indices would overflow.
  static idx_t ExactBitmapSize(uhugeint_t span);
  static bool TryComputeSpan(const Value& lower_bound, const Value& upper_bound,
                             uhugeint_t& result);

 private:
  bool published = false;
};

//! FunctionData for prefix range internal function
struct PrefixRangeFunctionData : public FunctionData {
  PrefixRangeFunctionData(optional_ptr<PrefixRangeFilter> filter_p,
                          bool filters_null_values_p,
                          const std::string& key_column_name_p,
                          const LogicalType& key_type_p,
                          float selectivity_threshold_p,
                          idx_t n_vectors_to_check_p)
    : filter(filter_p),
      filters_null_values(filters_null_values_p),
      selectivity_threshold(selectivity_threshold_p),
      key_column_name(key_column_name_p),
      key_type(key_type_p),
      n_vectors_to_check(n_vectors_to_check_p) {}

  optional_ptr<PrefixRangeFilter> filter;
  bool filters_null_values;
  float selectivity_threshold;
  std::string key_column_name;
  LogicalType key_type;
  idx_t n_vectors_to_check;

  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other) const override;
};

//! FunctionData for dynamic filter internal function
struct DynamicFilterFunctionData : public FunctionData {
  explicit DynamicFilterFunctionData(
    std::shared_ptr<DynamicFilterData> filter_data_p)
    : filter_data(std::move(filter_data_p)) {}

  std::shared_ptr<DynamicFilterData> filter_data;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<DynamicFilterFunctionData>(filter_data);
  }
  bool Equals(const FunctionData& other) const override;
};

//! FunctionData for optional filter internal function (always returns TRUE,
//! used for statistics only)
struct OptionalFilterFunctionData : public FunctionData {
  //! The child filter expression, used for CheckStatistics via
  //! FilterPruneCallback
  std::unique_ptr<Expression> child_filter_expr;

  explicit OptionalFilterFunctionData(
    std::unique_ptr<Expression> child_filter_expr_p)
    : child_filter_expr(std::move(child_filter_expr_p)) {}

  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other) const override;
};

//! FunctionData for selectivity-optional filter internal function
struct SelectivityOptionalFilterFunctionData : public FunctionData {
  //! The child filter expression, executed only while it remains selective
  //! enough
  std::unique_ptr<Expression> child_filter_expr;
  float selectivity_threshold;
  idx_t n_vectors_to_check;

  SelectivityOptionalFilterFunctionData(
    std::unique_ptr<Expression> child_filter_expr_p,
    float selectivity_threshold_p, idx_t n_vectors_to_check_p)
    : child_filter_expr(std::move(child_filter_expr_p)),
      selectivity_threshold(selectivity_threshold_p),
      n_vectors_to_check(n_vectors_to_check_p) {}

  std::unique_ptr<FunctionData> Copy() const override;
  bool Equals(const FunctionData& other) const override;
};

//! Factory for bloom filter internal function
struct BloomFilterScalarFun : public TableFilterBloomFilterFun {
  using TableFilterBloomFilterFun::GetFunction;
  static constexpr const char* NAME = TableFilterBloomFilterFun::Name;
  static ScalarFunction GetFunction(const LogicalType& input_type);
  static FilterPropagateResult FilterPrune(
    const FunctionStatisticsPruneInput& input);
  static std::string ToString(std::string_view column_name,
                              std::string_view key_column_name) {
    return absl::StrCat(column_name, " IN BF(", key_column_name, ")");
  }
};

//! Factory for prefix range internal function
struct PrefixRangeScalarFun : public TableFilterPrefixRangeFun {
  using TableFilterPrefixRangeFun::GetFunction;
  static constexpr const char* NAME = TableFilterPrefixRangeFun::Name;
  static ScalarFunction GetFunction(const LogicalType& input_type);
  static FilterPropagateResult FilterPrune(
    const FunctionStatisticsPruneInput& input);
  static std::string ToString(std::string_view column_name,
                              std::string_view key_column_name) {
    return absl::StrCat(column_name, " IN PRF(", key_column_name, ")");
  }
};

//! Factory for dynamic filter internal function
struct DynamicFilterScalarFun : public TableFilterDynamicFun {
  using TableFilterDynamicFun::GetFunction;
  static constexpr const char* NAME = TableFilterDynamicFun::Name;
  static ScalarFunction GetFunction(const LogicalType& input_type);
  static FilterPropagateResult FilterPrune(
    const FunctionStatisticsPruneInput& input);
  static std::string ToString(
    const std::string& column_name,
    optional_ptr<const DynamicFilterData> filter_data);
};

//! Factory for optional filter internal function (always returns TRUE)
struct OptionalFilterScalarFun : public TableFilterOptionalFun {
  using TableFilterOptionalFun::GetFunction;
  static constexpr const char* NAME = TableFilterOptionalFun::Name;
  static ScalarFunction GetFunction(const LogicalType& input_type);
  static FilterPropagateResult FilterPrune(
    const FunctionStatisticsPruneInput& input);
  static std::string ToString(const std::string& child_filter_string);
};

//! Factory for selectivity-optional filter internal function
struct SelectivityOptionalFilterScalarFun
  : public TableFilterSelectivityOptionalFun {
  using TableFilterSelectivityOptionalFun::GetFunction;
  static constexpr const char* NAME = TableFilterSelectivityOptionalFun::Name;
  static ScalarFunction GetFunction(const LogicalType& input_type);
  static FilterPropagateResult FilterPrune(
    const FunctionStatisticsPruneInput& input);
  static std::string ToString(const std::string& child_filter_string);
};

}  // namespace duckdb

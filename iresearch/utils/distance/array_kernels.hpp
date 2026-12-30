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

#include <algorithm>
#include <cmath>
#include <type_traits>

#include "iresearch/utils/distance/vector_kernels.hpp"
#include "iresearch/utils/typedefs.hpp"

#if defined(__clang__)
#define DUCKDB_REASSOCIATE_LOOP \
  _Pragma("clang fp reassociate(on) contract(fast)")
#else
#define DUCKDB_REASSOCIATE_LOOP
#endif

namespace duckdb {

//-------------------------------------------------------------------------
// Folding Operations
//-------------------------------------------------------------------------
struct InnerProductOp {
  static constexpr bool ALLOW_EMPTY = true;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    if constexpr (std::is_same_v<TYPE, float>) {
      return irs::InnerProduct(lhs_data, rhs_data, count);
    } else {
      DUCKDB_REASSOCIATE_LOOP
      TYPE result = 0;

      auto lhs_ptr = lhs_data;
      auto rhs_ptr = rhs_data;

      for (idx_t i = 0; i < count; i++) {
        const auto x = *lhs_ptr++;
        const auto y = *rhs_ptr++;
        result += x * y;
      }

      return result;
    }
  }
};

[[noreturn]] void ThrowMaxSimNullDocument();
void MaxSimAccumulate(const float* query, idx_t query_count, const float* doc,
                      idx_t doc_count, idx_t dim, float* best);
void MaxSimAccumulate(const double* query, idx_t query_count, const double* doc,
                      idx_t doc_count, idx_t dim, double* best);
float MaxSimSum(const float* best, idx_t count);
double MaxSimSum(const double* best, idx_t count);

struct NegativeInnerProductOp {
  static constexpr bool ALLOW_EMPTY = true;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    return -InnerProductOp::Operation(lhs_data, rhs_data, count);
  }
};

struct CosineSimilarityOp {
  static constexpr bool ALLOW_EMPTY = false;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    if constexpr (std::is_same_v<TYPE, float>) {
      return irs::CosineSimilarity(lhs_data, rhs_data, count);
    } else {
      DUCKDB_REASSOCIATE_LOOP
      TYPE distance = 0;
      TYPE norm_l = 0;
      TYPE norm_r = 0;
      for (idx_t i = 0; i < count; i++) {
        const auto x = lhs_data[i];
        const auto y = rhs_data[i];
        distance += x * y;
        norm_l += x * x;
        norm_r += y * y;
      }
      return irs::CosineFromSums(distance, norm_l, norm_r);
    }
  }
};

struct CosineDistanceOp {
  static constexpr bool ALLOW_EMPTY = false;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    return static_cast<TYPE>(1.0) -
           CosineSimilarityOp::Operation(lhs_data, rhs_data, count);
  }
};

struct DistanceSquaredOp {
  static constexpr bool ALLOW_EMPTY = true;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    if constexpr (std::is_same_v<TYPE, float>) {
      return irs::L2Sqr(lhs_data, rhs_data, count);
    } else {
      DUCKDB_REASSOCIATE_LOOP
      TYPE distance = 0;

      auto l_ptr = lhs_data;
      auto r_ptr = rhs_data;

      for (idx_t i = 0; i < count; i++) {
        const auto x = *l_ptr++;
        const auto y = *r_ptr++;
        const auto diff = x - y;
        distance += diff * diff;
      }

      return distance;
    }
  }
};

struct DistanceOp {
  static constexpr bool ALLOW_EMPTY = true;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    return std::sqrt(DistanceSquaredOp::Operation(lhs_data, rhs_data, count));
  }
};

struct L1DistanceOp {
  static constexpr bool ALLOW_EMPTY = true;

  template<typename TYPE>
  static TYPE Operation(const TYPE* lhs_data, const TYPE* rhs_data,
                        const idx_t count) {
    if constexpr (std::is_same_v<TYPE, float>) {
      return irs::L1Distance(lhs_data, rhs_data, count);
    } else {
      DUCKDB_REASSOCIATE_LOOP
      TYPE distance = 0;
      for (idx_t i = 0; i < count; i++) {
        distance += std::abs(lhs_data[i] - rhs_data[i]);
      }
      return distance;
    }
  }
};

struct L1NormOp {
  template<typename TYPE>
  static TYPE Operation(const TYPE* data, const idx_t count) {
    DUCKDB_REASSOCIATE_LOOP
    TYPE norm = 0;
    for (idx_t i = 0; i < count; i++) {
      norm += std::abs(data[i]);
    }
    return norm;
  }
};

struct NormSquaredOp {
  template<typename TYPE>
  static TYPE Operation(const TYPE* data, const idx_t count) {
    if constexpr (std::is_same_v<TYPE, float>) {
      return irs::NormL2Sqr(data, count);
    } else {
      DUCKDB_REASSOCIATE_LOOP
      TYPE norm = 0;
      for (idx_t i = 0; i < count; i++) {
        norm += data[i] * data[i];
      }
      return norm;
    }
  }
};

struct L2NormOp {
  template<typename TYPE>
  static TYPE Operation(const TYPE* data, const idx_t count) {
    return std::sqrt(NormSquaredOp::Operation(data, count));
  }
};

template<typename NORM>
struct NormalizeOp {
  template<typename TYPE>
  static void Operation(const TYPE* data, TYPE* result, const idx_t count) {
    const auto norm = NORM::Operation(data, count);
    if (norm == 0) {
      for (idx_t i = 0; i < count; i++) {
        result[i] = 0;
      }
      return;
    }
    const auto inverse = static_cast<TYPE>(1) / norm;
    for (idx_t i = 0; i < count; i++) {
      result[i] = data[i] * inverse;
    }
  }
};

using L1NormalizeOp = NormalizeOp<L1NormOp>;
using L2NormalizeOp = NormalizeOp<L2NormOp>;

}  // namespace duckdb

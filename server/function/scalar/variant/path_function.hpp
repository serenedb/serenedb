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

#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/scalar/variant/bind_data.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct VariantPathFunction {
  //! Provides unified construction of path based processing functions.
  static ScalarFunctionSet CreateFunctionSet(
    const Identifier& name, const scalar_function_t& function,
    const LogicalType& return_type, bool path_optional = true,
    init_local_state_t init_state = nullptr);

  //! Executes scalar VARIANT functions that accept an optional constant path
  //! argument. The function may be called as f(VARIANT), f(VARIANT, VARCHAR) or
  //! f(VARIANT, VARCHAR[]). The callback `write_fn` writes the result for one
  //! row.
  template<typename RESULT_TYPE, typename WRITE_FUNCTION>
  static void Execute(DataChunk& input, const ExpressionState& state,
                      Vector& result, const WRITE_FUNCTION& write_fn) {
    D_ASSERT(input.ColumnCount() == 1 || input.ColumnCount() == 2);
    const auto count = input.size();
    const auto& variant_vec = input.data[0];

    if (input.ColumnCount() == 2) {
      const auto& path = input.data[1];
      D_ASSERT(path.GetVectorType() == VectorType::CONSTANT_VECTOR);
      (void)path;
    }

    auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
    auto& info = downCast<VariantPathBindData>(*func_expr.BindInfo());
    auto n_columns = input.ColumnCount();

    if (n_columns == 1) {
      ExecuteUnary<RESULT_TYPE>(variant_vec, {}, result, count, write_fn);
      return;
    }

    D_ASSERT(n_columns == 2);
    const auto& path_type_id = input.data[1].GetType().id();

    if (path_type_id == LogicalTypeId::VARCHAR) {
      ExecuteUnary<RESULT_TYPE>(variant_vec, info.paths[0], result, count,
                                write_fn);
      return;
    }
    if (path_type_id == LogicalTypeId::LIST) {
      ExecuteMany<RESULT_TYPE>(variant_vec, info.paths, result, count,
                               write_fn);
      return;
    }
  }

 private:
  //! Executes a single path and writes RESULT_TYPE per input row.
  template<typename RESULT_TYPE, typename WRITE_FUNCTION>
  static void ExecuteUnary(const Vector& input,
                           std::span<const VariantPathComponent> path,
                           Vector& result, const idx_t count,
                           const WRITE_FUNCTION& write_fn) {
    const VectorIterator<VectorVariantType> variants(input);

    result.Initialize(VectorDataInitialization::UNINITIALIZED, count);
    auto row_writer = FlatVector::Writer<RESULT_TYPE>(result, count);

    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      if (!variants.RowIsValid(row_idx)) {
        row_writer.WriteNull();
        continue;
      }

      write_fn(ResolvePath(variants[row_idx], path), row_writer);
    }
  }

  //! Executes a list of paths and writes LIST<RESULT_TYPE> per input row.
  template<typename RESULT_TYPE, typename WRITE_FUNCTION>
  static void ExecuteMany(
    const Vector& input,
    std::span<const std::vector<VariantPathComponent>> paths, Vector& result,
    const idx_t count, const WRITE_FUNCTION& write_fn) {
    const VectorIterator<VectorVariantType> variants(input);

    result.Initialize(VectorDataInitialization::UNINITIALIZED, count);
    auto result_writer =
      FlatVector::Writer<VectorListType<RESULT_TYPE>>(result, count);

    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      if (!variants.RowIsValid(row_idx)) {
        result_writer.WriteNull();
        continue;
      }

      auto row_writer = result_writer.WriteList(paths.size());
      const auto variant = variants[row_idx];

      idx_t path_idx = 0;
      for (auto& path_writer : row_writer) {
        write_fn(ResolvePath(variant, paths[path_idx]), path_writer);
        path_idx++;
      }
    }
  }

  //! Walks the VARIANT using a path, which may be either (partially) shredded
  //! or unshredded. Returns nullopt if the path is missing in the VARIANT, and
  //! the present value with VariantNode otherwise.
  static std::optional<VariantNode> ResolvePath(
    VariantNode node, std::span<const VariantPathComponent> path) {
    for (const auto& component : path) {
      if (component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Path indexes are not supported for this function"));
      }
      if (node.IsNull() || node.IsMissing()) {
        return {};
      }

      if (node.GetTypeId() != VariantLogicalType::OBJECT) {
        return {};
      }

      bool found = false;
      for (const auto& [key, value] : node.GetObjectChildren()) {
        if (key == component.key) {
          node = value;
          found = true;
          break;
        }
      }

      if (!found) {
        return {};
      }
    }

    return node;
  }
};

}  // namespace duckdb

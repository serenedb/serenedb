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

#include <tuple>

#include "server/function/window/index_sort.hpp"
#include "server/function/window/merge_sort_tree.hpp"

namespace duckdb {

class WindowMergeSortTree : public WindowIndexSort {
 protected:
  template<typename F>
  IRS_FORCE_INLINE decltype(auto) ResolveTree(this auto& self, F&& f) {
    return self.ResolveIndex(
      [&]<typename E> IRS_FORCE_INLINE -> decltype(auto) {
        return f(std::get<MergeSortTree<E, E>>(self.trees));
      });
  }

 public:
  using WindowIndexSort::WindowIndexSort;

  void Build(ExecutionContext& context, InterruptState& interrupt) {
    Finalize(context, interrupt);
    ResolveTree([&](auto& tree) { tree.Build(context.client); });
  }

 protected:
  void Allocate(const idx_t count) override {
    ResolveTree([&](auto& tree) { tree.Allocate(count, threads); });
  }

 private:
  // Merge sort trees for various sizes
  // Smaller is probably not worth the effort.
  std::tuple<MergeSortTree<uint32_t, uint32_t>,
             MergeSortTree<uint64_t, uint64_t>>
    trees;
};

}  // namespace duckdb

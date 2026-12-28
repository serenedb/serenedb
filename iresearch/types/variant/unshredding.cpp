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

#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

void VariantUtils::UnshredVariantData(Vector& input, Vector& output,
                                      idx_t count) {
  D_ASSERT(input.GetType().id() == LogicalTypeId::STRUCT);
  auto& child_vectors = StructVector::GetEntries(input);
  D_ASSERT(child_vectors.size() == 2);

  auto& unshredded = child_vectors[0];
  auto& shredded = child_vectors[1];

  //! Traverse the (shredded) variant directly through the iterator and encode
  //! it into the canonical unshredded layout - no intermediate
  //! vector<VariantValue> materialization is required.
  VariantIterator state(unshredded, shredded);
  ToVariant(state, count, output);
}

}  // namespace duckdb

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

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class DestroyBufferUpon : uint8_t {
  BLOCK = 0,     //! Destroy the data buffer upon destroying the associated
                 //! BlockHandle (block can be evicted)
  EVICTION = 1,  //! Destroy the data buffer upon eviction to storage (destroy
                 //! instead of evict)
  UNPIN = 2,  //! Destroy the data buffer upon unpin (destroyed immediately, not
              //! added to eviction queue)
  KEEP_COPY = 3,  //! Keep a copy of the data buffer in a temporary file upon
                  //! eviction while the copies have room, destroy it otherwise;
                  //! the copy outlives reloads, as the buffer never changes
};

}  // namespace duckdb

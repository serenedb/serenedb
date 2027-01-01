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

#include "iresearch/utils/constants.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

//! The rows of one input of a positional join: they are given out in pieces of
//! any size, and NULLs follow the last one
class PositionalRows {
 public:
  //! The number of rows left in the chunk, which `fetch` fills when it has
  //! none: 0 after the last row
  template<typename F>
  idx_t Refill(F&& fetch) {
    if (_offset < _count) {
      return _count - _offset;
    }
    _offset = 0;
    if (_exhausted) {
      return 0;
    }
    source.Reset();
    fetch(source);
    _count = source.size();
    if (_count == 0) {
      source.Reset();
      for (auto& column : source.data) {
        ConstantVector::SetNull(column, count_t(STANDARD_VECTOR_SIZE));
      }
      _exhausted = true;
    }
    return _count;
  }

  //! Gives `count` rows, starting with the ones of the last Refill
  template<typename F>
  void Give(DataChunk& output, idx_t count, idx_t first_column, F&& fetch) {
    if (_offset == 0 && (_count >= count || _exhausted)) {
      // Fast track: aligned and has enough data
      for (idx_t i = 0; i < source.ColumnCount(); ++i) {
        output.data[first_column + i].Reference(source.data[i]);
      }
      _offset = count;
      return;
    }
    for (idx_t given = 0; given < count;) {
      const auto left = count - given;
      const auto piece = _exhausted ? left : std::min(left, _count - _offset);
      for (idx_t i = 0; i < source.ColumnCount(); ++i) {
        VectorOperations::Copy(source.data[i], output.data[first_column + i],
                               _offset + piece, _offset, given);
      }
      given += piece;
      _offset += piece;
      Refill(fetch);
    }
  }

  DataChunk source;

 private:
  //! Not the size of the chunk: its columns are shared with the outputs
  idx_t _count = 0;
  idx_t _offset = 0;
  bool _exhausted = false;
};

}  // namespace duckdb

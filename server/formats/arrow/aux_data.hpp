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

#include "iresearch/vector/buffer.hpp"
#include "server/formats/arrow/wrapper.hpp"

namespace duckdb {

struct ArrowAuxiliaryData : public AuxiliaryDataHolder {
  explicit ArrowAuxiliaryData(std::shared_ptr<ArrowArrayWrapper> arrow_array_p)
    : arrow_array(std::move(arrow_array_p)) {}
  ~ArrowAuxiliaryData() override = default;

  std::shared_ptr<ArrowArrayWrapper> arrow_array;
};

}  // namespace duckdb

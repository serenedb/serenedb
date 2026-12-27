////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/arrow/ipc/stream_factory.hpp"
#include "iresearch/function/table/arrow.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace ext_arrow {

//! Our FunctionData is the same as the ArrowScanFunctionData, which keeps the
//! ArrowIPCStreamFactory alive, with typed access to it
struct ArrowIPCFunctionData : public ArrowScanFunctionData {
  explicit ArrowIPCFunctionData(std::shared_ptr<ArrowIPCStreamFactory> factory)
    : ArrowScanFunctionData(std::move(factory)) {}

  ArrowIPCStreamFactory& IPCFactory() const {
    return downCast<ArrowIPCStreamFactory>(*factory);
  }
};

}  // namespace ext_arrow
}  // namespace duckdb

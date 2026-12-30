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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/arrow/ipc/stream_factory.hpp"
#include "server/formats/arrow/scan.hpp"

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

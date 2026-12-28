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

#include "iresearch/utils/typedefs.hpp"

namespace duckdb {
namespace ext_arrow {

// Files start with the magic padded to eight bytes and end with the bare magic
constexpr char kArrowIPCFileMagic[] = "ARROW1\0";
constexpr idx_t kArrowIPCFileMagicSize = 6;
constexpr idx_t kArrowIPCFileHeaderSize = 8;
static_assert(sizeof(kArrowIPCFileMagic) == kArrowIPCFileHeaderSize,
              "padded magic must be eight bytes");
// A file ends with the footer size as an int32 and then the bare magic
constexpr idx_t kArrowIPCFileFooterTailSize =
  sizeof(int32_t) + kArrowIPCFileMagicSize;

}  // namespace ext_arrow
}  // namespace duckdb

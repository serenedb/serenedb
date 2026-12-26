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

#include <string>

#include "iresearch/common/enums/arrow_format_version.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

class ClientContext;

struct ClientProperties {
  std::string time_zone = "UTC";
  ArrowOffsetSize arrow_offset_size = ArrowOffsetSize::REGULAR;
  bool arrow_use_list_view = false;
  bool arrow_lossless_conversion = false;
  ArrowFormatVersion arrow_output_version = ArrowFormatVersion::V1_0;
  optional_ptr<ClientContext> client_context;
};

}  // namespace duckdb

////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <span>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"

namespace duckdb {

void CsvWriteHeader(CsvQuoting quoting, char delimiter,
                    const std::vector<bool>& force_quote,
                    std::span<const Identifier> names, message::Writer& writer);

}  // namespace duckdb

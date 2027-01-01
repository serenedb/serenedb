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

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace irs::utf8_utils {

// Display columns, terminal color sequences (ESC [ ... m) not counted.
size_t VisibleWidth(std::string_view text);
std::string_view CutToWidth(std::string_view text, size_t width);
std::string TruncateToWidth(std::string_view text, size_t width);
std::vector<std::string> WordWrap(std::string_view text, size_t width);

}  // namespace irs::utf8_utils

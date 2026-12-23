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

#include <functional>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

template <typename Names, typename NameOf = std::identity>
optional_idx FindName(const Names &names, const auto &name, NameCase rule, NameOf &&name_of = {}) {
	for (const auto pass : NamePasses(rule)) {
		for (idx_t i = 0; i < names.size(); i++) {
			if (SameName(std::invoke(name_of, names[i]), name, pass)) {
				return i;
			}
		}
	}
	return optional_idx();
}

} // namespace duckdb

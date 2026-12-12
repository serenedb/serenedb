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

#include "iresearch/common/types.hpp"
#include "iresearch/common/vector.hpp"

#include <utility>

namespace duckdb {

struct LoserTree {
	vector<idx_t> losers;
	idx_t winner = 0;
};

template <class BEFORE>
void BuildLoserTree(LoserTree &tree, idx_t runs, BEFORE &&before) {
	tree.losers.resize(runs);
	const auto build = [&](this const auto &self, idx_t node) -> idx_t {
		if (node >= runs) {
			return node - runs;
		}
		const auto left = self(2 * node);
		const auto right = self(2 * node + 1);
		if (before(right, left)) {
			tree.losers[node] = left;
			return right;
		}
		tree.losers[node] = right;
		return left;
	};
	tree.winner = build(1);
}

template <class BEFORE>
void ReplayLoserTree(LoserTree &tree, BEFORE &&before) {
	auto current = tree.winner;
	for (auto node = (tree.losers.size() + current) / 2; node != 0; node /= 2) {
		if (before(tree.losers[node], current)) {
			std::swap(tree.losers[node], current);
		}
	}
	tree.winner = current;
}

} // namespace duckdb

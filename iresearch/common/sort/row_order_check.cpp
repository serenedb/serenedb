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

#include "iresearch/common/sorting/row_order_check.hpp"

#include <algorithm>

namespace duckdb {

RowOrderCheck::RowOrderCheck(std::span<const LogicalType> types, std::span<const OrderModifiers> modifiers,
                             std::span<const column_t> columns_p, const idx_t partition_keys_p)
    : columns(columns_p.begin(), columns_p.end()), partition_keys(partition_keys_p),
      keys(types, modifiers, 0, irs::KeyColumns::TextOwner::Caller) {
	key_values.InitializeEmpty(types);
}

void RowOrderCheck::Add(const DataChunk &rows) {
	for (idx_t i = 0; i < columns.size(); ++i) {
		key_values.data[i].Reference(rows.data[columns[i]]);
	}
	key_values.SetChildCardinality(rows.size());
	keys.Append(key_values);

	const auto compared = keys.Rows();
	pairs = compared ? compared - 1 : 0;
	std::fill_n(steps.begin(), pairs, int8_t(0));
	keys.VisitParts([&](const auto &part, const idx_t column) {
		if (!HasPeers()) {
			return;
		}
		const auto step = column < partition_keys ? PARTITION_STEP : ORDER_STEP;
		if (part.is_text) {
			AddSteps(part, step);
		} else {
			AddSteps(part.source.words, step);
		}
	});

	uint32_t counts[4] {};
	for (idx_t i = 0; i < pairs; ++i) {
		counts[0] += steps[i] == -PARTITION_STEP;
		counts[1] += steps[i] == PARTITION_STEP;
		counts[2] += steps[i] == -ORDER_STEP;
		counts[3] += steps[i] == ORDER_STEP;
	}
	partitions = {counts[0], counts[1]};
	orders = {counts[2], counts[3]};
}

bool RowOrderCheck::HasPeers() const {
	uint8_t has_peers = 0;
	for (idx_t i = 0; i < pairs; ++i) {
		has_peers |= steps[i] == 0;
	}
	return has_peers != 0;
}

void RowOrderCheck::AddSteps(const uint64_t *words, const int8_t step) {
	const auto count = pairs;
	auto *IRS_RESTRICT const known = steps.data();
	for (idx_t i = 0; i < count; ++i) {
		const auto found = static_cast<int8_t>(((words[i] > words[i + 1]) - (words[i] < words[i + 1])) * step);
		known[i] = known[i] ? known[i] : found;
	}
}

void RowOrderCheck::AddSteps(const irs::ordering::KeyPart<irs::KeyArrays::Source> &text, const int8_t step) {
	const auto texts = text.source.texts;
	const auto nulls = text.source.nulls;
	for (idx_t i = 0; i < pairs; ++i) {
		if (steps[i]) {
			continue;
		}
		const bool before_is_null = nulls && nulls[i];
		const bool after_is_null = nulls && nulls[i + 1];
		if (before_is_null || after_is_null) {
			if (before_is_null != after_is_null) {
				steps[i] = before_is_null == text.nulls_first ? -step : step;
			}
			continue;
		}
		const auto order = texts[i].AsView().compare(texts[i + 1].AsView());
		if (order) {
			steps[i] = (order > 0) == (text.flip == 0) ? step : -step;
		}
	}
}

idx_t RowOrderCheck::BreakBegin(const bool flips_partitions) const {
	const int8_t partition_down = flips_partitions ? -PARTITION_STEP : PARTITION_STEP;
	idx_t begin = 1;
	while (steps[begin - 1] != partition_down && steps[begin - 1] != ORDER_STEP) {
		++begin;
		D_ASSERT(begin <= pairs);
	}
	return begin;
}

idx_t RowOrderCheck::FirstKeyEnd() const {
	idx_t end = 1;
	while (IsPeer(end)) {
		++end;
		D_ASSERT(end <= pairs);
	}
	return end;
}

idx_t RowOrderCheck::LastKeyBegin() const {
	auto begin = pairs;
	while (begin && IsPeer(begin)) {
		--begin;
	}
	return begin;
}

} // namespace duckdb

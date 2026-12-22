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

#include "iresearch/common/sorting/sort.hpp"
#include "iresearch/function/window/window_collection.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/utils/dispatch.hpp"

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

namespace duckdb {

class WindowIndexSort {
public:
	class Local {
	public:
		Local(ExecutionContext &context, WindowIndexSort &index_sort);

		void Sink(ExecutionContext &context, DataChunk &chunk, idx_t row_idx, optional_ptr<SelectionVector> filter_sel,
		          idx_t filtered, InterruptState &interrupt);

	private:
		WindowIndexSort &index_sort;
		LocalSinkState &sink;
		DataChunk sort_chunk;
	};

	WindowIndexSort(ClientContext &client, const std::vector<BoundOrderByNode> &orders, std::vector<column_t> order_idx,
	                idx_t count, bool unique = false);
	virtual ~WindowIndexSort() = default;

	void Finalize(ExecutionContext &context, InterruptState &interrupt);

	template <typename F>
	decltype(auto) ResolveIndex(F &&f) const {
		return irs::Resolve(narrow, [&]<bool NARROW> IRS_FORCE_INLINE -> decltype(auto) {
			return f.template operator()<std::conditional_t<NARROW, uint32_t, uint64_t>>();
		});
	}

protected:
	virtual void Allocate(idx_t count) = 0;
	virtual void BuildBlocks(idx_t begin, idx_t end) = 0;
	virtual void Finish() {
	}

	column_t IndexColumn() const {
		return types.size() - 1;
	}

	template <typename T, typename E>
	void CopyColumn(const column_t column, const idx_t begin, const idx_t end, E *target) const {
		WindowCollectionChunkScanner scanner(*sorted, {column}, begin);
		target += scanner.Scanned();
		for (auto block = begin; block < end; ++block) {
			scanner.Scan();
			target = absl::c_copy(std::span {FlatVector::GetData<T>(scanner.chunk.data[0]), scanner.chunk.size()}, target);
		}
	}

	std::vector<column_t> columns;
	std::vector<column_t> key_columns;
	const std::vector<column_t> order_idx;
	std::unique_ptr<ColumnDataCollection> sorted;

private:
	enum Step : uint8_t { COMBINE, SORT, MATERIALIZE, COLLECT, BUILD, FINISH, STEPS };

	LocalSinkState &AddSink(ExecutionContext &context);

	const bool narrow;
	std::vector<LogicalType> types;
	std::unique_ptr<Sort> sort;
	std::unique_ptr<GlobalSinkState> global_sink;
	std::unique_ptr<GlobalSourceState> source;
	absl::Mutex lock;
	std::vector<std::unique_ptr<LocalSinkState>> sinks;
	SharedSteps steps {STEPS};
};

} // namespace duckdb

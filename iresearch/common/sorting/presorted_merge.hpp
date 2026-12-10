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

#include "iresearch/common/helper.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/function/create_sort_key.hpp"

#include <functional>

namespace duckdb {

class PresortedMergeReader {
public:
	virtual ~PresortedMergeReader() = default;

	virtual void Read(idx_t begin, idx_t count, DataChunk &keys) = 0;
};

class PresortedMergeInput {
public:
	virtual ~PresortedMergeInput() = default;

	virtual idx_t Count() const = 0;
	virtual unique_ptr<PresortedMergeReader> CreateReader() const = 0;
};

struct PresortedRun {
	idx_t input;
	idx_t begin;
	idx_t count;
};

class PresortedMergeState {
public:
	virtual ~PresortedMergeState() = default;

	bool Done() const {
		return done;
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

protected:
	bool done = false;
};

class PresortedPartitionState {
public:
	virtual ~PresortedPartitionState() = default;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
};

class PresortedMerge {
public:
	PresortedMerge(vector<LogicalType> key_types, vector<OrderModifiers> modifiers,
	               vector<shared_ptr<PresortedMergeInput>> inputs);
	explicit PresortedMerge(vector<shared_ptr<PresortedMergeInput>> inputs);
	~PresortedMerge();

	PresortedMerge(const PresortedMerge &) = delete;
	PresortedMerge &operator=(const PresortedMerge &) = delete;

	void Partition(idx_t max_partitions, bool keep_equal_keys = false);
	unique_ptr<PresortedPartitionState> BeginPartition(idx_t max_partitions, bool keep_equal_keys = false) const;
	void Sample(PresortedPartitionState &state, idx_t input) const;
	void Split(PresortedPartitionState &state) const;
	void Locate(PresortedPartitionState &state, idx_t input) const;
	void EndPartition(PresortedPartitionState &state);
	idx_t PartitionCount() const;
	idx_t PartitionBegin(idx_t partition, idx_t input) const;
	unique_ptr<PresortedMergeState> BeginMerge(idx_t partition) const;
	bool Merge(PresortedMergeState &state, vector<PresortedRun> &runs, idx_t max_runs,
	           const std::function<bool()> &proceed, optional_idx &unsorted_input) const;

private:
	vector<LogicalType> key_types;
	vector<OrderModifiers> modifiers;
	vector<shared_ptr<PresortedMergeInput>> inputs;
	vector<vector<idx_t>> bounds;
	bool byte_keys = false;
};

} // namespace duckdb

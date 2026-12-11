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
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/function/create_sort_key.hpp"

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

class PresortedKeyEncoder {
public:
	PresortedKeyEncoder(const vector<LogicalType> &types, const vector<OrderModifiers> &modifiers);

	unique_ptr<Vector> Load(PresortedMergeReader &reader, idx_t begin, idx_t count);
	string Encode(PresortedMergeReader &reader, idx_t row);

private:
	const vector<OrderModifiers> &modifiers;
	DataChunk chunk;
};

struct PresortedKeyRow {
	string key;
	idx_t input;
	idx_t row;
};

struct PresortedPartitionState {
	idx_t max_partitions;
	bool sampling;
	vector<unique_ptr<PresortedMergeReader>> readers;
	vector<vector<PresortedKeyRow>> sampled;
	vector<reference<const PresortedKeyRow>> splits;
	vector<vector<idx_t>> located;
};

struct PresortedCursor {
	idx_t input;
	idx_t next;
	idx_t end;
	unique_ptr<PresortedMergeReader> reader;
	unique_ptr<Vector> keys;
	const string_t *data = nullptr;
	idx_t window_begin = 0;
	idx_t size = 0;
	idx_t at = 0;
	bool done = false;

	const string_t &Head() const {
		return data[at];
	}
	idx_t HeadRow() const {
		return window_begin + at;
	}
	idx_t WindowEnd() const {
		return window_begin + size;
	}
};

class PresortedMergeState {
public:
	PresortedMergeState(vector<PresortedCursor> cursors, const vector<LogicalType> &types,
	                    const vector<OrderModifiers> &modifiers);

	bool Done() const {
		return done;
	}

	void Merge(vector<PresortedRun> &runs, idx_t max_runs);

private:
	void Load(PresortedCursor &cursor);
	void Advance(PresortedCursor &cursor, idx_t end);
	bool HeadBefore(idx_t a, idx_t b) const;
	idx_t Build(idx_t node);
	void Replay();
	idx_t RunnerUp() const;
	idx_t RunEnd(PresortedCursor &cursor, idx_t rival);

	vector<PresortedCursor> cursors;
	PresortedKeyEncoder encoder;
	vector<idx_t> losers;
	idx_t winner = 0;
	idx_t last = 0;
	bool started = false;
	bool done;
};

class PresortedMerge {
public:
	PresortedMerge(vector<LogicalType> key_types, vector<OrderModifiers> modifiers,
	               vector<shared_ptr<PresortedMergeInput>> inputs);

	PresortedMerge(const PresortedMerge &) = delete;
	PresortedMerge &operator=(const PresortedMerge &) = delete;

	PresortedPartitionState BeginPartition(idx_t max_partitions) const;
	void Sample(PresortedPartitionState &state, idx_t input) const;
	void Split(PresortedPartitionState &state) const;
	void Locate(PresortedPartitionState &state, idx_t input) const;
	void EndPartition(PresortedPartitionState &state);
	idx_t PartitionCount() const;
	idx_t PartitionBegin(idx_t partition, idx_t input) const;
	PresortedMergeState BeginMerge(idx_t partition) const;

private:
	vector<LogicalType> key_types;
	vector<OrderModifiers> modifiers;
	vector<shared_ptr<PresortedMergeInput>> inputs;
	vector<vector<idx_t>> bounds;
};

} // namespace duckdb

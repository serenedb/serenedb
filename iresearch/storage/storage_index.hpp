//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/constants.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/column_index.hpp"

namespace duckdb {

enum class StorageIndexType : uint8_t { FULL_READ, PUSHDOWN_EXTRACT };

struct StorageIndex {
public:
	StorageIndex();
	explicit StorageIndex(idx_t index);
	explicit StorageIndex(const string &field);
	StorageIndex(idx_t index, vector<StorageIndex> child_indexes_p);
	StorageIndex(const string &field, vector<StorageIndex> child_indexes_p);

	inline bool operator==(const StorageIndex &rhs) const {
		return index == rhs.index;
	}
	inline bool operator!=(const StorageIndex &rhs) const {
		return index != rhs.index;
	}
	inline bool operator<(const StorageIndex &rhs) const {
		return index < rhs.index;
	}

public:
	static StorageIndex FromColumnIndex(const ColumnIndex &column_id);

public:
	bool HasPrimaryIndex() const;
	idx_t GetPrimaryIndex() const;
	const string &GetFieldName() const;
	bool HasType() const;
	const LogicalType &GetType() const;
	bool HasChildren() const;
	const StorageIndex &GetChildIndex(idx_t idx) const;
	const vector<StorageIndex> &GetChildIndexes() const;
	void SetType(const LogicalType &type_information);
	void SetPushdownExtract();
	bool IsPushdownExtract() const;
	void SetIndex(idx_t new_index);

	void Serialize(Serializer &serializer) const;
	static StorageIndex Deserialize(Deserializer &deserializer);

private:
	bool has_index = true;
	idx_t index;
	string field;

	LogicalType type = LogicalType::INVALID;
	StorageIndexType index_type;
	vector<StorageIndex> child_indexes;
};

} // namespace duckdb

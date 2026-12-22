//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/storage_index.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/constants.hpp"
#include <vector>
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/column_index.hpp"

namespace duckdb {

enum class StorageIndexType : uint8_t { FULL_READ, PUSHDOWN_EXTRACT };

struct StorageIndex {
public:
	StorageIndex();
	explicit StorageIndex(idx_t index);
	StorageIndex(idx_t index, std::vector<StorageIndex> child_indexes_p);
	StorageIndex(const std::string &field, std::vector<StorageIndex> child_indexes_p);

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
	const std::string &GetFieldName() const;
	bool HasType() const;
	const LogicalType &GetType() const;
	bool HasChildren() const;
	const StorageIndex &GetChildIndex(idx_t idx) const;
	const std::vector<StorageIndex> &GetChildIndexes() const;
	void SetType(const LogicalType &type_information);
	void SetPushdownExtract();
	bool IsPushdownExtract() const;
	void SetIndex(idx_t new_index);

	void Serialize(Serializer &serializer) const;
	static StorageIndex Deserialize(Deserializer &deserializer);

private:
	bool has_index = true;
	idx_t index;
	std::string field;

	LogicalType type = LogicalType::INVALID;
	StorageIndexType index_type;
	std::vector<StorageIndex> child_indexes;
};

} // namespace duckdb

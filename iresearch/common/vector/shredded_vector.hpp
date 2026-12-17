//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/vector/shredded_vector.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types/vector.hpp"

namespace duckdb {

class ShreddedVectorBuffer : public VectorBuffer {
public:
	explicit ShreddedVectorBuffer(Vector &shredded_data, count_t count);
	~ShreddedVectorBuffer() override;

public:
	Vector &GetChild() {
		return *shredded_data;
	}

public:
	idx_t Capacity() const override {
		return Size();
	}
	idx_t GetDataSize(const LogicalType &type, idx_t count) const override;
	idx_t GetAllocationSize() const override;
	std::string ToString(const LogicalType &type, idx_t count) const override;
	Value GetValue(const LogicalType &type, idx_t index) const override;
	void SetVectorType(VectorType new_vector_type) override;
	bool TrySerialize(Serializer &serializer, const LogicalType &type, bool compressed_serialization) const override;
	static buffer_ptr<VectorBuffer> Deserialize(Deserializer &deserializer, const LogicalType &type, idx_t count);

protected:
	buffer_ptr<VectorBuffer> SliceInternal(const LogicalType &type, idx_t offset, idx_t end) override;
	buffer_ptr<VectorBuffer> SliceInternal(const LogicalType &type, const SelectionVector &sel, idx_t count) override;
	buffer_ptr<VectorBuffer> FlattenSliceInternal(const LogicalType &type, const SelectionVector &sel,
	                                              idx_t count) const override;
	void VerifyInternal(const LogicalType &type, const SelectionVector &sel, idx_t count) const override;

private:
	std::unique_ptr<Vector> shredded_data;
};

struct ShreddedVector {
	static void VerifyShreddedVector(const Vector &vector) {
#ifdef DUCKDB_DEBUG_NO_SAFETY
		D_ASSERT(vector.GetVectorType() == VectorType::SHREDDED_VECTOR);
#else
		if (vector.GetVectorType() != VectorType::SHREDDED_VECTOR) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Operation requires a shredded vector but a non-shredded vector was encountered"));
		}
#endif
	}
	//! Get the underlying vector holding the unshredded data
	DUCKDB_API static const Vector &GetUnshreddedVector(const Vector &vec);
	//! Get the underlying vector holding the shredded data
	DUCKDB_API static const Vector &GetShreddedVector(const Vector &vec);
	//! Get the underlying vector holding the shredded data
	DUCKDB_API static Vector &GetShreddedVector(Vector &vec);

	//! Returns whether or not the vector is fully shredded
	DUCKDB_API static bool IsFullyShredded(const Vector &vec);
};

} // namespace duckdb

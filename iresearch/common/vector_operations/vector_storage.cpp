#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/null_value.hpp"
#include "iresearch/common/uhugeint.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

namespace {
template <class T>

void CopyToStorageLoop(const Vector &source, data_ptr_t target) {
	for (auto entry : source.Values<T>()) {
		Store<T>(entry.IsValid() ? entry.GetValue() : NullValue<T>(), target + entry.GetIndex() * sizeof(T));
	}
}

template <class T>
void ReadFromStorageLoop(data_ptr_t source, idx_t count, Vector &result) {
	auto result_data = FlatVector::Writer<T>(result, count);
	for (idx_t i = 0; i < count; i++) {
		result_data.WriteValue(Load<T>(source + i * sizeof(T)));
	}
}

} // namespace

void VectorOperations::WriteToStorage(const Vector &source, data_ptr_t target) {
	if (source.size() == 0) {
		return;
	}

	switch (source.GetType().InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		CopyToStorageLoop<int8_t>(source, target);
		break;
	case PhysicalType::INT16:
		CopyToStorageLoop<int16_t>(source, target);
		break;
	case PhysicalType::INT32:
		CopyToStorageLoop<int32_t>(source, target);
		break;
	case PhysicalType::INT64:
		CopyToStorageLoop<int64_t>(source, target);
		break;
	case PhysicalType::UINT8:
		CopyToStorageLoop<uint8_t>(source, target);
		break;
	case PhysicalType::UINT16:
		CopyToStorageLoop<uint16_t>(source, target);
		break;
	case PhysicalType::UINT32:
		CopyToStorageLoop<uint32_t>(source, target);
		break;
	case PhysicalType::UINT64:
		CopyToStorageLoop<uint64_t>(source, target);
		break;
	case PhysicalType::INT128:
		CopyToStorageLoop<hugeint_t>(source, target);
		break;
	case PhysicalType::UINT128:
		CopyToStorageLoop<uhugeint_t>(source, target);
		break;
	case PhysicalType::FLOAT:
		CopyToStorageLoop<float>(source, target);
		break;
	case PhysicalType::DOUBLE:
		CopyToStorageLoop<double>(source, target);
		break;
	case PhysicalType::INTERVAL:
		CopyToStorageLoop<interval_t>(source, target);
		break;
	default:
		throw NotImplementedException("Unimplemented type for WriteToStorage");
	}
}

void VectorOperations::ReadFromStorage(data_ptr_t source, idx_t count, Vector &result) {
	result.SetVectorType(VectorType::FLAT_VECTOR);
	switch (result.GetType().InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		ReadFromStorageLoop<int8_t>(source, count, result);
		break;
	case PhysicalType::INT16:
		ReadFromStorageLoop<int16_t>(source, count, result);
		break;
	case PhysicalType::INT32:
		ReadFromStorageLoop<int32_t>(source, count, result);
		break;
	case PhysicalType::INT64:
		ReadFromStorageLoop<int64_t>(source, count, result);
		break;
	case PhysicalType::UINT8:
		ReadFromStorageLoop<uint8_t>(source, count, result);
		break;
	case PhysicalType::UINT16:
		ReadFromStorageLoop<uint16_t>(source, count, result);
		break;
	case PhysicalType::UINT32:
		ReadFromStorageLoop<uint32_t>(source, count, result);
		break;
	case PhysicalType::UINT64:
		ReadFromStorageLoop<uint64_t>(source, count, result);
		break;
	case PhysicalType::INT128:
		ReadFromStorageLoop<hugeint_t>(source, count, result);
		break;
	case PhysicalType::UINT128:
		ReadFromStorageLoop<uhugeint_t>(source, count, result);
		break;
	case PhysicalType::FLOAT:
		ReadFromStorageLoop<float>(source, count, result);
		break;
	case PhysicalType::DOUBLE:
		ReadFromStorageLoop<double>(source, count, result);
		break;
	case PhysicalType::INTERVAL:
		ReadFromStorageLoop<interval_t>(source, count, result);
		break;
	default:
		throw NotImplementedException("Unimplemented type for ReadFromStorage");
	}
}

} // namespace duckdb

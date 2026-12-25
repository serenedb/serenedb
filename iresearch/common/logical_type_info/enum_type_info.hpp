#pragma once

#include "iresearch/common/exception.hpp"
#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/string_map_set.hpp"
#include "iresearch/common/vector/string_vector.hpp"

namespace duckdb {

template <class T>
struct EnumTypeInfoTemplated : public EnumTypeInfo {
	explicit EnumTypeInfoTemplated(const Vector &values_insert_order_p, idx_t size_p)
	    : EnumTypeInfoTemplated(values_insert_order_p, size_p, BuildValues(values_insert_order_p, size_p)) {
	}

	static std::unique_ptr<EnumTypeInfoTemplated> Deserialize(Deserializer &deserializer, uint32_t size) {
		Vector values_insert_order(LogicalType::VARCHAR, size);
		auto strings = FlatVector::ScatterWriter<string_t>(values_insert_order);

		idx_t read_count = 0;
		deserializer.ReadList(201, "values", [&](Deserializer::List &list, idx_t i) {
			if (i >= size) {
				throw SerializationException("Corrupted enum: string value index %llu exceeds enum size %u", i, size);
			}
			strings[i] = list.ReadElement<std::string>();
			read_count++;
		});
		if (read_count != size) {
			throw SerializationException("Corrupted enum: expected %u values, but found %llu", size, read_count);
		}
		return std::make_unique<EnumTypeInfoTemplated>(values_insert_order, size);
	}

	std::unique_ptr<LogicalTypeInfo> Copy() const override {
		std::unique_ptr<LogicalTypeInfo> result(new EnumTypeInfoTemplated(values_insert_order, GetDictSize(), values));
		CopyBaseInfo(*result);
		return result;
	}

	const string_map_t<T> &GetValues() const {
		return *values;
	}

	EnumTypeInfoTemplated(const EnumTypeInfoTemplated &) = delete;
	EnumTypeInfoTemplated &operator=(const EnumTypeInfoTemplated &) = delete;

private:
	using SharedValues = std::shared_ptr<const string_map_t<T>>;

	EnumTypeInfoTemplated(const Vector &values_insert_order_p, idx_t size_p, SharedValues values_p)
	    : EnumTypeInfo(values_insert_order_p, size_p), values(std::move(values_p)) {
	}

	static SharedValues BuildValues(const Vector &values_insert_order, idx_t size) {
		D_ASSERT(values_insert_order.GetType().InternalType() == PhysicalType::VARCHAR);

		UnifiedVectorFormat vdata;
		values_insert_order.ToUnifiedFormat(vdata);

		auto result = std::make_shared<string_map_t<T>>();
		result->reserve(size);
		auto data = UnifiedVectorFormat::GetData<string_t>(vdata);
		for (idx_t i = 0; i < size; i++) {
			auto idx = vdata.sel->get_index(i);
			if (!vdata.validity.RowIsValid(idx)) {
				throw InternalException("Attempted to create ENUM type with NULL value");
			}
			if (!result->try_emplace(data[idx], UnsafeNumericCast<T>(i)).second) {
				throw InvalidInputException("Attempted to create ENUM type with duplicate value %s",
				                            data[idx].AsView());
			}
		}
		return result;
	}

	SharedValues values;
};

} // namespace duckdb

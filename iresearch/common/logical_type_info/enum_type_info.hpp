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
	    : EnumTypeInfo(values_insert_order_p, size_p) {
		D_ASSERT(values_insert_order_p.GetType().InternalType() == PhysicalType::VARCHAR);

		UnifiedVectorFormat vdata;
		values_insert_order.ToUnifiedFormat(vdata);

		auto data = UnifiedVectorFormat::GetData<string_t>(vdata);
		for (idx_t i = 0; i < size_p; i++) {
			auto idx = vdata.sel->get_index(i);
			if (!vdata.validity.RowIsValid(idx)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Attempted to create ENUM type with NULL value"));
			}
			if (values.count(data[idx]) > 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
				                ERR_MSG("Attempted to create ENUM type with duplicate value ", data[idx].AsView()));
			}
			values[data[idx]] = UnsafeNumericCast<T>(i);
		}
	}

	static std::unique_ptr<EnumTypeInfoTemplated> Deserialize(Deserializer &deserializer, uint32_t size) {
		Vector values_insert_order(LogicalType::VARCHAR, size);
		auto strings = FlatVector::ScatterWriter<string_t>(values_insert_order);

		idx_t read_count = 0;
		deserializer.ReadList(201, "values", [&](Deserializer::List &list, idx_t i) {
			if (i >= size) {
				THROW_SQL_ERROR(ERR_CODE(deserializer.CorruptInputCode()),
				                ERR_MSG("Corrupted enum: string value index ", i, " exceeds enum size ", size));
			}
			strings[i] = list.ReadElement<std::string>();
			read_count++;
		});
		if (read_count != size) {
			THROW_SQL_ERROR(ERR_CODE(deserializer.CorruptInputCode()),
			                ERR_MSG("Corrupted enum: expected ", size, " values, but found ", read_count));
		}
		return std::make_unique<EnumTypeInfoTemplated>(values_insert_order, size);
	}

	const string_map_t<T> &GetValues() const {
		return values;
	}

	EnumTypeInfoTemplated(const EnumTypeInfoTemplated &) = delete;
	EnumTypeInfoTemplated &operator=(const EnumTypeInfoTemplated &) = delete;

private:
	string_map_t<T> values;
};

} // namespace duckdb

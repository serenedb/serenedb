#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/storage/statistics/list_stats.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/vector.hpp"

#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"

namespace duckdb {

void ListStats::Construct(BaseStatistics &stats) {
	stats.child_stats = std::unique_ptr<BaseStatistics[]>(new BaseStatistics[1]);
	BaseStatistics::Construct(stats.child_stats[0], ListOrArrayChildType(stats.GetType()));
}

BaseStatistics ListStats::CreateUnknown(LogicalType type) {
	auto child_stats = BaseStatistics::CreateUnknown(ListOrArrayChildType(type));
	auto result = BaseStatistics::FromChildStats(std::move(type), {&child_stats, 1});
	result.InitializeUnknown();
	return result;
}

BaseStatistics ListStats::CreateEmpty(LogicalType type) {
	auto child_stats = BaseStatistics::CreateEmpty(ListOrArrayChildType(type));
	auto result = BaseStatistics::FromChildStats(std::move(type), {&child_stats, 1});
	result.InitializeEmpty();
	return result;
}

void ListStats::Copy(BaseStatistics &stats, const BaseStatistics &other) {
	D_ASSERT(stats.child_stats);
	D_ASSERT(other.child_stats);
	stats.child_stats[0].Copy(other.child_stats[0]);
}

const BaseStatistics &ListStats::GetChildStats(const BaseStatistics &stats) {
	if (stats.GetStatsType() != StatisticsType::LIST_STATS) {
		throw InternalException("ListStats::GetChildStats called on stats that is not a list");
	}
	D_ASSERT(stats.child_stats);
	return stats.child_stats[0];
}
BaseStatistics &ListStats::GetChildStats(BaseStatistics &stats) {
	if (stats.GetStatsType() != StatisticsType::LIST_STATS) {
		throw InternalException("ListStats::GetChildStats called on stats that is not a list");
	}
	D_ASSERT(stats.child_stats);
	return stats.child_stats[0];
}

void ListStats::SetChildStats(BaseStatistics &stats, std::unique_ptr<BaseStatistics> new_stats) {
	if (!new_stats) {
		stats.child_stats[0] = BaseStatistics::CreateUnknown(ListOrArrayChildType(stats.GetType()));
	} else {
		stats.child_stats[0].Copy(*new_stats);
	}
}

void ListStats::Merge(BaseStatistics &stats, const BaseStatistics &other, StatsMergeType merge_type) {
	if (other.GetType().id() == LogicalTypeId::VALIDITY) {
		return;
	}

	auto &child_stats = ListStats::GetChildStats(stats);
	auto &other_child_stats = ListStats::GetChildStats(other);
	child_stats.Merge(other_child_stats, merge_type);
}

void ListStats::Serialize(const BaseStatistics &stats, Serializer &serializer) {
	auto &child_stats = ListStats::GetChildStats(stats);
	serializer.WriteProperty(200, "child_stats", child_stats);
}

void ListStats::Deserialize(Deserializer &deserializer, BaseStatistics &base) {
	auto &type = base.GetType();
	auto &child_type = ListOrArrayChildType(type);

	// Push the logical type of the child type to the deserialization context
	deserializer.Set<const LogicalType &>(child_type);
	base.child_stats[0].Copy(deserializer.ReadProperty<BaseStatistics>(200, "child_stats"));
	deserializer.Unset<LogicalType>();
}

child_list_t<Value> ListStats::ToStruct(const BaseStatistics &stats) {
	auto &child_stats = ListStats::GetChildStats(stats);
	child_list_t<Value> result;
	result.emplace_back("child_stats", child_stats.ToStruct());
	return result;
}

void ListStats::Verify(const BaseStatistics &stats, const Vector &vector, const SelectionVector &sel, idx_t count) {
	std::vector<sel_t> elements;
	const auto add_elements = [&](idx_t offset, idx_t length) {
		for (idx_t i = 0; i < length; i++) {
			elements.push_back(UnsafeNumericCast<sel_t>(offset + i));
		}
	};
	const bool is_array = vector.GetType().id() == LogicalTypeId::ARRAY;
	if (is_array) {
		const auto array_size = ArrayType::GetSize(vector.GetType());
		UnifiedVectorFormat format;
		vector.ToUnifiedFormat(format);
		for (idx_t i = 0; i < count; i++) {
			const auto index = format.sel->get_index(sel.get_index(i));
			if (format.validity.RowIsValid(index)) {
				add_elements(index * array_size, array_size);
			}
		}
	} else {
		const auto entries = vector.Values<list_entry_t>();
		for (idx_t i = 0; i < count; i++) {
			const auto entry = entries[sel.get_index(i)];
			if (entry.IsValid()) {
				add_elements(entry.GetValue().offset, entry.GetValue().length);
			}
		}
	}
	ListStats::GetChildStats(stats).Verify(is_array ? ArrayVector::GetChild(vector) : ListVector::GetChild(vector),
	                                       SelectionVector(elements.data(), elements.size()), elements.size());
}

} // namespace duckdb

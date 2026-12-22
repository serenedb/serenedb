#include "server/session/appender.hpp"

#include "server/catalog/entry/table.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/operator/string_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/session/client_context.hpp"
#include "server/session/connection.hpp"
#include "server/database/database.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/tableref/column_data.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/statement/update.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/statement/merge_into.hpp"
#include "server/parser/query_node/merge.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/parser/tableref/expression_list.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

BaseAppender::BaseAppender(Allocator &allocator_p, std::vector<LogicalType> types_p, const AppenderType type_p,
                           const idx_t flush_count_p)
    : allocator(allocator_p), types(std::move(types_p)), collection(std::make_unique<ColumnDataCollection>(allocator, types)),
      column(0), appender_type(type_p), flush_count(flush_count_p) {
	InitializeChunk();
}

BaseAppender::~BaseAppender() {
}

void BaseAppender::Destructor() {
	if (Exception::UncaughtException()) {
		return;
	}
	// Flush any remaining chunks, if we are not cleaning up as part of an exception stack unwind wrapped in a
	// try/catch. Close() can throw if the table was dropped in the meantime.
	try {
		Close();
	} catch (...) { // NOLINT
		            // FIXME: Make any log context available here.
	}
}

const std::vector<LogicalType> &BaseAppender::GetActiveTypes() const {
	if (active_types.empty()) {
		return types;
	}
	return active_types;
}

void BaseAppender::InitializeChunk() {
	chunk.Destroy();
	chunk.Initialize(allocator, GetActiveTypes());
}

void BaseAppender::BeginRow() {
}

void BaseAppender::EndRow() {
	// Ensure that all columns have been appended to.
	if (column != chunk.ColumnCount()) {
		throw InvalidInputException("Call to EndRow before all columns have been appended to!");
	}
	column = 0;
	chunk.SetCardinalityUnsafe(chunk.size() + 1);
	if (ShouldFlushChunk()) {
		FlushChunk();
	}
}

template <class SRC, class DST>
void BaseAppender::AppendValueInternal(Vector &col, SRC input) {
	FlatVector::GetDataMutable<DST>(col)[chunk.size()] = Cast::Operation<SRC, DST>(input);
}

template <class SRC, class DST>
void BaseAppender::AppendDecimalValueInternal(Vector &col, SRC input) {
	switch (appender_type) {
	case AppenderType::LOGICAL: {
		auto &type = col.GetType();
		D_ASSERT(type.id() == LogicalTypeId::DECIMAL);
		auto width = DecimalType::GetWidth(type);
		auto scale = DecimalType::GetScale(type);
		CastParameters parameters;
		auto &result = FlatVector::GetDataMutable<DST>(col)[chunk.size()];
		TryCastToDecimal::Operation<SRC, DST>(input, result, parameters, width, scale);
		return;
	}
	case AppenderType::PHYSICAL: {
		AppendValueInternal<SRC, DST>(col, input);
		return;
	}
	default:
		throw InternalException("Type not implemented for AppenderType");
	}
}

template <class T>
void BaseAppender::AppendValueInternal(T input) {
	if (column >= GetActiveTypes().size()) {
		throw InvalidInputException("Too many appends for chunk!");
	}
	auto &col = chunk.data[column];
	switch (col.GetType().id()) {
	case LogicalTypeId::BOOLEAN:
		AppendValueInternal<T, bool>(col, input);
		break;
	case LogicalTypeId::UTINYINT:
		AppendValueInternal<T, uint8_t>(col, input);
		break;
	case LogicalTypeId::TINYINT:
		AppendValueInternal<T, int8_t>(col, input);
		break;
	case LogicalTypeId::USMALLINT:
		AppendValueInternal<T, uint16_t>(col, input);
		break;
	case LogicalTypeId::SMALLINT:
		AppendValueInternal<T, int16_t>(col, input);
		break;
	case LogicalTypeId::UINTEGER:
		AppendValueInternal<T, uint32_t>(col, input);
		break;
	case LogicalTypeId::INTEGER:
		AppendValueInternal<T, int32_t>(col, input);
		break;
	case LogicalTypeId::UBIGINT:
		AppendValueInternal<T, uint64_t>(col, input);
		break;
	case LogicalTypeId::BIGINT:
		AppendValueInternal<T, int64_t>(col, input);
		break;
	case LogicalTypeId::HUGEINT:
		AppendValueInternal<T, hugeint_t>(col, input);
		break;
	case LogicalTypeId::UHUGEINT:
		AppendValueInternal<T, uhugeint_t>(col, input);
		break;
	case LogicalTypeId::FLOAT:
		AppendValueInternal<T, float>(col, input);
		break;
	case LogicalTypeId::DOUBLE:
		AppendValueInternal<T, double>(col, input);
		break;
	case LogicalTypeId::DECIMAL:
		switch (col.GetType().InternalType()) {
		case PhysicalType::INT16:
			AppendDecimalValueInternal<T, int16_t>(col, input);
			break;
		case PhysicalType::INT32:
			AppendDecimalValueInternal<T, int32_t>(col, input);
			break;
		case PhysicalType::INT64:
			AppendDecimalValueInternal<T, int64_t>(col, input);
			break;
		case PhysicalType::INT128:
			AppendDecimalValueInternal<T, hugeint_t>(col, input);
			break;
		default:
			throw InternalException("Internal type not recognized for Decimal");
		}
		break;
	case LogicalTypeId::DATE:
		AppendValueInternal<T, date_t>(col, input);
		break;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		AppendValueInternal<T, timestamp_t>(col, input);
		break;
	case LogicalTypeId::TIME:
		AppendValueInternal<T, dtime_t>(col, input);
		break;
	case LogicalTypeId::TIME_NS:
		AppendValueInternal<T, dtime_ns_t>(col, input);
		break;
	case LogicalTypeId::TIME_TZ:
		AppendValueInternal<T, dtime_tz_t>(col, input);
		break;
	case LogicalTypeId::INTERVAL:
		AppendValueInternal<T, interval_t>(col, input);
		break;
	case LogicalTypeId::VARCHAR:
		FlatVector::GetDataMutable<string_t>(col)[chunk.size()] =
		    StringCast::Operation<T>(input, StringVector::GetStringHeap(col));
		break;
	default:
		AppendValue(Value::CreateValue<T>(input));
		return;
	}
	column++;
}

template <>
void BaseAppender::Append(uint64_t value) {
	AppendValueInternal<uint64_t>(value);
}

template <>
void BaseAppender::Append(string_t value) {
	AppendValueInternal<string_t>(value);
}

template <>
void BaseAppender::Append(Value value) { // NOLINT: template stuff
	if (column >= chunk.ColumnCount()) {
		throw InvalidInputException("Too many appends for chunk!");
	}
	AppendValue(value);
}

void BaseAppender::AppendValue(const Value &value) {
	chunk.data[column].SetValue(chunk.size(), value);
	column++;
}

void BaseAppender::FlushChunk() {
	if (chunk.size() == 0) {
		return;
	}
	chunk.SetChildCardinality(chunk.size());
	collection->Append(chunk);
	chunk.Reset();
	if (ShouldFlush()) {
		Flush();
	}
}

void BaseAppender::Flush() {
	// Check that all vectors have the same length before appending.
	if (column != 0) {
		throw InvalidInputException("Failed to Flush appender: incomplete append to row!");
	}

	FlushChunk();
	if (collection->Count() == 0) {
		return;
	}

	try {
		FlushInternal(*collection);
	} catch (...) {
		// Reset so the destructor does not re-attempt flushing the same data,
		// which would hit assertions in the storage layer if it is inconsistent.
		collection->Reset();
		throw;
	}
	collection->Reset();
	column = 0;
}

//===--------------------------------------------------------------------===//
// Internal Appender
//===--------------------------------------------------------------------===//
InternalAppender::InternalAppender(ClientContext &context_p, TableCatalogEntry &table_p, const idx_t flush_count_p,
                                   const idx_t flush_memory_threshold_p)
    : BaseAppender(Allocator::DefaultAllocator(), table_p.GetTypes(), AppenderType::PHYSICAL, flush_count_p),
      context(context_p), table(table_p) {
	flush_memory_threshold = (flush_memory_threshold_p == DConstants::INVALID_INDEX)
	                             ? optional_idx::Invalid()
	                             : optional_idx(flush_memory_threshold_p);
}

InternalAppender::~InternalAppender() {
	Destructor();
}

void InternalAppender::FlushInternal(ColumnDataCollection &collection) {
	table.InternalAppend(context, collection);
}

void BaseAppender::Close() {
	if (column == 0 || column == GetActiveTypes().size()) {
		Flush();
	}
}

bool BaseAppender::ShouldFlushChunk() const {
	if (chunk.size() >= STANDARD_VECTOR_SIZE) {
		return true;
	}

	if (!flush_memory_threshold.IsValid()) {
		return false;
	}

	return (collection->AllocationSize() >= flush_memory_threshold.GetIndex());
}

bool BaseAppender::ShouldFlush() const {
	if (collection->Count() >= flush_count) {
		return true;
	}

	if (!flush_memory_threshold.IsValid()) {
		return false;
	}

	return (collection->AllocationSize() >= flush_memory_threshold.GetIndex());
}

} // namespace duckdb

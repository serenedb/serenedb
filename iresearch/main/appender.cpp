#include "iresearch/main/appender.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/decimal_cast_operators.hpp"
#include "iresearch/common/operator/string_cast.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parser/tableref/column_data_ref.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/tableref/expressionlistref.hpp"
#include "iresearch/planner/binder.hpp"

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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Call to EndRow before all columns have been appended to!"));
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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Type not implemented for AppenderType"));
	}
}

template <class T>
void BaseAppender::AppendValueInternal(T input) {
	if (column >= GetActiveTypes().size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Too many appends for chunk!"));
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
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Internal type not recognized for Decimal"));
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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Too many appends for chunk!"));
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
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Failed to Flush appender: incomplete append to row!"));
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

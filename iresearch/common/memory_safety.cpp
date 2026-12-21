#include "iresearch/common/memory_safety.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

void ThrowNullUniquePtrDereference() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Attempted to dereference unique_ptr that is NULL!"));
}

void ThrowNullSharedPtrDereference() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Attempted to dereference shared_ptr that is NULL!"));
}

void ThrowOptionalPointerNotSet() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Attempting to dereference an optional pointer that is not set"));
}

void ThrowNullArrayPtrConstruction() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Attempted to construct an array_ptr from a NULL pointer"));
}

void ThrowArrayPtrIteratorOutOfRange() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("array_ptr iterator dereferenced while iterator is out of range"));
}

void ThrowVectorIndexOutOfBounds(idx_t index, idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Attempted to access index ", index, " within vector of size ", size));
}

void ThrowDequeIndexOutOfBounds(idx_t index, idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Attempted to access index ", index, " within deque of size ", size));
}

void ThrowArrayPtrIndexOutOfBounds(idx_t index, idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Attempted to access index ", index, " within array_ptr of size ", size));
}

void ThrowArrayPtrSubArrayOutOfBounds(idx_t offset, idx_t count, idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Attempted to construct a sub-array at offset ", offset, " with size ", count,
	                        " from array_ptr of size ", size));
}

void ThrowVectorBackOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'back' called on an empty vector!"));
}

void ThrowVectorPopBackOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'pop_back' called on an empty vector!"));
}

void ThrowDequeFrontOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'front' called on an empty deque!"));
}

void ThrowDequeBackOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'back' called on an empty deque!"));
}

void ThrowQueueFrontOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'front' called on an empty queue!"));
}

void ThrowQueueBackOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'back' called on an empty queue!"));
}

void ThrowQueuePopOnEmpty() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("'pop' called on an empty queue!"));
}

} // namespace duckdb

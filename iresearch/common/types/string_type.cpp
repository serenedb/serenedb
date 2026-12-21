#include "iresearch/common/types/string_type.hpp"

#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/value.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {
constexpr idx_t string_t::MAX_STRING_SIZE;
constexpr idx_t string_t::INLINE_LENGTH;

void string_t::ThrowTooLarge(idx_t size) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
	                ERR_MSG("Cannot create a string of size: '", size, "', the maximum supported string size is: '",
	                        MAX_STRING_SIZE, "'"));
}

void string_t::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
	DUCKDB_DEBUG_VERIFY_GUARD();
	ForceVerify();
#endif
}

void string_t::ForceVerify() const {
	VerifyUTF8();
	VerifyCharacters();
}

void string_t::VerifyUTF8() const {
	auto dataptr = GetData();
	(void)dataptr;
	D_ASSERT(dataptr);

	if (!Utf8Proc::IsValid(dataptr, GetSize())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Invalid UTF8 found in string - ", AsView()));
	}
}

void string_t::VerifyCharacters() const {
	auto dataptr = GetData();
	(void)dataptr;
	D_ASSERT(dataptr);

	// verify that the prefix contains the first four characters of the string
	for (idx_t i = 0; i < MinValue<idx_t>(PREFIX_LENGTH, GetSize()); i++) {
		if (GetPrefix()[i] != dataptr[i]) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Internal string inconsistency - string_t prefix did not match actual string "
			                        "prefix.\nThis could mean a missing string_t::Finalize() call."));
		}
	}
	// verify that for strings with length <= INLINE_LENGTH, the rest of the string is zero
	for (idx_t i = GetSize(); i < INLINE_LENGTH; i++) {
		if (GetData()[i] != '\0') {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Internal string inconsistency - string_t data did not contain padding "
			                        "zero's\nThis could mean a missing string_t::Finalize() call."));
		}
	}
}

} // namespace duckdb

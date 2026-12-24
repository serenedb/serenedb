#include "iresearch/function/cast/nested_to_varchar_cast.hpp"

namespace duckdb {

const ByteSet NestedToVarcharCast::QUOTE_BYTES("\"'(),:=[\\]{}");
const ByteSet NestedToVarcharCast::OWN_TEXT_QUOTE_BYTES(",'\"\\()[]{}=");

} // namespace duckdb

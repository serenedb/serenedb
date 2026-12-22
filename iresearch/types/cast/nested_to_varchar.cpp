#include "iresearch/types/cast/nested_to_varchar.hpp"

namespace duckdb {

const ByteSet NestedToVarcharCast::QUOTE_BYTES("\"'(),:=[]{}");
const ByteSet NestedToVarcharCast::OWN_TEXT_QUOTE_BYTES(",'\"\\()[]{}=");

} // namespace duckdb

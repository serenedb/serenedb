#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector.hpp"
#include <memory>

#include "iresearch/common/re2_regex.hpp"
#include "iresearch/common/helper.hpp"
#include "re2/re2.h"
#include "utf8proc_wrapper.hpp"

namespace duckdb_re2 {

Regex::Regex(const std::string &pattern, RegexOptions options) {
	RE2::Options o;
	o.set_case_sensitive(options == RegexOptions::CASE_INSENSITIVE);
	regex = duckdb::make_shared_ptr<duckdb_re2::RE2>(StringPiece(pattern), o);
}

} // namespace duckdb_re2

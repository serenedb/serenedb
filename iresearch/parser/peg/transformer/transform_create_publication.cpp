#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreatePublicationStatement(PEGTransformer &transformer,
                                                                                    ParseResult &parse_result) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("CREATE PUBLICATION is not supported by SereneDB yet"));
}

} // namespace duckdb

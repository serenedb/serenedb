#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

unique_ptr<SQLStatement> PEGTransformerFactory::TransformCreatePublicationStatement(PEGTransformer &transformer,
                                                                                    ParseResult &parse_result) {
	throw NotImplementedException("CREATE PUBLICATION is not supported by SereneDB yet");
}

} // namespace duckdb

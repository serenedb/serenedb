#include "server/database/engine.hpp"

#include "server/formats/avro/copy.hpp"
#include "server/formats/avro/metadata.hpp"
#include "server/database/config.hpp"
#include "server/function/built_in_functions.hpp"
#include "server/formats/avro/read_avro.hpp"
#include "server/database/builtins.hpp"

namespace duckdb {

void RegisterAvro(BuiltinFunctions &loader) {
	loader.AddFunction(ReadAvro::GetFunctionSet());
	TableFunctionSet single_file_set("read_single_avro_file");
	single_file_set.AddFunction(ReadAvro::GetSingleFileFunction());
	loader.AddFunction(std::move(single_file_set));
	loader.AddFunction(AvroMetadata::GetFunction());
	loader.AddFunction(AvroCopyFunction::Create());
}

} // namespace duckdb

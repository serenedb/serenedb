////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/avro/copy.hpp"
#include "server/formats/avro/metadata.hpp"
#include "server/formats/avro/read_avro.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"

namespace duckdb {

void RegisterAvro(BuiltinFunctions& loader) {
  loader.AddFunction(ReadAvro::GetFunctionSet());
  TableFunctionSet single_file_set("read_single_avro_file");
  single_file_set.AddFunction(ReadAvro::GetSingleFileFunction());
  loader.AddFunction(std::move(single_file_set));
  loader.AddFunction(AvroMetadata::GetFunction());
  loader.AddFunction(AvroCopyFunction::Create());
}

}  // namespace duckdb

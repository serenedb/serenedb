#pragma once

namespace duckdb {

class ExtensionLoader;

void RegisterArrowExtension(ExtensionLoader &loader);
void RegisterAutocompleteExtension(ExtensionLoader &loader);
void RegisterAvroExtension(ExtensionLoader &loader);
void RegisterAzureExtension(ExtensionLoader &loader);
void RegisterClickhouseScannerExtension(ExtensionLoader &loader);
void RegisterCoreFunctionsExtension(ExtensionLoader &loader);
void RegisterHttpfsExtension(ExtensionLoader &loader);
void RegisterIcebergExtension(ExtensionLoader &loader);
void RegisterIcuExtension(ExtensionLoader &loader);
void RegisterInetExtension(ExtensionLoader &loader);
void RegisterJsonExtension(ExtensionLoader &loader);
void RegisterMarkdownExtension(ExtensionLoader &loader);
void RegisterParquetExtension(ExtensionLoader &loader);
void RegisterPdfExtension(ExtensionLoader &loader);
void RegisterPostgresScannerExtension(ExtensionLoader &loader);
void RegisterSpatialExtension(ExtensionLoader &loader);
void RegisterTpcdsExtension(ExtensionLoader &loader);
void RegisterTpchExtension(ExtensionLoader &loader);

} // namespace duckdb

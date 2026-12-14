#pragma once

#include <string>

#include <azure/storage/blobs/blob_service_client.hpp>
#include <azure/storage/files/datalake/datalake_service_client.hpp>

#include "iresearch/common/file_opener.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

#include "iresearch/azure/azure_parsed_url.hpp"

namespace duckdb {

Azure::Storage::Blobs::BlobServiceClient ConnectToBlobStorageAccount(optional_ptr<FileOpener> opener,
                                                                     const std::string &path,
                                                                     const AzureParsedUrl &azure_parsed_url);

Azure::Storage::Files::DataLake::DataLakeServiceClient
ConnectToDfsStorageAccount(optional_ptr<FileOpener> opener, const std::string &path,
                           const AzureParsedUrl &azure_parsed_url);

const SecretMatch LookupSecret(optional_ptr<FileOpener> opener, const std::string &path);
} // namespace duckdb

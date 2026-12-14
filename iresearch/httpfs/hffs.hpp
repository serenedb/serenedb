#pragma once

#include "iresearch/httpfs/http/httpfs.hpp"

namespace duckdb {

struct ParsedHFUrl {
	//! Repository coordinates
	std::string repo_type = "datasets";
	std::string repository;
	std::string revision = "main";

	//! Request routing
	std::string endpoint = "https://huggingface.co";
	std::string path;

public:
	bool IsBucket() const {
		return repo_type == "buckets";
	}
};

class HuggingFaceFileSystem : public HTTPFileSystem {
public:
	~HuggingFaceFileSystem() override;

public:
	//! FileSystem overrides
	std::vector<OpenFileInfo> Glob(const std::string &path, FileOpener *opener = nullptr) override;
	bool CanHandleFile(const std::string &fpath) override {
		return fpath.rfind("hf://", 0) == 0;
	}
	std::string GetName() const override {
		return "HuggingFaceFileSystem";
	}

	//! HTTP request overrides
	std::unique_ptr<HTTPResponse> HeadRequest(FileHandle &handle, const std::string &hf_url, HTTPHeaders header_map) override;
	std::unique_ptr<HTTPResponse> GetRequest(FileHandle &handle, std::string hf_url, HTTPHeaders header_map,
	                                    const HTTPReadConfig &read_config, CachedFileDownload &download) override;
	std::unique_ptr<HTTPResponse> GetRangeRequest(FileHandle &handle, std::string hf_url, HTTPHeaders header_map,
	                                         const HTTPReadConfig &read_config, idx_t file_offset,
	                                         std::span<const FileReadTarget> targets) override;

	//! List response parsing
	static void ParseListResult(const std::string &input, std::vector<std::string> &files, std::vector<std::string> &directories);

protected:
	std::unique_ptr<HTTPFileHandle> CreateHandle(const OpenFileInfo &file, FileOpenFlags flags,
	                                        optional_ptr<FileOpener> opener) override;

	static std::string ListHFRequest(const ParsedHFUrl &url, HTTPRequestSession &session, std::string &next_page_url);

private:
	static ParsedHFUrl HFUrlParse(const std::string &url);
	static std::string GetHFUrl(const ParsedHFUrl &url);
	static std::string GetTreeUrl(const ParsedHFUrl &url, idx_t limit);
	static std::string GetFileUrl(const ParsedHFUrl &url);
	static void SetParams(HTTPFSParams &params, const std::string &path, optional_ptr<FileOpener> opener);
};

class HFFileHandle : public HTTPFileHandle {
	friend class HuggingFaceFileSystem;

public:
	HFFileHandle(FileSystem &fs, ParsedHFUrl hf_url, const OpenFileInfo &file, FileOpenFlags flags,
	             std::shared_ptr<HTTPRequestSession> request_session)
	    : HTTPFileHandle(fs, file, flags, std::move(request_session)), parsed_url(std::move(hf_url)) {
	}
	~HFFileHandle() override;

private:
	ParsedHFUrl parsed_url;
};

} // namespace duckdb

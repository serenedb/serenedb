#pragma once

#include <stdexcept>
#include <string>
#include <utility>

namespace dbconnector {
namespace table_scan {

class TableScanException : public std::exception {
protected:
	std::string message;

public:
	TableScanException() = default;

	TableScanException(std::string message) : message(std::move(message)) {
	}

	virtual const char *what() const noexcept {
		return message.c_str();
	}
};

} // namespace table_scan
} // namespace dbconnector

#pragma once
#include "config.hpp"
#include <iostream>
#include <cassert>

inline void log(std::string_view message) {
	if constexpr (DEBUG) {
		std::clog << message << "\n";
	}
}
inline void log(const char* message) {
	if constexpr (DEBUG) {
		std::clog << message << "\n";
	}
}

inline void dassert(bool cond, const char* message) {
	if constexpr (DEBUG) {
		assert(cond && message);
	}
}

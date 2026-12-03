#pragma once

// Minimal command-line parsing for the apps: "--name=value", or "--name" alone
// meaning "true". Anything else is a positional argument.

#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace ds {

class Flags {
 public:
  Flags(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
      std::string arg = argv[i];
      if (arg.rfind("--", 0) != 0) {
        positional_.push_back(arg);
        continue;
      }
      arg.erase(0, 2);
      const auto eq = arg.find('=');
      if (eq == std::string::npos) {
        values_[arg] = "true";
      } else {
        values_[arg.substr(0, eq)] = arg.substr(eq + 1);
      }
    }
  }

  // Throws on any flag not listed, so typos don't pass silently.
  void allow_only(std::initializer_list<std::string> names) const {
    for (const auto& [name, value] : values_) {
      bool known = false;
      for (const auto& n : names) known = known || n == name;
      if (!known) throw std::invalid_argument("unknown flag --" + name);
    }
  }

  bool has(const std::string& name) const { return values_.contains(name); }

  std::string get(const std::string& name, const std::string& fallback) const {
    const auto it = values_.find(name);
    return it == values_.end() ? fallback : it->second;
  }

  std::string require(const std::string& name) const {
    if (!has(name)) throw std::invalid_argument("missing --" + name);
    return values_.at(name);
  }

  std::uint64_t get_uint(const std::string& name, std::uint64_t fallback) const {
    if (!has(name)) return fallback;
    const std::string& text = values_.at(name);
    std::uint64_t value = 0;
    const char* end = text.data() + text.size();
    const auto [ptr, error] = std::from_chars(text.data(), end, value);
    if (text.empty() || error != std::errc() || ptr != end) {
      throw std::invalid_argument("--" + name + " must be a whole number");
    }
    return value;
  }

  const std::vector<std::string>& positional() const { return positional_; }

 private:
  std::map<std::string, std::string> values_;
  std::vector<std::string> positional_;
};

}  // namespace ds

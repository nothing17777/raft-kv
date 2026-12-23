// A test harness small enough to read: TEST registers a function, CHECK reports and aborts it.
#pragma once
#include <string>
#include <vector>

namespace test {

struct Case {
  const char* name;
  void (*run)();
};
inline std::vector<Case>& cases() {
  static std::vector<Case> all;
  return all;
}
struct Register {
  Register(const char* name, void (*run)()) { cases().push_back({name, run}); }
};
struct Failure {
  std::string what;
};

}  // namespace test

#define TEST(name)                                        \
  static void name();                                     \
  static const test::Register register_##name(#name, name); \
  static void name()

#define CHECK(condition)                                                                       \
  do {                                                                                         \
    if (!(condition))                                                                          \
      throw test::Failure{std::string(__FILE__) + ":" + std::to_string(__LINE__) + ": " #condition}; \
  } while (0)

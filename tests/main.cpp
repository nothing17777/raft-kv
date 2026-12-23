#include <cstdio>
#include <cstring>
#include <exception>

#include "test.h"

// Runs every registered test, or only those whose name contains argv[1].
int main(int argc, char** argv) {
  int run = 0, failed = 0;
  for (const test::Case& c : test::cases()) {
    if (argc > 1 && !std::strstr(c.name, argv[1])) continue;
    ++run;
    try {
      c.run();
      std::printf("ok    %s\n", c.name);
    } catch (const test::Failure& f) {
      ++failed;
      std::printf("FAIL  %s\n      %s\n", c.name, f.what.c_str());
    } catch (const std::exception& e) {
      ++failed;
      std::printf("FAIL  %s\n      exception: %s\n", c.name, e.what());
    }
    std::fflush(stdout);
  }
  std::printf("%d tests, %d failed\n", run, failed);
  return failed || run == 0 ? 1 : 0;
}

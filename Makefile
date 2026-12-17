.PHONY: configure build test format format-check check

configure:
	cmake -S . -B build -DCMAKE_BUILD_TYPE=Release

build: configure
	cmake --build build -j

test: build
	ctest --test-dir build --output-on-failure

format:
	clang-format -i $$(find include src tests -name '*.h' -o -name '*.cpp')

format-check:
	clang-format --dry-run --Werror $$(find include src tests -name '*.h' -o -name '*.cpp')

check: format-check test

BUILD_DIR := build
JOBS := $(shell nproc)

.PHONY: all configure build clean rebuild run-supermaster run-master-1 run-master-2

all: build

configure:
	cmake -S . -B $(BUILD_DIR)

build: configure
	cmake --build $(BUILD_DIR) -j$(JOBS)

clean:
	rm -rf $(BUILD_DIR)

rebuild: clean build

run-supermaster:
	./$(BUILD_DIR)/mock_supermaster 127.0.0.1:7000

run-master-1:
	./$(BUILD_DIR)/master master-1 127.0.0.1:7101 ap-south 127.0.0.1:7000

run-master-2:
	./$(BUILD_DIR)/master master-2 127.0.0.1:7102 ap-south 127.0.0.1:7000

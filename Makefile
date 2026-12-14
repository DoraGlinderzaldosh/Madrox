BUILD_DIR := ./gpu-load-balancer/build
CMAKE := cmake
JOBS := $(shell nproc)

.PHONY: all configure build clean rebuild

all: build

configure:
	$(CMAKE) -S ./gpu-load-balancer -B $(BUILD_DIR)

build: configure
	$(CMAKE) --build $(BUILD_DIR) -j$(JOBS)

clean:
	rm -rf $(BUILD_DIR)

rebuild: clean build

# Builds satpireceive and satpidecode into ../bin
CXX      ?= g++
CXXFLAGS ?= -O3 -march=native -ffast-math
FLAGS     = -std=c++17 $(CXXFLAGS) -Wall -Wextra
BIN       = ../bin

all: $(BIN) $(BIN)/satpireceive $(BIN)/satpidecode

$(BIN)/satpireceive: satpireceive.cpp units.hpp
	$(CXX) $(FLAGS) $(shell pkg-config --cflags librtlsdr) -o $@ $< $(shell pkg-config --libs librtlsdr) -pthread

$(BIN)/satpidecode: satpidecode.cpp dsp.hpp lrpt.hpp units.hpp
	$(CXX) $(FLAGS) -o $@ $<

$(BIN):
	mkdir -p $@

clean:
	rm -f $(BIN)/satpireceive $(BIN)/satpidecode

.PHONY: all clean

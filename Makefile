# gamed. Protocol headers come from the protocol repo.
# This program does not link a ruleset.
CC := cc
CFLAGS := -std=c11 -D_GNU_SOURCE -Wall -Wextra -Werror -I../protocol
MYSQL_CFLAGS := $(shell pkg-config --cflags libmariadb)
MYSQL_LIBS := $(shell pkg-config --libs libmariadb)
CRYPTO_LIBS := $(shell pkg-config --libs libcrypto)

.PHONY: all clean

all: build/gamed

build:
	mkdir -p build

build/gamed: gamed.c | build
	$(CC) $(CFLAGS) $(MYSQL_CFLAGS) -o $@ gamed.c $(MYSQL_LIBS) $(CRYPTO_LIBS) -lpthread

clean:
	rm -rf build

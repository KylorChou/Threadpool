##
# Temporary Makefile
#
# Treat warnings as errors. This seems to be the only way to
# convince some students of the importance of ensuring that
# their code compiles without warnings before starting to debug.
#
# Do not change this line.  We will not use your copy of the Makefile
# we will use *this* Makefile when grading.
#
# for benchmarking we'll use this.
# Note that this defines NDEBUG, which removes all assert()s from your code
# LTO should inline all list functions, among other things.
#
CFLAGS=-pthread -flto=auto -Wall -O3 -Werror -Wmissing-prototypes -DNDEBUG
LDFLAGS=-pthread -flto=auto
LDLIBS=-lm
# for debugging, you should use these 2 instead
#LDFLAGS=-pthread -fsanitize=undefined
#CFLAGS=-pthread -Wall -O0 -ggdb -Werror -Wmissing-prototypes -fsanitize=undefined

OBJECTS=threadpool.o list.o threadpool_lib.o
HEADERS=$(patsubst %.o, %.h, $(OBJECTS))

ALL=quicksort psum_test fib_test mergesort nqueens simpson kenken3 \
	threadpool_test threadpool_test2 threadpool_test3 threadpool_test4 threadpool_test5 \
	threadpool_test6 threadpool_test7 threadpool_test8 threadpool_test9

all: $(ALL)

$(OBJECTS): $(HEADERS)

$(ALL): %: %.o $(OBJECTS) $(HEADERS)
	$(CC) $(LDFLAGS) -o $@ $< $(OBJECTS) $(LDLIBS)

clean:
	rm -f *.o $(ALL)


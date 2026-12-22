CC      = gcc
CFLAGS  = -std=c11 -O2 -Wall -Wextra -pthread
SRCS    = observer.c wfg.c classifier.c test_member2.c
TARGET  = test_m2

all: $(TARGET)

$(TARGET): $(SRCS) observer.h wfg.h
	$(CC) $(CFLAGS) $(SRCS) -o $(TARGET)

run: $(TARGET)
	./$(TARGET)

clean:
	rm -rf $(TARGET) logs_slow logs_deadlock
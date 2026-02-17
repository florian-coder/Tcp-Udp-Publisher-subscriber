CC=g++ -std=c++17

all: build

build: server subscriber

server: 
	$(CC) server.cpp -o server

subscriber:
	$(CC) subscriber.cpp -o subscriber

clean:
	rm server subscriber
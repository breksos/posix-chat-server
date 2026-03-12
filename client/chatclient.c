#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define BUFFER_SIZE 1024

void *recv_handler(void *arg);

int main(int argc, char *argv[]) {
    if (argc != 3) {
        printf("Usage: ./chatclient <server_ip> <port>\n");
        exit(1);
    }

    int sock;
    struct sockaddr_in server;
    pthread_t recv_thread;
    char buffer[BUFFER_SIZE];

    sock = socket(AF_INET, SOCK_STREAM, 0);
    server.sin_family = AF_INET;
    server.sin_port = htons(atoi(argv[2]));
    inet_pton(AF_INET, argv[1], &server.sin_addr);

    if (connect(sock, (struct sockaddr *)&server, sizeof(server)) < 0) {
        perror("Connection failed");
        exit(1);
    }

    pthread_create(&recv_thread, NULL, recv_handler, &sock);
    pthread_detach(recv_thread);

    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        fgets(buffer, BUFFER_SIZE, stdin);
        send(sock, buffer, strlen(buffer), 0);

        if (strncmp(buffer, "/exit", 5) == 0)
            break;
    }

    close(sock);
    return 0;
}

void *recv_handler(void *arg) {
    int sock = *(int *)arg;
    char buffer[BUFFER_SIZE];

    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        int bytes = recv(sock, buffer, BUFFER_SIZE, 0);
        if (bytes <= 0) break;
        printf("%s", buffer);
        fflush(stdout);
    }

    return NULL;
}

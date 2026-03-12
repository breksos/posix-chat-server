#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <ctype.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <semaphore.h>
#include <time.h>  
#include <signal.h>
#include <stdatomic.h>
#include <errno.h>

#define MAX_FILE_SIZE (3 * 1024 * 1024)
#define MAX_CLIENTS 100
#define BUFFER_SIZE 1024
#define USERNAME_LEN 16
#define ROOM_NAME_LEN 32
#define ROOM_CAPACITY 15
#define MAX_UPLOAD_QUEUE 5
#define FILE_CHUNK_SIZE 4096

typedef struct {
    int sock;
    char username[USERNAME_LEN];
    char room[ROOM_NAME_LEN];
} Client;

typedef struct {
    int sock;
    struct sockaddr_in addr;
} ClientArgs;

typedef struct {
    char filename[256];
    char sender[USERNAME_LEN];
    char receiver[USERNAME_LEN];
    long file_size;
    time_t queue_time;
} FileTransfer;

Client *clients[MAX_CLIENTS];
pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;
sem_t upload_slots;                     
pthread_mutex_t upload_mutex = PTHREAD_MUTEX_INITIALIZER;
atomic_int shutdown_requested = 0;
int server_fd = -1;

// File type validation
int is_valid_file_type(const char* filename) {
    char* ext = strrchr(filename, '.');
    if (!ext) return 0;
    
    // Convert extension to lowercase for comparison
    char ext_lower[10];
    strncpy(ext_lower, ext, sizeof(ext_lower));
    for (int i = 0; ext_lower[i]; i++) {
        ext_lower[i] = tolower(ext_lower[i]);
    }
    
    return (strcmp(ext_lower, ".txt") == 0 || 
            strcmp(ext_lower, ".pdf") == 0 || 
            strcmp(ext_lower, ".jpg") == 0 || 
            strcmp(ext_lower, ".png") == 0);
}

// Room name validation
int is_valid_room_name(const char* room) {
    if (strlen(room) > 32 || strlen(room) == 0) return 0;
    for (int i = 0; room[i]; i++) {
        if (!isalnum(room[i])) return 0;
    }
    return 1;
}

void add_client(Client *cl) {
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!clients[i]) {
            clients[i] = cl;
            break;
        }
    }
    pthread_mutex_unlock(&clients_mutex);
}

long time_diff_sec(time_t start, time_t end) {
    return (long)difftime(end, start);
}

void remove_client(int sock) {
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] && clients[i]->sock == sock) {
            free(clients[i]);
            clients[i] = NULL;
            break;
        }
    }
    pthread_mutex_unlock(&clients_mutex);
}

int username_exists(const char *username) {
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] && strcmp(clients[i]->username, username) == 0) {
            pthread_mutex_unlock(&clients_mutex);
            return 1;
        }
    }
    pthread_mutex_unlock(&clients_mutex);
    return 0;
}

int room_user_count(const char *room_name) {
    int count = 0;
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] && strcmp(clients[i]->room, room_name) == 0) {
            count++;
        }
    }
    pthread_mutex_unlock(&clients_mutex);
    return count;
}

void log_to_file(const char *entry) {
    FILE *log_fp = fopen("server.log", "a");
    if (!log_fp) return;

    time_t now = time(NULL);
    struct tm *t = localtime(&now);
    char timestamp[32];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", t);

    fprintf(log_fp, "%s - %s\n", timestamp, entry);
    fclose(log_fp);
}

char *generate_unique_filename(const char *filename) {
    static char new_filename[BUFFER_SIZE];
    char base[BUFFER_SIZE], ext[BUFFER_SIZE];
    strcpy(new_filename, filename);
    
    char *dot = strrchr(filename, '.');
    if (dot) {
        strcpy(ext, dot);
        strncpy(base, filename, dot - filename);
        base[dot - filename] = '\0';
    } else {
        strcpy(base, filename);
        ext[0] = '\0';
    }
    
    int suffix = 1;
    while (access(new_filename, F_OK) == 0) {
        snprintf(new_filename, sizeof(new_filename), "%s_%d%s", base, suffix++, ext);
    }
    return new_filename;
}

// Enhanced file transfer function
int transfer_file(int sender_sock, int receiver_sock, const char* filename, const char* sender_name, const char* receiver_name) {
    FILE *source_file = fopen(filename, "rb");
    if (!source_file) {
        return -1;
    }
    
    // Generate unique filename for receiver
    char *unique_filename = generate_unique_filename(filename);
    FILE *dest_file = fopen(unique_filename, "wb");
    if (!dest_file) {
        fclose(source_file);
        return -1;
    }
    
    // Get file size
    fseek(source_file, 0, SEEK_END);
    long file_size = ftell(source_file);
    fseek(source_file, 0, SEEK_SET);
    
    // Transfer file in chunks
    char file_buffer[FILE_CHUNK_SIZE];
    size_t bytes_read;
    long total_transferred = 0;
    
    while ((bytes_read = fread(file_buffer, 1, FILE_CHUNK_SIZE, source_file)) > 0) {
        fwrite(file_buffer, 1, bytes_read, dest_file);
        total_transferred += bytes_read;
        
        // Simulate network delay proportional to file size
        usleep(1000); // 1ms delay per chunk
    }
    
    fclose(source_file);
    fclose(dest_file);
    
    // Notify receiver about the file
    char notify_msg[BUFFER_SIZE];
    snprintf(notify_msg, sizeof(notify_msg), 
             "\033[32m[FILE RECEIVED from %s]: %s (%ld bytes)\033[0m\n", 
             sender_name, unique_filename, file_size);
    send(receiver_sock, notify_msg, strlen(notify_msg), 0);
    
    // Notify sender about success
    char success_msg[BUFFER_SIZE];
    snprintf(success_msg, sizeof(success_msg), 
             "\033[32m[Server]: File '%s' sent successfully to %s (saved as %s)\033[0m\n", 
             filename, receiver_name, unique_filename);
    send(sender_sock, success_msg, strlen(success_msg), 0);
    
    return 0;
}

void *handle_client(void *arg) {
    ClientArgs *args = (ClientArgs *)arg;
    int sock = args->sock;
    struct sockaddr_in client_addr = args->addr;
    free(arg);
    char logbuf[512];
    char buffer[BUFFER_SIZE], username[USERNAME_LEN];
    memset(username, 0, sizeof(username));

    char ip_str[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &(client_addr.sin_addr), ip_str, INET_ADDRSTRLEN);

    
    while (1) {
        send(sock, "\033[33mEnter your username (max 15 chars, alphanumeric only): \033[0m", 65, 0);
        int len = recv(sock, username, USERNAME_LEN, 0);
        if (len <= 0) return NULL;
        username[strcspn(username, "\r\n")] = 0;
        
        int valid = 1;
        if (strlen(username) == 0 || strlen(username) > 15) {
            valid = 0;
        } else {
            for (int i = 0; i < strlen(username); i++) {
                if (!isalnum(username[i])) {
                    valid = 0;
                    break;
                }
            }
        }
        
        if (!valid) {
            send(sock, "\033[31m[ERROR] Invalid username format. Try again.\033[0m\n", 54, 0);
            memset(username, 0, sizeof(username));
            continue;
        }
        
        if (username_exists(username)) {
            send(sock, "\033[31m[ERROR] Username already taken. Choose another.\033[0m\n", 58, 0);
            snprintf(logbuf, sizeof(logbuf), "[REJECTED] Duplicate username attempted: %s", username);
            log_to_file(logbuf);
            printf("[REJECTED] Duplicate username attempted: %s\n", username);
            memset(username, 0, sizeof(username));
            continue;
        }
        
        break;
    }

    Client *cl = (Client *)malloc(sizeof(Client));
    cl->sock = sock;
    strncpy(cl->username, username, USERNAME_LEN);
    cl->room[0] = '\0';
    add_client(cl);

    printf("[CONNECT] New client connected: %s from %s\n", cl->username, ip_str);
    snprintf(logbuf, sizeof(logbuf), "[LOGIN] user '%s' connected from %s", cl->username, ip_str);
    log_to_file(logbuf);
    
    // Send welcome message with commands
    char welcome_msg[BUFFER_SIZE];
    snprintf(welcome_msg, sizeof(welcome_msg), 
             "\033[32m[Server]: Welcome %s! Available commands:\n"
             "/join <room> - Join a room\n"
             "/leave - Leave current room\n"
             "/broadcast <message> - Send message to room\n"
             "/whisper <user> <message> - Private message\n"
             "/sendfile <filename> <user> - Send file\n"
             "/exit - Disconnect\033[0m\n", cl->username);
    send(sock, welcome_msg, strlen(welcome_msg), 0);

    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        int bytes = recv(sock, buffer, BUFFER_SIZE, 0);
        if (bytes <= 0) {
            printf("[DISCONNECT] user '%s' lost connection. Cleaned up resources.\n", cl->username);
            snprintf(logbuf, sizeof(logbuf), "[DISCONNECT] user '%s' lost connection. Cleaned up resources.", cl->username);
            log_to_file(logbuf);
            break;
        }
        buffer[strcspn(buffer, "\r\n")] = 0;

        // JOIN command with room validation
        if (strncmp(buffer, "/join ", 6) == 0) {
            char temp_room[ROOM_NAME_LEN];
            strncpy(temp_room, buffer + 6, ROOM_NAME_LEN - 1);
            temp_room[ROOM_NAME_LEN - 1] = '\0';
            
            // Validate room name
            if (!is_valid_room_name(temp_room)) {
                send(sock, "\033[31m[ERROR] Invalid room name. Use alphanumeric characters only (max 32 chars).\033[0m\n", 90, 0);
                continue;
            }

            if (room_user_count(temp_room) >= ROOM_CAPACITY) {
                snprintf(buffer, sizeof(buffer), "\033[31m[ERROR] Room '%s' is full (max %d users).\033[0m\n", temp_room, ROOM_CAPACITY);
                send(sock, buffer, strlen(buffer), 0);
                snprintf(logbuf, sizeof(logbuf), "[REJECT] %s tried to join full room '%s'", cl->username, temp_room);
                log_to_file(logbuf);
            } else {
                if (strlen(cl->room) > 0) {
                    snprintf(logbuf, sizeof(logbuf), "[ROOM] user '%s' left room '%s', joined '%s'", cl->username, cl->room, temp_room);
                    printf("[ROOM] user '%s' left room '%s', joined '%s'\n", cl->username, cl->room, temp_room);
                } else {
                    snprintf(logbuf, sizeof(logbuf), "[JOIN] user '%s' joined room '%s'", cl->username, temp_room);
                    printf("[JOIN] user '%s' joined room '%s'\n", cl->username, temp_room);
                }
                strncpy(cl->room, temp_room, ROOM_NAME_LEN);
                snprintf(buffer, sizeof(buffer), "\033[32m[Server]: You joined room '%s' (%d/%d users)\033[0m\n", 
                         cl->room, room_user_count(cl->room), ROOM_CAPACITY);
                send(sock, buffer, strlen(buffer), 0);
                log_to_file(logbuf);
            }
            continue;
        }

        // LEAVE command
        if (strcmp(buffer, "/leave") == 0) {
            if (strlen(cl->room) == 0) {
                send(sock, "\033[31m[ERROR] You are not in any room.\033[0m\n", 45, 0);
                continue;
            }
            snprintf(logbuf, sizeof(logbuf), "[ROOM] user '%s' left room '%s'", cl->username, cl->room);
            printf("[ROOM] user '%s' left room '%s'\n", cl->username, cl->room);
            log_to_file(logbuf);
            cl->room[0] = '\0';
            send(sock, "\033[32m[Server]: You have left the room.\033[0m\n", 46, 0);
            continue;
        }

        // EXIT command
        if (strcmp(buffer, "/exit") == 0) {
            send(sock, "\033[32m[Server]: Disconnected. Goodbye!\033[0m\n", 44, 0);
            snprintf(logbuf, sizeof(logbuf), "[DISCONNECT] user '%s' exited.", cl->username);
            printf("[DISCONNECT] user '%s' exited.\n", cl->username);
            log_to_file(logbuf);
            break;
        }

        // Check if user is in a room for room-based commands
        if (strlen(cl->room) == 0 && (strncmp(buffer, "/broadcast", 10) == 0 || strncmp(buffer, "/whisper", 8) == 0 || strncmp(buffer, "/sendfile", 9) == 0)) {
            send(sock, "\033[31m[ERROR] You must join a room first.\033[0m\n", 48, 0);
            continue;
        }

        // BROADCAST command
        if (strncmp(buffer, "/broadcast ", 11) == 0) {
            char *msg = buffer + 11;
            if (strlen(msg) == 0) {
                send(sock, "\033[31m[ERROR] Empty message.\033[0m\n", 35, 0);
                continue;
            }
            
            int recipients = 0;
            pthread_mutex_lock(&clients_mutex);
            for (int i = 0; i < MAX_CLIENTS; i++) {
                if (clients[i] && strcmp(clients[i]->room, cl->room) == 0 && clients[i]->sock != sock) {
                    char msg_out[BUFFER_SIZE];
                    snprintf(msg_out, sizeof(msg_out), "\033[36m[%s@%s]: %s\033[0m\n", cl->username, cl->room, msg);
                    send(clients[i]->sock, msg_out, strlen(msg_out), 0);
                    recipients++;
                }
            }
            pthread_mutex_unlock(&clients_mutex);
            
            snprintf(buffer, sizeof(buffer), "\033[32m[Server]: Message sent to %d users in room '%s'\033[0m\n", recipients, cl->room);
            send(sock, buffer, strlen(buffer), 0);
            printf("[BROADCAST] '%s' broadcasted to room: %s (%d recipients)\n", cl->username, cl->room, recipients);
            snprintf(logbuf, sizeof(logbuf), "[BROADCAST] user '%s': %s", cl->username, msg);
            log_to_file(logbuf);
            continue;
        }

        // WHISPER command
        if (strncmp(buffer, "/whisper ", 9) == 0) {
            char *args = buffer + 9;
            char target[USERNAME_LEN] = {0};
            char msg[BUFFER_SIZE] = {0};

            if (sscanf(args, "%15s %[^\n]", target, msg) != 2) {
                send(sock, "\033[31m[ERROR] Usage: /whisper <user> <message>\033[0m\n", 54, 0);
                continue;
            }

            int found = 0;
            pthread_mutex_lock(&clients_mutex);
            for (int i = 0; i < MAX_CLIENTS; i++) {
                if (clients[i] && strcmp(clients[i]->username, target) == 0) {
                    char msg_out[BUFFER_SIZE];
                    snprintf(msg_out, sizeof(msg_out), "\033[35m[whisper from %s]: %s\033[0m\n", cl->username, msg);
                    send(clients[i]->sock, msg_out, strlen(msg_out), 0);
                    found = 1;
                    break;
                }
            }
            pthread_mutex_unlock(&clients_mutex);

            if (found) {
                snprintf(buffer, sizeof(buffer), "\033[32m[Server]: Whisper sent to %s\033[0m\n", target);
                send(sock, buffer, strlen(buffer), 0);
                snprintf(logbuf, sizeof(logbuf), "[WHISPER] %s sent whisper to %s", cl->username, target);
                log_to_file(logbuf);
            } else {
                snprintf(buffer, sizeof(buffer), "\033[31m[ERROR] User '%s' not found.\033[0m\n", target);
                send(sock, buffer, strlen(buffer), 0);
            }
            continue;
        }

        
        if (strncmp(buffer, "/sendfile ", 10) == 0) {
            char *args = buffer + 10;
            char target_copy[USERNAME_LEN] = {0};
            char filename_copy[BUFFER_SIZE] = {0};

            if (sscanf(args, "%1023s %15s", filename_copy, target_copy) != 2) {
                send(sock, "\033[31m[ERROR] Usage: /sendfile <filename> <username>\033[0m\n", 58, 0);
                continue;
            }

            // Check file type validation
            if (!is_valid_file_type(filename_copy)) {
                send(sock, "\033[31m[ERROR] Invalid file type. Only .txt, .pdf, .jpg, .png files allowed.\033[0m\n", 82, 0);
                snprintf(logbuf, sizeof(logbuf), "[ERROR] Invalid file type '%s' from user '%s'", filename_copy, cl->username);
                log_to_file(logbuf);
                continue;
            }

            struct stat st;
            if (stat(filename_copy, &st) != 0) {
                snprintf(buffer, sizeof(buffer), "\033[31m[ERROR] File '%s' not found.\033[0m\n", filename_copy);
                send(sock, buffer, strlen(buffer), 0);
                continue;
            }

            if (st.st_size > MAX_FILE_SIZE) {
                snprintf(buffer, sizeof(buffer), "\033[31m[ERROR] File '%s' exceeds 3MB limit.\033[0m\n", filename_copy);
                send(sock, buffer, strlen(buffer), 0);
                snprintf(logbuf, sizeof(logbuf), "[ERROR] File '%s' from user '%s' exceeds size limit.", filename_copy, cl->username);
                log_to_file(logbuf);
                continue;
            }

            // Find target user in same room
            int found = 0, target_sock = -1;
            pthread_mutex_lock(&clients_mutex);
            for (int i = 0; i < MAX_CLIENTS; i++) {
                if (clients[i] && strcmp(clients[i]->username, target_copy) == 0 && strcmp(clients[i]->room, cl->room) == 0) {
                    found = 1;
                    target_sock = clients[i]->sock;
                    break;
                }
            }
            pthread_mutex_unlock(&clients_mutex);

            if (!found) {
                snprintf(buffer, sizeof(buffer), "\033[31m[ERROR] User '%s' not found in your room.\033[0m\n", target_copy);
                send(sock, buffer, strlen(buffer), 0);
                continue;
            }

            // Wait for upload slot
            time_t queue_start = time(NULL);
            send(sock, "\033[33m[Server]: Waiting for upload slot...\033[0m\n", 49, 0);
            
            sem_wait(&upload_slots);  // Block until slot available
            time_t queue_end = time(NULL);
            long wait_time = time_diff_sec(queue_start, queue_end);

            snprintf(logbuf, sizeof(logbuf), "[FILE-QUEUE] Upload '%s' from '%s' to '%s' started after %ld seconds in queue", 
                     filename_copy, cl->username, target_copy, wait_time);
            log_to_file(logbuf);

            // Perform actual file transfer
            if (transfer_file(sock, target_sock, filename_copy, cl->username, target_copy) == 0) {
                snprintf(logbuf, sizeof(logbuf), "[SEND FILE] '%s' sent from %s to %s (success)", 
                         filename_copy, cl->username, target_copy);
                log_to_file(logbuf);
                printf("[FILE TRANSFER] '%s' sent from %s to %s\n", filename_copy, cl->username, target_copy);
            } else {
                snprintf(buffer, sizeof(buffer), "\033[31m[ERROR] File transfer failed.\033[0m\n");
                send(sock, buffer, strlen(buffer), 0);
                snprintf(logbuf, sizeof(logbuf), "[ERROR] File transfer failed: '%s' from %s to %s", 
                         filename_copy, cl->username, target_copy);
                log_to_file(logbuf);
            }

            sem_post(&upload_slots);  // Release upload slot
            continue;
        }

        // Unknown command
        send(sock, "\033[31m[ERROR] Unknown command. Type a command starting with '/' or join a room first.\033[0m\n", 94, 0);
    }

    close(sock);
    remove_client(sock);
    return NULL;
} 

void handle_sigint(int sig) {
    shutdown_requested = 1;
    log_to_file("[SHUTDOWN] SIGINT received. Disconnecting clients and shutting down.");
    printf("\n[SHUTDOWN] SIGINT received. Disconnecting all clients...\n");

    // Count connected clients
    int client_count = 0;
    pthread_mutex_lock(&clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i]) {
            client_count++;
            send(clients[i]->sock, "\033[31m[Server]: Server is shutting down.\033[0m\n", 47, 0);
            close(clients[i]->sock);
            free(clients[i]);
            clients[i] = NULL;
        }
    }
    pthread_mutex_unlock(&clients_mutex);

    char shutdown_log[256];
    snprintf(shutdown_log, sizeof(shutdown_log), "[SHUTDOWN] SIGINT received. Disconnecting %d clients, saving logs.", client_count);
    log_to_file(shutdown_log);

    // Clean up
    if (server_fd != -1) close(server_fd);
    sem_destroy(&upload_slots);
    printf("[SHUTDOWN] Server resources cleaned. %d clients disconnected. Exiting.\n", client_count);
    exit(0);
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        printf("Usage: ./chatserver <port>\n");
        exit(1);
    }

    signal(SIGINT, handle_sigint);
    
    // Initialize semaphore for upload queue
    sem_init(&upload_slots, 0, MAX_UPLOAD_QUEUE);
    
    struct sockaddr_in address;
    int opt = 1, addrlen = sizeof(address);
    pthread_t tid;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(atoi(argv[1]));

    bind(server_fd, (struct sockaddr *)&address, sizeof(address));
    listen(server_fd, MAX_CLIENTS);
    
    printf("=== Multi-threaded Chat and File Server ===\n");
    printf("Server listening on port %s...\n", argv[1]);
    printf("Max clients: %d, Room capacity: %d, Upload queue: %d\n", 
           MAX_CLIENTS, ROOM_CAPACITY, MAX_UPLOAD_QUEUE);
    printf("Supported file types: .txt, .pdf, .jpg, .png (max 3MB)\n");
    printf("Press Ctrl+C to shutdown gracefully.\n");
    printf("==========================================\n");

    // Log server startup
    char startup_log[256];
    snprintf(startup_log, sizeof(startup_log), "[STARTUP] Server started on port %s", argv[1]);
    log_to_file(startup_log);

    while (!shutdown_requested) {
        int new_socket = accept(server_fd, (struct sockaddr *)&address, (socklen_t *)&addrlen);
        if (shutdown_requested) break;
        if (new_socket < 0) continue;

        ClientArgs *args = malloc(sizeof(ClientArgs));
        args->sock = new_socket;
        args->addr = address;

        pthread_create(&tid, NULL, handle_client, args);
        pthread_detach(tid);
    }

    handle_sigint(SIGINT);
    return 0;
}

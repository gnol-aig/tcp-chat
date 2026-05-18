#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netdb.h>
#include <arpa/inet.h>
#include <sys/wait.h>
#include <signal.h>
#include <poll.h>
#include <fcntl.h>

#define PORT "9034"
#define BACKLOG 10

int get_listener_socket() {
    int sockfd;
    int opt = 1;
    struct addrinfo hints, *servinfo, *p;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    if (getaddrinfo(NULL, PORT, &hints, &servinfo) != 0) {
        printf("getaddrinfo error");
        return -1;
    }

    for (p = servinfo; p != NULL; p = p->ai_next) {
        sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (sockfd == -1) {
            printf("socket init error\n");
            continue;
        }

        if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt) == -1) {
            printf("sock opt error");
            return -1;
        }

        if (bind(sockfd, p->ai_addr, p->ai_addrlen) == -1) {
            close(sockfd);
            printf("bind error");
            continue;
        }

        break;
    }

    freeaddrinfo(servinfo);

    if (p == NULL) {
        printf("Server failed to bind");
        return -1;
    }

    if (listen(sockfd, BACKLOG) == -1) {
        printf("Server listen failed");
        return -1;
    }


    return sockfd;
}

void add_to_pfds(struct pollfd **pfds, int new_fd, int *count, int *poll_size) {
    if (*count == *poll_size) {
        *poll_size *= 2;
        *pfds = realloc(*pfds, sizeof(**pfds) * *poll_size);
    }

    (*pfds)[*count].fd = new_fd;
    (*pfds)[*count].events = POLLIN;
    (*pfds)[*count].revents = 0;

    (*count)++;
}

void *get_in_addr(struct sockaddr *sa)
{
    if (sa->sa_family == AF_INET) {
        return &(((struct sockaddr_in*)sa)->sin_addr);
    }

    return &(((struct sockaddr_in6*)sa)->sin6_addr);
}

void delete_from_pfds(struct pollfd pfds[], int i, int *count) {
    pfds[i] = pfds[*count-1];

    (*count)--;
}

void handle_new_connection(int sockfd, struct pollfd **pfds, int *pfds_size, int *count) {
    struct sockaddr_storage their_addr;
    socklen_t addr_size = sizeof their_addr;
    char remote_ip[INET6_ADDRSTRLEN];

    int new_fd = accept(sockfd, (struct sockaddr*)&their_addr, &addr_size);

    if (new_fd == -1) {
        perror("accept");
    } else {
        add_to_pfds(pfds, new_fd, count, pfds_size);

        fcntl(new_fd, F_SETFL, O_NONBLOCK);

        inet_ntop(their_addr.ss_family, get_in_addr((struct sockaddr *)&their_addr), remote_ip, sizeof remote_ip);
        printf("server: got connection from %s\n", remote_ip);
    }
}

void handle_client_data(int sock_fd, struct pollfd *pfds, int *count, int *pfds_i) {
    char buf[256];

    int sender_fd = pfds[*pfds_i].fd;

    int nbytes = recv(sender_fd, buf, sizeof buf, 0);


    if (nbytes == 0) {
        printf("server: fd %d disconnected\n", sender_fd);
        close(sender_fd);
        delete_from_pfds(pfds, *pfds_i, count);
        (*pfds_i)--;
    } else if (nbytes == -1) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        perror("recv");
        close(sender_fd);
        delete_from_pfds(pfds, *pfds_i, count);
        (*pfds_i)--;
    } else {
        printf("pollserver: recv from fd %d: %.*s", sender_fd, nbytes, buf);

        for (int j = 0; j < *count; j++) {
            int dest_fd = pfds[j].fd;

            if (dest_fd != sock_fd && dest_fd != sender_fd) {
                int sent_bytes = send(dest_fd, buf, nbytes, 0);

                if (sent_bytes <= 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        return;
                    }
                    
                    perror("send");
                }
            }
        }
    }
}

void process_connections(int sock_fd, struct pollfd **pfds, int* pfds_size, int* count) {
    for (int i = 0; i < *count; i++) {
        struct pollfd *pfd = &(*pfds)[i];

        if (pfd->revents == 0)
            continue;

        if (pfd->fd == sock_fd) {
            handle_new_connection(sock_fd,
                                  pfds,
                                  pfds_size,
                                  count);
        } else {
            if (pfd->revents & POLLIN) {
                int old_fd = (*pfds)[i].fd;
                handle_client_data(sock_fd,
                                   *pfds,
                                   count,
                                   &i);

                if (i < 0 || (*pfds)[i].fd != old_fd) continue;  
            }

            if (pfd->revents & (POLLHUP | POLLERR)) {
                close(pfd->fd);
                delete_from_pfds(*pfds, i, count);
                i--;
            }
    }
}
}

int main() {
    int listener;

    int pfds_size = 5;
    int pfds_count = 0;
    struct pollfd *pfds = malloc(sizeof *pfds * pfds_size);

    listener = get_listener_socket();

    if (listener == -1) {
        fprintf(stderr, "error getting listening socket\n");
        exit(1);
    }

    pfds[0].fd = listener;
    pfds[0].events = POLLIN;

    pfds_count++;

    puts("pollserver: waiting for connections...");

    for (;;) {
        int poll_count = poll(pfds, pfds_count, -1);

        if (poll_count == -1) {
            perror("poll");
            exit(1);
        }

        process_connections(listener, &pfds, &pfds_size, &pfds_count);
    }

    free(pfds);

    return 0;
}


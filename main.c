#include "connections.h"
#include <arpa/inet.h>
#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#define RMAX 4095
#define HMAX 1024
#define BMAX 1025
#define SMAX 1024
#define RUNNING 1
#define EMAX 10

typedef struct {
    int clientfd;
    int filefd;
} Connection;

static char request[RMAX+1];

static int HSIZE = 0;
static char header[HMAX+1];

static int BSIZE = 0;
static char body[BMAX+1];

static int SSIZE = 0;
static char storage[SMAX];

int epfd = -1;

static int
open_listenfd(int port)
{
    int listenfd = -1;
    if ((listenfd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("socket failed\n");
        return -1;
    }

    int optval = 1;
    setsockopt(listenfd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof(optval));

    struct sockaddr_in server;
    server.sin_family = AF_INET;
    server.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &server.sin_addr);

    if (bind(listenfd, (struct sockaddr*)&server, sizeof(server)) < 0) {
        perror("bind failed\n");
        return -1;
    }

    if (listen(listenfd, 10) < 0) {
        perror("listen failed\n");
        return -1;
    }

    return listenfd;
}

static int
accept_connection(int listenfd)
{
    static struct sockaddr_in client;
    static socklen_t csize;
    memset(&client, 0x00, sizeof(client));
    memset(&csize, 0x00, sizeof(csize));

    return accept(listenfd, (struct sockaddr*)&client, &csize);
}

static ssize_t
Send(int socket, const void * buffer, size_t size, int flags)
{
    ssize_t nbytes;
    if ((nbytes = send(socket, buffer, size, flags)) < 0) {
        perror("send");
        return 0;
    }
    return nbytes;
}

static void
send_data(int clientfd, char buf[], int size)
{
    ssize_t amt, total = 0;
    do {
        amt = Send(clientfd, buf + total, size - total, 0);
        total += amt;
    } while (total < size);
}

static void
send_response(Connection * conn)
{
    int clientfd = conn->clientfd;

    send_data(clientfd, header, HSIZE);
    send_data(clientfd, body, BSIZE);

    close(clientfd);
    free(conn);
}

static void
send_error(Connection * conn)
{
    int clientfd = conn->clientfd;

    send_data(clientfd, header, HSIZE);

    close(clientfd);
    free(conn);
}

static void
handle_htping(Connection * conn)
{
    BSIZE = snprintf(body, BMAX, "pong");
    HSIZE = snprintf(header, HMAX, "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n");
    send_response(conn);
}

static void
handle_headers(Connection * conn)
{   
    char *start = strstr(request, "\r\n") + 2;
    char *end = strstr(request, "\r\n\r\n");

    if (!end) {
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 400 Bad Request\r\n\r\n");
        send_error(conn);
        return;
    }

    if (end - start > BMAX) {
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 413 Request Entity Too Large\r\n\r\n");
        send_error(conn);
        return;
    }

    *end = '\0';
    BSIZE = snprintf(body, BMAX, "%s", start);
    HSIZE = snprintf(header, HMAX, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", BSIZE);
    send_response(conn);
}

static void
handle_data(Connection * conn)
{
    char *content_len = strstr(request, "Content-Length:");
    int temp_SSIZE = 0;
    sscanf(content_len, "Content-Length: %d\r\n", &temp_SSIZE);

    if (temp_SSIZE > SMAX) {
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 413 Request Entity Too Large\r\n\r\n");
        send_error(conn);
        return;
    }

    SSIZE = temp_SSIZE;
    memcpy(storage, strstr(request, "\r\n\r\n") + 4, SSIZE);
    memcpy(body, storage, SSIZE);
    BSIZE = SSIZE;
    HSIZE = snprintf(header, HMAX, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", BSIZE);
    send_response(conn);
}

static void
handle_read(Connection * conn)
{
    if (SSIZE < 1) {
        BSIZE = snprintf(body, BMAX, "(NULL)");
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", BSIZE);
    } else {
        memcpy(body, storage, SSIZE);
        BSIZE = SSIZE;
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n", BSIZE);
    }

    send_response(conn);
}

static void
handle_file(Connection * conn)
{
    int clientfd = conn->clientfd;
    char filename[50];
    sscanf(request, "GET /%s", filename);
    int fd = open(filename, O_RDONLY);

    if (fd < 0) {
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 404 Not Found\r\n\r\n");
        send_error(conn);
        return;
    }

    struct stat buf;
    fstat(fd, &buf);

    if (!S_ISREG(buf.st_mode)) {
        HSIZE = snprintf(header, HMAX, "HTTP/1.1 404 Not Found\r\n\r\n");
        send_error(conn);
        return;
    }

        
    HSIZE = snprintf(header, HMAX, "HTTP/1.1 200 OK\r\nContent-Length: %ld\r\n\r\n", buf.st_size);
    send_data(clientfd, header, HSIZE);

    conn->filefd = fd;

    static struct epoll_event Event;
    memset(&Event, 0x00, sizeof(Event));
    Event.events = EPOLLOUT;
    Event.data.ptr = conn;

    epoll_ctl(epfd, EPOLL_CTL_ADD, clientfd, &Event);
}

static void
handle_error(Connection * conn)
{
    HSIZE = snprintf(header, HMAX, "HTTP/1.1 400 Bad Request\r\n\r\n");
    send_error(conn);
}

static void
handle_request(Connection * conn)
{
    int clientfd = conn->clientfd;
    ssize_t nbytes = recv(clientfd, request, RMAX, 0);
    if (nbytes <= 0) return;
    request[nbytes] = '\0';

    if (!strncmp(request, "GET /ping", 11)) {
        handle_htping(conn);
    } else if (!strncmp(request, "GET /headers", 12)) {
        handle_headers(conn);
    } else if (!strncmp(request, "POST /data", 10)) {
        handle_data(conn);
    } else if (!strncmp(request, "GET /read", 9)) {
        handle_read(conn);
    } else if (!strncmp(request, "GET /", 5)) {
        handle_file(conn);
    } else {
        handle_error(conn);
    }
}

int
main(int argc, char * argv[])
{
    assert(argc == 2);
    int port = atoi(argv[1]);
    int listenfd = -1;

    if ((listenfd = open_listenfd(port)) < 0) {
        perror("open_listenfd failed\n");
        return -1;
    }

    epfd = epoll_create1(0);

    Connection conn;
    conn.clientfd = listenfd;
    conn.filefd = -1;

    static struct epoll_event Event;
    memset(&Event, 0x00, sizeof(Event));
    Event.events = EPOLLIN;
    Event.data.ptr = &conn;

    epoll_ctl(epfd, EPOLL_CTL_ADD, listenfd, &Event);

    static struct epoll_event Events[EMAX];
    
    while (RUNNING) {
        int nfds = epoll_wait(epfd, Events, EMAX, -1);

        for (int i = 0; i < nfds; ++i) {
            Connection * conn = (Connection*)Events[i].data.ptr;
            int fd = conn->clientfd;

            if (Events[i].events == EPOLLIN) {
                if (fd == listenfd) {
                    int clientfd = accept_connection(listenfd);
                    
                    Connection * conn = malloc(sizeof(Connection));
                    conn->clientfd = clientfd;
                    conn->filefd = -1;

                    memset(&Event, 0x00, sizeof(Event));
                    Event.events = EPOLLIN;
                    Event.data.ptr = conn;

                    epoll_ctl(epfd, EPOLL_CTL_ADD, clientfd, &Event);
                } else {
                    Connection * conn = (Connection*)Events[i].data.ptr;
                    epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL);
                    handle_request(conn);
                }
            } else {
                BSIZE = read(conn->filefd, body, BMAX);

                if (BSIZE > 0) {
                    send_data(conn->clientfd, body, BSIZE);
                } else {
                    epoll_ctl(epfd, EPOLL_CTL_DEL, conn->clientfd, NULL);
                    close(conn->filefd);
                    close(conn->clientfd);
                    free(conn);
                }
            }
        }
    }

    return EXIT_SUCCESS;
}

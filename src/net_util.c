//
// Created by Sleyter Angulo on 9/14/26.
//

#include "net_util.h"
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <errno.h>

int nu_listen(unsigned short port, int backlog)
{
    int file_descriptor = socket(AF_INET, SOCK_STREAM, 0);
    if (file_descriptor < 0)
    {
        perror("socket");
        return -1;
    }

    int yes = 1;
    if (setsockopt(file_descriptor, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0)
    {
        perror("setsockopt");
        close(file_descriptor);
        return -1;
    }

    struct sockaddr_in server_address;
    memset(&server_address, 0, sizeof(server_address));
    server_address.sin_family = AF_INET;
    server_address.sin_addr.s_addr = htonl(INADDR_ANY);
    server_address.sin_port = htons(port);

    if (bind(file_descriptor, (struct sockaddr*)&server_address, sizeof(server_address)) < 0)
    {
        perror("bind");
        close(file_descriptor);
        return -1;
    }

    if (listen(file_descriptor, backlog) < 0)
    {
        perror("listen");
        close(file_descriptor);
        return -1;
    }

    return file_descriptor;
}

int nu_write_all(int file_descriptor, const void* buffer, size_t size)
{
    const char *p = buffer;
    size_t sent = 0;

    while (sent < size) {
        ssize_t n = write(file_descriptor, p + sent, size - sent);
        if (n < 0) {
            if (errno == EINTR)
                continue;          /* interrupted by a signal: retry */
            perror("write");
            return -1;
        }
        sent += (size_t)n;
    }
    return 0;
}


ssize_t nu_read_line(int fd, char *buf, size_t cap) {
    size_t len = 0;
    while (len < cap - 1) {
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        if (c == '\n') {
            if (len > 0 && buf[len - 1] == '\r') len--;
            buf[len] = '\0';
            return (ssize_t)len;
        }
        buf[len++] = c;
    }
    return -1;
}

int nu_connect(const char *host, unsigned short port){

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);

    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        fprintf(stderr, "invalid address '%s'\n", host);
        close(fd);
        return -1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(fd);
        return -1;
    }

    return fd;
}

int json_get_string(const char *json, const char *key, char *out, size_t max){

    char pattern[80];
    snprintf(pattern, sizeof pattern, "\"%s\"", key);
    const char* p = strstr(json, pattern);
   
    if(p == NULL){
        return -1;
    }
    p += strlen(pattern);

    while(*p ==' ' ){
        p++;
    }

    if(*p != ':'){
        return -1;
    }    

    p++;
    while (*p == ' ') {     
        p++;
    }
    if (*p != '"') {        
        return -1;
    }
    p++;                    
    size_t i = 0;
    while(*p != '"' && *p != '\0'){
        if(*p == '\\'){
            p++;
            if(*p == '\0'){
                return -1;
            }
        }
        if(i < max-1){
            out[i++] = *p;
        }
      p++;
    }
 
     if(*p != '"'){
        return -1;
     }
     out[i] = '\0';
     return 0;
}

int json_get_int(const char* json, const char* key, int* out){

    char pattern[80];
    snprintf(pattern, sizeof pattern, "\"%s\"", key);
    const char* p = strstr(json, pattern);
   
    if(p == NULL){
        return -1;
    }
    p += strlen(pattern);

    while(*p ==' ' ){
        p++;
    }
 
    if(*p != ':'){
        return -1;
    }    

    p++;
    while (*p == ' ') {     
        p++;
    }
    char *end = NULL;
    long value = strtol(p, &end, 10);

    if (end == p) {     // no number was found
        return -1;
    }

    *out = (int)value;
    return 0;
}
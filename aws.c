// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"

/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	snprintf(conn->send_buffer, BUFSIZ, "HTTP/1.0 200 OK\r\n\r\n");

	conn->send_len = strlen(conn->send_buffer);
	conn->state = STATE_SENDING_HEADER;
}

static void connection_prepare_send_404(struct connection *conn)
{
	snprintf(conn->send_buffer, BUFSIZ, "HTTP/1.0 404 Not Found\r\n\r\n");

	conn->send_len = strlen(conn->send_buffer);
	conn->state = STATE_SENDING_404;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* Get resource type depending on request path/filename. */
	if (strncmp(conn->request_path, "/static/", 8) == 0)
		return RESOURCE_TYPE_STATIC;

	if (strncmp(conn->request_path, "/dynamic/", 9) == 0)
		return RESOURCE_TYPE_DYNAMIC;

	return RESOURCE_TYPE_NONE;
}

struct connection *connection_create(int sockfd)
{
	/* Initialize connection structure on given socket. */
	struct connection *new_connection = malloc(sizeof(struct connection));

	new_connection->state = STATE_INITIAL;
	new_connection->sockfd = sockfd;
	return new_connection;
}

void connection_start_async_io(struct connection *conn)
{
	/* Start asynchronous operation (read from file).
	 * Used io_submit() for reading data asynchronously.
	 */
	io_set_eventfd(&conn->iocb, conn->eventfd);
	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, BUFSIZ, conn->file_pos);

	conn->file_pos += BUFSIZ;
	conn->piocb[0] = &conn->iocb;

	io_setup(1, &conn->ctx);

	int ret = io_submit(conn->ctx, 1, conn->piocb);

	if (ret < 0) {
		perror("io_submit");
		connection_remove(conn);
		return;
	}

	conn->state = STATE_ASYNC_ONGOING;
}

void connection_remove(struct connection *conn)
{
	/* Remove connection handler. */
	conn->state = STATE_CONNECTION_CLOSED;
	close(conn->sockfd);
	free(conn);
}

void handle_new_connection(void)
{
	/* Handle a new connection request on the server socket. */
	static int sockfd;
	socklen_t addrlen = sizeof(struct sockaddr_in);
	struct sockaddr_in addr;
	struct connection *conn;

	/* Accept new connection. */
	sockfd = accept(listenfd, (SSA *) &addr, &addrlen);
	if (sockfd < 0) {
		perror("accept");
		return;
	}

	/* Set socket to be non-blocking. */
	fcntl(sockfd, F_SETFL, O_NONBLOCK);

	/* Instantiate new connection handler. */
	conn = connection_create(sockfd);

	/* Add socket to epoll. */
	int ret = w_epoll_add_ptr_in(epollfd, sockfd, conn);

	if (ret < 0) {
		perror("w_epoll_add_in");
		return;
	}

	/* Initialize HTTP_REQUEST parser. */
	http_parser_init(&conn->request_parser, HTTP_REQUEST);
}

void receive_data(struct connection *conn)
{
	/* Receive message on socket.
	 * Store message in recv_buffer in struct connection.
	 */
	ssize_t bytes_recv;

	while ((bytes_recv = recv(conn->sockfd, conn->recv_buffer + conn->recv_len, BUFSIZ, 0)) > 0)
		conn->recv_len += bytes_recv;

	conn->state = STATE_REQUEST_RECEIVED;
}

int connection_open_file(struct connection *conn)
{
	/* Open file and update connection fields. */
	int fd = open(conn->request_path + 1, O_RDONLY);

	if (fd < 0) {
		perror("open");
		return -1;
	}

	struct stat file_stats;

	if (fstat(fd, &file_stats) < 0) {
		perror("fstat");
		return -1;
	}

	conn->fd = fd;
	conn->file_size = (size_t)file_stats.st_size;
	return 0;
}

void connection_complete_async_io(struct connection *conn)
{
	/* Complete asynchronous operation; operation returns successfully.
	 * Prepare socket for sending.
	 */
	struct io_event events[1];
	int ret = io_getevents(conn->ctx, 1, 1, events, NULL);

	if (ret < 1) {
		connection_remove(conn);
		return;
	}

	conn->state = STATE_SENDING_DATA;
	conn->send_len = events[0].res;
}

int parse_header(struct connection *conn)
{
	/* Parse the HTTP header and extract the file path. */
	/* Use mostly null settings except for on_path callback. */
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};
	conn->request_parser.data = conn;
	http_parser_execute(&conn->request_parser, &settings_on_path, conn->recv_buffer, conn->recv_len);
	return 0;
}

int connection_send_data(struct connection *conn)
{
	/* Send as much data as possible from the connection send buffer.
	 * Returns the number of bytes sent or -1 if an error occurred
	 */
	conn->state = STATE_SENDING_DATA;
	ssize_t bytes_sent = 0;
	ssize_t total_bytes_sent = 0;

	while (conn->send_len > 0) {
		bytes_sent = send(conn->sockfd, conn->send_buffer + total_bytes_sent, conn->send_len, 0);
		if (bytes_sent >= 0) {
			total_bytes_sent += bytes_sent;
			conn->send_len -= bytes_sent;
		}
	}
	conn->state = STATE_DATA_SENT;
	return total_bytes_sent;
}
enum connection_state connection_send_static(struct connection *conn)
{
	conn->state = STATE_SENDING_DATA;
	ssize_t bytes_sent;
	int ret = connection_open_file(conn);

	if (ret < 0) {
		connection_prepare_send_404(conn);
		connection_send_data(conn);
		return STATE_404_SENT;
	}

	connection_prepare_send_reply_header(conn);
	connection_send_data(conn);
	conn->send_len = conn->file_size;

	while (conn->send_len > 0) {
		bytes_sent = sendfile(conn->sockfd, conn->fd, NULL, conn->send_len);
		if (bytes_sent > 0)
			conn->send_len -= bytes_sent;
	}

	close(conn->fd);
	return STATE_DATA_SENT;
}

int connection_send_dynamic(struct connection *conn)
{
	/* Read data asynchronously.
	 * Returns 0 on success and -1 on error.
	 */
	conn->state = STATE_SENDING_DATA;
	int ret = connection_open_file(conn);

	if (ret < 0) {
		connection_prepare_send_404(conn);
		connection_send_data(conn);
		return -1;
	}

	connection_prepare_send_reply_header(conn);

	while (1) {
		connection_start_async_io(conn);
		connection_complete_async_io(conn);

		if (conn->send_len == 0)
			break;
		connection_send_data(conn);
	}
	conn->state = STATE_DATA_SENT;
	return 0;
}

void handle_input(struct connection *conn)
{
	/* Handle input information: may be a new message or notification of
	 * completion of an asynchronous I/O operation.
	 */
	if ((conn->state == STATE_INITIAL) || (conn->state == STATE_DATA_SENT)) {
		receive_data(conn);
		handle_output(conn);
	} else {
		printf("shouldn't get here %d\n", conn->state);
	}
}

void handle_output(struct connection *conn)
{
	/* Handle output information: may be a new valid requests or notification of
	 * completion of an asynchronous I/O operation or invalid requests.
	 */
	if (conn->state == STATE_REQUEST_RECEIVED) {
		if (parse_header(conn) == 0) {
			conn->res_type = connection_get_resource_type(conn);
			if (conn->res_type == RESOURCE_TYPE_STATIC) {
				conn->state = connection_send_static(conn);
			} else if (conn->res_type == RESOURCE_TYPE_DYNAMIC) {
				connection_send_dynamic(conn);
			} else {
				connection_prepare_send_404(conn);
				connection_send_data(conn);
			}
		} else {
			connection_prepare_send_404(conn);
			connection_send_data(conn);
		}
		connection_remove(conn);
	} else if (conn->state == STATE_ASYNC_ONGOING) {
		connection_complete_async_io(conn);
	} else {
		printf("invalid request");
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	/* Handle new client. There can be input and output connections.
	 * Take care of what happened at the end of a connection.
	 */
	if (event == EPOLLIN)
		handle_input(conn);
	else if (event == EPOLLOUT)
		handle_output(conn);
	else if (event == (EPOLLERR | EPOLLHUP))
		connection_remove(conn);
}

int main(void)
{
	/* Initialize multiplexing. */
	epollfd = w_epoll_create();
	if (epollfd < 0) {
		perror("w_epoll_create");
		return 1;
	}

	/* Create server socket. */
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);
	if (listenfd < 0) {
		perror("tcp_create_listener");
		return 1;
	}

	/* Add server socket to epoll object*/
	int ret = w_epoll_add_fd_in(epollfd, listenfd);

	if (ret < 0) {
		perror("w_epoll_add_fd_in");
		return 1;
	}

	/* server main loop */
	while (1) {
		struct epoll_event rev;

		/* Wait for events. */
		ret = w_epoll_wait_infinite(epollfd, &rev);
		if (ret < 0) {
			perror("w_epoll_wait_infinite");
			return 1;
		}

		/* Switch event types; consider
		 *   - new connection requests (on server socket)
		 *   - socket communication (on connection sockets)
		 */
		if (rev.data.fd == listenfd)
			handle_new_connection();
		else
			handle_client(rev.events, rev.data.ptr);
	}

	return 0;
}

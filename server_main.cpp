// Custom DB — Thin POSIX HTTP Workbench Server
// Delegates all database operations through customdb.h (C ABI)

#include "customdb.h"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

static void sendHttpResponse(int client_fd, int status_code,
                             const std::string &status_text,
                             const std::string &content_type,
                             const std::string &body) {
  std::ostringstream oss;
  oss << "HTTP/1.1 " << status_code << " " << status_text << "\r\n";
  oss << "Content-Type: " << content_type << "\r\n";
  oss << "Content-Length: " << body.size() << "\r\n";
  oss << "Cache-Control: no-cache, no-store, must-revalidate\r\n";
  oss << "Pragma: no-cache\r\n";
  oss << "Expires: 0\r\n";
  oss << "Access-Control-Allow-Origin: *\r\n";
  oss << "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n";
  oss << "Access-Control-Allow-Headers: Content-Type, Accept\r\n";
  oss << "Connection: close\r\n\r\n";
  oss << body;
  std::string resp = oss.str();
  size_t total_sent = 0;
  while (total_sent < resp.size()) {
    ssize_t n = write(client_fd, resp.data() + total_sent,
                      resp.size() - total_sent);
    if (n <= 0)
      break;
    total_sent += static_cast<size_t>(n);
  }
}

static void sendOptionsResponse(int client_fd) {
  std::ostringstream oss;
  oss << "HTTP/1.1 204 No Content\r\n";
  oss << "Access-Control-Allow-Origin: *\r\n";
  oss << "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n";
  oss << "Access-Control-Allow-Headers: Content-Type, Accept\r\n";
  oss << "Content-Length: 0\r\n";
  oss << "Connection: close\r\n\r\n";
  std::string resp = oss.str();
  ssize_t ignored = write(client_fd, resp.data(), resp.size());
  (void)ignored;
}

static bool readFileContents(const std::string &path, std::string &contents) {
  std::ifstream ifs(path, std::ios::binary);
  if (!ifs.is_open())
    return false;
  std::ostringstream oss;
  oss << ifs.rdbuf();
  contents = oss.str();
  return true;
}

static void handleClientConnection(int client_fd, cdb_t *db) {
  std::vector<char> buffer(65536);
  std::string request_data;
  size_t content_length = 0;
  bool headers_complete = false;
  size_t header_end_pos = 0;

  while (true) {
    ssize_t bytes_read = read(client_fd, buffer.data(), buffer.size());
    if (bytes_read <= 0)
      break;
    request_data.append(buffer.data(), static_cast<size_t>(bytes_read));

    if (!headers_complete) {
      header_end_pos = request_data.find("\r\n\r\n");
      if (header_end_pos != std::string::npos) {
        headers_complete = true;
        std::string headers = request_data.substr(0, header_end_pos + 2);
        std::string cl_key = "Content-Length:";
        auto cl_pos = headers.find(cl_key);
        if (cl_pos == std::string::npos) {
          cl_key = "content-length:";
          cl_pos = headers.find(cl_key);
        }
        if (cl_pos != std::string::npos) {
          size_t start = cl_pos + cl_key.size();
          while (start < headers.size() &&
                 (headers[start] == ' ' || headers[start] == '\t'))
            start++;
          size_t end = headers.find("\r\n", start);
          if (end != std::string::npos) {
            try {
              content_length = std::stoul(headers.substr(start, end - start));
            } catch (...) {
              content_length = 0;
            }
          }
        }
      }
    }

    if (headers_complete) {
      size_t body_received = request_data.size() - (header_end_pos + 4);
      if (body_received >= content_length)
        break;
    }
  }

  if (request_data.empty()) {
    close(client_fd);
    return;
  }

  std::istringstream req_stream(request_data);
  std::string method, path, version;
  req_stream >> method >> path >> version;

  std::string body;
  if (headers_complete && header_end_pos + 4 <= request_data.size()) {
    if (content_length > 0) {
      body = request_data.substr(header_end_pos + 4, content_length);
    } else {
      body = request_data.substr(header_end_pos + 4);
    }
  }

  if (method == "OPTIONS") {
    sendOptionsResponse(client_fd);
    close(client_fd);
    return;
  }

  // Route: POST /query
  if (method == "POST" && (path == "/query" || path == "/api/query")) {
    std::string sql;
    auto pos = body.find("\"sql\"");
    if (pos != std::string::npos) {
      auto colon = body.find(':', pos);
      if (colon != std::string::npos) {
        auto start_q = body.find('"', colon);
        if (start_q != std::string::npos) {
          size_t end_q = start_q + 1;
          while (end_q < body.size()) {
            if (body[end_q] == '"' && body[end_q - 1] != '\\')
              break;
            end_q++;
          }
          sql = body.substr(start_q + 1, end_q - start_q - 1);
          std::string unescaped;
          for (size_t i = 0; i < sql.size(); ++i) {
            if (sql[i] == '\\' && i + 1 < sql.size()) {
              if (sql[i + 1] == 'n') {
                unescaped += '\n';
                i++;
              } else if (sql[i + 1] == '"') {
                unescaped += '"';
                i++;
              } else if (sql[i + 1] == '\\') {
                unescaped += '\\';
                i++;
              } else {
                unescaped += sql[i];
              }
            } else {
              unescaped += sql[i];
            }
          }
          sql = unescaped;
        }
      }
    }

    std::string req_mode;
    auto mode_pos = body.find("\"mode\"");
    if (mode_pos != std::string::npos) {
      auto colon = body.find(':', mode_pos);
      if (colon != std::string::npos) {
        auto start_q = body.find('"', colon);
        if (start_q != std::string::npos) {
          size_t end_q = body.find('"', start_q + 1);
          if (end_q != std::string::npos) {
            req_mode = body.substr(start_q + 1, end_q - start_q - 1);
          }
        }
      }
    }

    char *resp_json = cdb_exec_json(
        db, sql.c_str(), req_mode.empty() ? nullptr : req_mode.c_str());
    sendHttpResponse(client_fd, 200, "OK", "application/json",
                     resp_json ? resp_json : "{}");
    cdb_free_string(resp_json);
    close(client_fd);
    return;
  }

  // Route: GET /catalog or /data
  if (method == "GET" && (path == "/catalog" || path == "/data" ||
                          path == "/api/catalog")) {
    std::string log_msg = "[TRIGGER] Database catalog inspected via " + path;
    char *resp_json = cdb_catalog_json(db, log_msg.c_str());
    sendHttpResponse(client_fd, 200, "OK", "application/json",
                     resp_json ? resp_json : "{}");
    cdb_free_string(resp_json);
    close(client_fd);
    return;
  }

  // Route: POST /checkpoint
  if (method == "POST" && (path == "/checkpoint" || path == "/api/checkpoint")) {
    char *resp_json = cdb_checkpoint_json(db);
    sendHttpResponse(client_fd, 200, "OK", "application/json",
                     resp_json ? resp_json : "{}");
    cdb_free_string(resp_json);
    close(client_fd);
    return;
  }

  // Route: POST /crash_recovery
  if (method == "POST" &&
      (path == "/crash_recovery" || path == "/api/crash_recovery")) {
    char *resp_json = cdb_recover_json(db);
    sendHttpResponse(client_fd, 200, "OK", "application/json",
                     resp_json ? resp_json : "{}");
    cdb_free_string(resp_json);
    close(client_fd);
    return;
  }

  // Route: POST /reset
  if ((method == "POST" || method == "GET") &&
      (path == "/reset" || path.rfind("/reset?", 0) == 0 ||
       path == "/api/reset" || path.rfind("/api/reset?", 0) == 0)) {
    int reseed = (path.find("clean=1") == std::string::npos) ? 1 : 0;
    char *resp_json = cdb_reset_json(db, reseed);
    sendHttpResponse(client_fd, 200, "OK", "application/json",
                     resp_json ? resp_json : "{}");
    cdb_free_string(resp_json);
    close(client_fd);
    return;
  }

  // Static Assets & Multi-Route Navigation
  if (method == "GET" || method == "HEAD") {
    std::string file_to_serve;
    std::string mime = "text/html; charset=utf-8";

    std::string req_path = path;
    auto q_pos = req_path.find('?');
    if (q_pos != std::string::npos)
      req_path = req_path.substr(0, q_pos);

    if (req_path == "/" || req_path == "/index.html" || req_path == "/cli" ||
        req_path == "/visualizer" || req_path == "/heap" ||
        req_path == "/logs" || req_path == "/wal" || req_path == "/schema") {
      file_to_serve = "index.html";
      mime = "text/html; charset=utf-8";
    } else if (req_path == "/styles.css") {
      file_to_serve = "styles.css";
      mime = "text/css; charset=utf-8";
    } else if (req_path == "/app.js") {
      file_to_serve = "app.js";
      mime = "application/javascript; charset=utf-8";
    }

    if (!file_to_serve.empty()) {
      std::string content;
      if (readFileContents(file_to_serve, content)) {
        sendHttpResponse(client_fd, 200, "OK", mime,
                         method == "HEAD" ? "" : content);
        close(client_fd);
        return;
      }
    }
  }

  // 404 Fallback
  sendHttpResponse(client_fd, 404, "Not Found", "application/json",
                   "{\"error\": \"Endpoint not found\"}");
  close(client_fd);
}

int main(int argc, char *argv[]) {
  int port = 8080;
  if (argc > 1) {
    port = std::atoi(argv[1]);
  } else if (const char *env_port = std::getenv("PORT")) {
    int parsed = std::atoi(env_port);
    if (parsed > 0)
      port = parsed;
  }

  cdb_t *db = cdb_open(nullptr);
  if (!db) {
    std::cerr << "Failed to initialize Custom DB engine" << std::endl;
    return 1;
  }
  cdb_reset(db, 1);

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
    std::cerr << "Failed to create socket: " << strerror(errno) << std::endl;
    cdb_close(db);
    return 1;
  }

  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  sockaddr_in server_addr{};
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(static_cast<uint16_t>(port));
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);

  if (bind(server_fd, reinterpret_cast<struct sockaddr *>(&server_addr),
           sizeof(server_addr)) < 0) {
    std::cerr << "Failed to bind socket on 0.0.0.0:" << port << ": "
              << strerror(errno) << std::endl;
    close(server_fd);
    cdb_close(db);
    return 1;
  }

  if (listen(server_fd, 64) < 0) {
    std::cerr << "Failed to listen on socket: " << strerror(errno) << std::endl;
    close(server_fd);
    cdb_close(db);
    return 1;
  }

  std::cout << "Custom DB listening on http://0.0.0.0:" << port << std::endl;

  while (true) {
    sockaddr_in client_addr{};
    socklen_t client_len = sizeof(client_addr);
    int client_fd = accept(
        server_fd, reinterpret_cast<struct sockaddr *>(&client_addr),
        &client_len);
    if (client_fd < 0) {
      if (errno == EINTR)
        continue;
      break;
    }

    std::thread([client_fd, db]() {
      handleClientConnection(client_fd, db);
    }).detach();
  }

  close(server_fd);
  cdb_close(db);
  return 0;
}

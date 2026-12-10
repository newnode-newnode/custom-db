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

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

struct ServerConfig {
  int port{8080};
  std::string bind_addr{"127.0.0.1"};
  bool read_only{false};
  std::string auth_token;
  std::string data_dir;
};

static std::string toLowerAscii(std::string s) {
  for (char &c : s) {
    if (c >= 'A' && c <= 'Z')
      c = static_cast<char>(c - 'A' + 'a');
  }
  return s;
}

static std::string toUpperAscii(std::string s) {
  for (char &c : s) {
    if (c >= 'a' && c <= 'z')
      c = static_cast<char>(c - 'a' + 'A');
  }
  return s;
}

static std::string trimAscii(const std::string &s) {
  size_t a = 0;
  while (a < s.size() &&
         (s[a] == ' ' || s[a] == '\t' || s[a] == '\r' || s[a] == '\n'))
    a++;
  size_t b = s.size();
  while (b > a && (s[b - 1] == ' ' || s[b - 1] == '\t' ||
                   s[b - 1] == '\r' || s[b - 1] == '\n'))
    b--;
  return s.substr(a, b - a);
}

static bool isReadOnlySqlBatch(const std::string &sql) {
  std::istringstream iss(sql);
  std::string stmt;
  while (std::getline(iss, stmt, ';')) {
    std::string t = trimAscii(stmt);
    if (t.empty())
      continue;
    std::istringstream wiss(t);
    std::string first;
    wiss >> first;
    std::string u = toUpperAscii(first);
    if (u == "SELECT" || u == ".TABLES" || u == ".SCHEMA" || u == ".STATS" ||
        u == ".WAL" || u == ".INDEXES" || u == ".HELP" || u == ".CHECK" ||
        u == ".MODE" || u == ".DUMP" || u == "EXPLAIN") {
      continue;
    }
    return false;
  }
  return true;
}

static std::string extractHeaderValue(const std::string &headers_lower,
                                      const std::string &headers_orig,
                                      const std::string &key_lower) {
  std::string needle = key_lower + ":";
  size_t pos = headers_lower.find(needle);
  while (pos != std::string::npos) {
    if (pos == 0 || headers_lower[pos - 1] == '\n') {
      size_t start = pos + needle.size();
      while (start < headers_orig.size() &&
             (headers_orig[start] == ' ' || headers_orig[start] == '\t'))
        start++;
      size_t end = headers_orig.find("\r\n", start);
      if (end == std::string::npos)
        end = headers_orig.find('\n', start);
      if (end == std::string::npos)
        end = headers_orig.size();
      return trimAscii(headers_orig.substr(start, end - start));
    }
    pos = headers_lower.find(needle, pos + 1);
  }
  return "";
}

static bool isAuthorizedRequest(const std::string &headers_orig,
                                const std::string &expected_token) {
  if (expected_token.empty())
    return true;
  std::string headers_lower = toLowerAscii(headers_orig);
  std::string auth =
      extractHeaderValue(headers_lower, headers_orig, "authorization");
  if (auth.size() > 7 && toLowerAscii(auth.substr(0, 7)) == "bearer ") {
    if (trimAscii(auth.substr(7)) == expected_token)
      return true;
  }
  std::string api_key =
      extractHeaderValue(headers_lower, headers_orig, "x-api-key");
  if (api_key == expected_token)
    return true;
  return false;
}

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
  oss << "Access-Control-Allow-Headers: Content-Type, Accept, Authorization, X-API-Key\r\n";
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
  oss << "Access-Control-Allow-Headers: Content-Type, Accept, Authorization, X-API-Key\r\n";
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

static void handleClientConnection(int client_fd, cdb_t *db,
                                   const ServerConfig &cfg) {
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

  std::string raw_headers =
      headers_complete ? request_data.substr(0, header_end_pos + 2)
                       : request_data;
  bool is_api_route =
      (path == "/query" || path == "/api/query" || path == "/catalog" ||
       path == "/data" || path == "/api/catalog" || path == "/checkpoint" ||
       path == "/api/checkpoint" || path == "/crash_recovery" ||
       path == "/api/crash_recovery" || path == "/reset" ||
       path.rfind("/reset?", 0) == 0 || path == "/api/reset" ||
       path.rfind("/api/reset?", 0) == 0);
  if (is_api_route && !isAuthorizedRequest(raw_headers, cfg.auth_token)) {
    sendHttpResponse(
        client_fd, 401, "Unauthorized", "application/json",
        "{\"ok\": false, \"error\": \"Unauthorized: missing or invalid API token\"}");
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

    if (cfg.read_only && !isReadOnlySqlBatch(sql)) {
      sendHttpResponse(
          client_fd, 403, "Forbidden", "application/json",
          "{\"ok\": false, \"error\": \"Forbidden: write operations are disabled in --read-only mode\"}");
      close(client_fd);
      return;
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
    if (cfg.read_only) {
      sendHttpResponse(
          client_fd, 403, "Forbidden", "application/json",
          "{\"ok\": false, \"error\": \"Forbidden: checkpoint is disabled in --read-only mode\"}");
      close(client_fd);
      return;
    }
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
    if (cfg.read_only) {
      sendHttpResponse(
          client_fd, 403, "Forbidden", "application/json",
          "{\"ok\": false, \"error\": \"Forbidden: crash_recovery is disabled in --read-only mode\"}");
      close(client_fd);
      return;
    }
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
    if (cfg.read_only) {
      sendHttpResponse(
          client_fd, 403, "Forbidden", "application/json",
          "{\"ok\": false, \"error\": \"Forbidden: reset is disabled in --read-only mode\"}");
      close(client_fd);
      return;
    }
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
  ServerConfig cfg;
  if (const char *env_port = std::getenv("PORT")) {
    int parsed = std::atoi(env_port);
    if (parsed > 0)
      cfg.port = parsed;
  }
  if (const char *env_tok = std::getenv("CDB_AUTH_TOKEN")) {
    cfg.auth_token = env_tok;
  }
  if (const char *env_dir = std::getenv("CDB_DATA_DIR")) {
    cfg.data_dir = env_dir;
  }

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--bind" && i + 1 < argc) {
      cfg.bind_addr = argv[++i];
    } else if (arg == "--port" && i + 1 < argc) {
      cfg.port = std::atoi(argv[++i]);
    } else if (arg == "--read-only") {
      cfg.read_only = true;
    } else if (arg == "--auth-token" && i + 1 < argc) {
      cfg.auth_token = argv[++i];
    } else if (arg == "--data-dir" && i + 1 < argc) {
      cfg.data_dir = argv[++i];
    } else if (!arg.empty() && arg[0] >= '0' && arg[0] <= '9') {
      cfg.port = std::atoi(arg.c_str());
    }
  }

  cdb_t *db = cdb_open(cfg.data_dir.empty() ? nullptr : cfg.data_dir.c_str());
  if (!db) {
    std::cerr << "Failed to initialize Custom DB engine" << std::endl;
    return 1;
  }
  if (!cfg.read_only) {
    cdb_reset(db, 1);
  }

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
  server_addr.sin_port = htons(static_cast<uint16_t>(cfg.port));
  if (inet_pton(AF_INET, cfg.bind_addr.c_str(), &server_addr.sin_addr) != 1) {
    std::cerr << "Invalid --bind IPv4 address: " << cfg.bind_addr << std::endl;
    close(server_fd);
    cdb_close(db);
    return 1;
  }

  if (bind(server_fd, reinterpret_cast<struct sockaddr *>(&server_addr),
           sizeof(server_addr)) < 0) {
    std::cerr << "Failed to bind socket on " << cfg.bind_addr << ":" << cfg.port
              << ": " << strerror(errno) << std::endl;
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

  std::cout << "Custom DB listening on http://" << cfg.bind_addr << ":"
            << cfg.port << (cfg.read_only ? " [READ-ONLY]" : "")
            << (cfg.auth_token.empty() ? "" : " [AUTH]") << std::endl;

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

    std::thread([client_fd, db, &cfg]() {
      handleClientConnection(client_fd, db, cfg);
    }).detach();
  }

  close(server_fd);
  cdb_close(db);
  return 0;
}

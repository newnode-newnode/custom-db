FROM gcc:13-bookworm AS builder
WORKDIR /src
COPY db_engine.cpp .
RUN g++ -std=c++17 -O0 -pthread -static-libstdc++ -static-libgcc db_engine.cpp -o db_engine

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /src/db_engine /app/db_engine
COPY index.html app.js styles.css /app/
EXPOSE 8080
CMD ["./db_engine"]

FROM gcc:13-bookworm AS builder
WORKDIR /src
COPY customdb.h customdb.cpp server_main.cpp Makefile ./
RUN make all shared

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=builder /src/db_engine /app/db_engine
COPY --from=builder /src/libcustomdb.so /usr/local/lib/libcustomdb.so
COPY --from=builder /src/customdb.h /usr/local/include/customdb.h
RUN ldconfig
COPY index.html app.js styles.css /app/
EXPOSE 8080
CMD ["./db_engine"]

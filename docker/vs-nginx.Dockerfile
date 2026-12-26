# Mainline NGINX plus load generators and perf, for scripts/vs-nginx.sh.
FROM nginx:mainline
RUN apt-get update && apt-get install -y --no-install-recommends \
        wrk nghttp2-client curl procps util-linux python3 linux-perf ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL -o /usr/local/bin/oha \
        "https://github.com/hatoo/oha/releases/download/v1.17.0/oha-linux-$(dpkg --print-architecture)" \
    && chmod +x /usr/local/bin/oha && oha --version

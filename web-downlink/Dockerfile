# 语法说明：本文件只使用 Python 标准库，不安装任何 Python 包。
# 基础镜像可通过 --build-arg BASE=... 更换，默认走国内镜像站。
ARG BASE=docker.m.daocloud.io/library/python:3.12-alpine
FROM ${BASE}

LABEL org.opencontainers.image.title="downlink-traffic-generator"
LABEL org.opencontainers.image.version="1.0.0"

# tzdata 供 TZ=Asia/Shanghai 使用；ca-certificates 供 HTTPS 下载源校验证书。
# 若构建时 Alpine 仓库不可达，可先在本机确认基础镜像已带证书，或给构建网络配代理；
# 程序本身不会在运行时下载/安装任何东西。
RUN apk add --no-cache ca-certificates tzdata

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai \
    DATA_DIR=/data \
    WEB_PORT=8686

WORKDIR /app

# 只复制运行所需的五个文件，不把 tests、data、缓存带进镜像。
COPY app/traffic.py /app/traffic.py
COPY app/index.html /app/index.html
COPY app/backup.py /app/backup.py
COPY app/auth.py /app/auth.py
COPY app/login.html /app/login.html

# /data 在 compose 中挂载为可写卷；根文件系统由 compose 设为只读。
RUN mkdir -p /data

EXPOSE 8686
VOLUME ["/data"]
STOPSIGNAL SIGTERM

CMD ["python", "-u", "/app/traffic.py"]

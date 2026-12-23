FROM python:3.12-alpine

RUN apk add --no-cache git git-daemon tini

COPY git-cache-server.py /usr/local/bin/git-cache-server.py

EXPOSE 8080
ENTRYPOINT ["/sbin/tini", "-g", "--", "python3", "/usr/local/bin/git-cache-server.py"]

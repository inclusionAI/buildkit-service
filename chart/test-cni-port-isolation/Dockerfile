FROM scratch

COPY listener /listener

ARG RUN_ID
ENV RUN_ID=${RUN_ID}

RUN ["/listener"]

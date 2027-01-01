ARG OLLAMA_VERSION=0.40.1

FROM ollama/ollama:${OLLAMA_VERSION} AS models

ARG MODELS="all-minilm qwen2.5:0.5b"

RUN ollama serve >/tmp/ollama.log 2>&1 & \
    pid=$!; \
    for i in $(seq 1 60); do ollama list >/dev/null 2>&1 && break; sleep 1; done; \
    for model in ${MODELS}; do ollama pull "$model" || exit 1; done; \
    kill "$pid"; wait "$pid" || true
RUN find /usr/lib/ollama -mindepth 1 -maxdepth 1 -type d -exec rm -r {} +

FROM ubuntu:24.04

COPY --from=models /usr/bin/ollama /usr/bin/ollama
COPY --from=models /usr/lib/ollama /usr/lib/ollama
COPY --from=models /root/.ollama /root/.ollama
ENV OLLAMA_HOST=0.0.0.0:11434
EXPOSE 11434
ENTRYPOINT ["/usr/bin/ollama"]
CMD ["serve"]

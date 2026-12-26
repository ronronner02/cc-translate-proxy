FROM python:3.13-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 创建非 root 运行用户
RUN groupadd -g 1000 appuser && useradd -u 1000 -g 1000 -m -s /usr/sbin/nologin appuser

COPY pyproject.toml README.md ./
COPY src ./src
COPY scripts ./scripts

RUN pip install --no-cache-dir . && \
    mkdir -p /data/audit /data/emit /data/last-enable && \
    chown -R 1000:1000 /app /data

USER 1000:1000

ENV CC_I18N_PROXY_HOME=/data \
    CC_I18N_PROXY_HOST=0.0.0.0 \
    CC_I18N_PROXY_PORT=8080 \
    CC_I18N_RENDER_HOST=0.0.0.0 \
    CC_I18N_RENDER_PORT=9090 \
    PYTHONPATH=/app

EXPOSE 8080 9090

CMD ["python", "-m", "cc_i18n_proxy"]

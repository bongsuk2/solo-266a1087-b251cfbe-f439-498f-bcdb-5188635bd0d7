FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖，利用层缓存
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# 应用代码与示例脚本（device-sim profile 会用到 scripts/）
COPY app ./app
COPY scripts ./scripts

EXPOSE 8000

# 默认启动控制面 + UDP 转发器；uplink-a/uplink-b 服务会覆盖 command。
CMD ["uvicorn", "app.control:app", "--host", "0.0.0.0", "--port", "8000"]

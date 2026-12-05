FROM python:3.12-slim

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app

# HTTP 管理面;SIP/UDP 端口由 compose 按服务发布
EXPOSE 8000
CMD ["uvicorn", "app.controller:app", "--host", "0.0.0.0", "--port", "8000"]

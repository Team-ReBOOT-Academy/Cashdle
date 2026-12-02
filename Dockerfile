FROM python:3.13-slim-bookworm

WORKDIR /app
ENV HOST=0.0.0.0
ENV PORT=8080
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY src/server.py ./src/server.py

USER 10001:10001
EXPOSE 8080
STOPSIGNAL SIGINT
CMD ["python", "src/server.py"]

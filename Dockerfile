FROM python:3.12-slim-bookworm
WORKDIR /app
COPY node.py /app/node.py
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
CMD ["python3", "/app/node.py"]

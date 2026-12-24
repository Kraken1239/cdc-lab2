FROM python:3.12-slim
WORKDIR /app
COPY node.py .
EXPOSE 8000
CMD ["python", "-u", "node.py"]

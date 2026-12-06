FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY clocks.py node.py ./
EXPOSE 8000
CMD ["python", "-u", "node.py"]

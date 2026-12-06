FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY monitor.py verify.py ./
COPY static ./static
EXPOSE 8080
CMD ["python", "-u", "monitor.py"]

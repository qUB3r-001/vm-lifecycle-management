FROM python:3.11-slim

WORKDIR /app

# Install explicit production dependencies
RUN pip install --no-cache-dir fastapi uvicorn pydantic httpx

COPY main.py .

EXPOSE 8081

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8081"]

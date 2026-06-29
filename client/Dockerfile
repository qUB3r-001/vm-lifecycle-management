FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir streamlit requests

COPY client.py .

EXPOSE 8501

# Streamlit-specific flags for headless execution inside containers
CMD ["streamlit", "run", "client.py", "--server.port=8501", "--server.address=0.0.0.0"]

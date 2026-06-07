FROM python:3.11-slim
WORKDIR /app

# Force Python to print logs immediately to the terminal without buffering
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

# Install system network tools needed for Byzantine consensus simulation
RUN apt-get update && apt-get install -y iproute2 && rm -rf /var/lib/apt/lists/*

# Install python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code directory explicitly
COPY src/ /app/src/

# Create the keys directory inside the container so node.py can write to it safely
RUN mkdir -p /app/keys

# Expose ports 5000-5005 for internal node communication and client entry traffic
EXPOSE 5000 5001 5002 5003 5004 5005

CMD ["python", "src/node.py", "0", "A"]
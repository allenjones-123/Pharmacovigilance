FROM python:3.11-slim

WORKDIR /app

# Install system utilities needed for production dependency builds
RUN apt-get update && apt-get install -y \
    git \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install to the container's global space
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy all engineering assets into the working workspace
COPY . .

# Grant execution rights to the shell coordinator script
RUN chmod +x entrypoint.sh

# Expose the standard Streamlit interface network port
EXPOSE 8501

ENTRYPOINT ["./entrypoint.sh"]